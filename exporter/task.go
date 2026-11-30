package exporter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/query"
	"spanfoundry/store"
)

// ErrTaskConflict reports a resume request that disagrees with the immutable
// request recorded for the task, or a durable task history that cannot be
// continued without breaking page order.
var ErrTaskConflict = errors.New("export task conflicts with its recorded progress")

// errPageAbsent means the destination explicitly reported that the in-flight
// page is not present. It is distinct from an unreachable or unverifiable
// destination, which must leave the task at its current position.
var errPageAbsent = errors.New("destination has not applied the page")

func requestTask(request Request) store.ExportTask {
	return store.ExportTask{
		ID: request.TaskID, Target: request.Target, Generation: request.Generation,
		After: request.After, Service: request.Service,
		Window: store.ExportWindow{From: request.Window.From, Until: request.Window.Until},
		Limit:  request.Limit,
	}
}

func windowOf(task store.ExportTask) query.Window {
	return query.Window{From: task.Window.From, Until: task.Window.Until}
}

// sameRequest checks the immutable request fields. Generation zero means
// "the fixed cut recorded by the task"; an explicit generation must agree.
func sameRequest(task store.ExportTask, request Request) bool {
	return task.Target == request.Target &&
		(request.Generation == 0 || task.Generation == request.Generation) &&
		task.After == request.After && task.Service == request.Service &&
		task.Limit == request.Limit && task.Window.Equal(
		store.ExportWindow{From: request.Window.From, Until: request.Window.Until})
}

// deliverTask advances a durable task by exactly one page. On first use it
// pins the request and the current generation as the fixed view cut. On a
// resume it replays the recorded cursor and page order, so traces committed
// after the task began are never folded into it.
func (s *Sender) deliverTask(ctx context.Context, request Request) (Result, error) {
	target := s.targets[request.Target]
	task, exists, err := s.archive.ExportTask(request.TaskID)
	if err != nil {
		return Result{}, err
	}
	if !exists {
		return s.startTask(ctx, target, requestTask(request))
	}
	if !sameRequest(task, request) {
		return Result{}, fmt.Errorf("%w: task %q was started with a different request", ErrTaskConflict, task.ID)
	}
	return s.continueTask(ctx, target, task, true)
}

func (s *Sender) startTask(ctx context.Context, target string, task store.ExportTask) (Result, error) {
	if task.Generation == 0 {
		snapshot, err := s.archive.Snapshot(0)
		if err != nil {
			return Result{}, err
		}
		task.Generation = snapshot.Generation
	}
	if task.Generation == 0 {
		// Nothing has been committed yet, so the task is trivially complete.
		// It is not persisted: a later call with the same identity should
		// begin against whatever cut exists then.
		return Result{TaskID: task.ID, Complete: true}, nil
	}
	if _, err := s.archive.SaveExportTask(task); err != nil {
		if !errors.Is(err, store.ErrExportConflict) {
			return Result{}, err
		}
		// A concurrent sender pinned the task first; adopt its progress.
		stored, ok, readErr := s.archive.ExportTask(task.ID)
		if readErr != nil {
			return Result{}, readErr
		}
		if !ok || !samePinnedRequest(stored, task) {
			return Result{}, fmt.Errorf("%w: %v", ErrTaskConflict, err)
		}
		return s.continueTask(ctx, target, stored, true)
	}
	return s.continueTask(ctx, target, task, false)
}

// samePinnedRequest compares two tasks while treating an unresolved (zero)
// generation on either side as compatible with a pinned cut.
func samePinnedRequest(a, b store.ExportTask) bool {
	return a.Target == b.Target && a.After == b.After && a.Service == b.Service &&
		a.Limit == b.Limit && a.Window.Equal(b.Window) &&
		(a.Generation == 0 || b.Generation == 0 || a.Generation == b.Generation)
}

// continueTask performs one step: resolve any persisted in-flight page, then
// transmit the next unconfirmed page. A step ends after exactly one confirmed
// page so that a crash between the receiver's durable accept and the local
// confirmation is recoverable.
func (s *Sender) continueTask(ctx context.Context, target string, task store.ExportTask, resumed bool) (Result, error) {
	result := Result{TaskID: task.ID, Resumed: resumed}
	if task.Complete {
		result.Complete = true
		return result, nil
	}
	if task.Pending != nil {
		resolved, err := s.resolvePending(ctx, target, task)
		if err != nil {
			return Result{}, err
		}
		if resolved != nil {
			result.Page = *resolved
			result.Complete = !resolved.More
			result.Backfilled = true
			return result, nil
		}
		task.Pending = nil
	}

	page, err := s.pageFor(ctx, Request{
		TaskID: task.ID, Target: task.Target, After: task.Cursor,
		Limit: task.Limit, Service: task.Service, Window: windowOf(task),
	}, task.Generation, task.Cursor)
	if err != nil {
		return Result{}, err
	}
	result.Page = page
	if len(page.Traces) == 0 {
		return s.finishTask(task, result)
	}
	if old, ok, err := s.archive.HasDelivery(task.Target, page.ID); err != nil {
		return Result{}, err
	} else if ok {
		result.Ack = &Acknowledgment{PageID: old.PageID, Receipt: old.Receipt}
		result.AlreadyConfirmed = true
		advanced := task
		advanced.Cursor = page.Next
		advanced.Pages++
		advanced.Complete = !page.More
		if err := s.saveTask(advanced); err != nil {
			return Result{}, err
		}
		result.Complete = advanced.Complete
		return result, nil
	}

	// Persist the in-flight page before transmitting so a restart can tell an
	// ambiguous send from an unsent one.
	inFlight := task
	inFlight.Pending = &store.ExportPending{
		PageID: page.ID, After: page.After, Next: page.Next, TraceIDs: pageIDs(page),
	}
	if err := s.saveTask(inFlight); err != nil {
		return Result{}, err
	}
	ack, err := s.send(ctx, target, page)
	if err != nil {
		return Result{}, err
	}
	// Record the original receipt before advancing the task. A crash between
	// the two steps leaves the in-flight marker in place, and the next resume
	// backfills the same receipt idempotently.
	position, err := s.confirm(page, ack)
	if err != nil {
		return Result{}, err
	}
	advanced := task
	advanced.Cursor = page.Next
	advanced.Pages++
	advanced.Complete = !page.More
	if err := s.saveTask(advanced); err != nil {
		return Result{}, err
	}
	result.Ack = &ack
	result.CommitGeneration = position
	result.Complete = advanced.Complete
	return result, nil
}

// saveTask persists a task snapshot. A transaction that committed before its
// response was interrupted already holds the snapshot, so it is success.
func (s *Sender) saveTask(task store.ExportTask) error {
	_, err := s.archive.SaveExportTask(task)
	if err != nil && !errors.Is(err, store.ErrAlreadyCommitted) {
		return err
	}
	return nil
}

func (s *Sender) finishTask(task store.ExportTask, result Result) (Result, error) {
	task.Complete = true
	if err := s.saveTask(task); err != nil {
		return Result{}, err
	}
	result.Complete = true
	return result, nil
}

// resolvePending reads the in-flight page back from the destination. When the
// destination durably holds the exact page with a verifiable receipt, the
// page is confirmed locally by recording that original receipt. When the
// destination explicitly reports that the page is absent, the pending marker
// is cleared by the caller so the page can be resent. When the destination
// cannot be verified, or returns a receipt that does not name this page, the
// task holds its position and the call fails without advancing.
// It returns the destination's copy of the page when the receipt was
// backfilled, or nil when the pending marker was cleared for a resend.
func (s *Sender) resolvePending(ctx context.Context, target string, task store.ExportTask) (*Page, error) {
	pending := task.Pending
	remote, err := s.readPage(ctx, target, pending.PageID)
	switch {
	case err == nil:
		if err := checkPendingReceipt(task.Target, task.Generation, *pending, remote); err != nil {
			return nil, err
		}
		if _, err := s.archive.Confirm(store.Delivery{
			Target: task.Target, PageID: pending.PageID, Receipt: remote.Ack.Receipt,
			After: pending.After, Next: pending.Next, Generation: task.Generation,
			TraceIDs: pending.TraceIDs,
		}); err != nil && !errors.Is(err, store.ErrAlreadyCommitted) {
			return nil, err
		}
		advanced := task
		advanced.Cursor = pending.Next
		advanced.Pages++
		advanced.Complete = !remote.Page.More
		advanced.Pending = nil
		if err := s.saveTask(advanced); err != nil {
			return nil, err
		}
		return &remote.Page, nil
	case errors.Is(err, errPageAbsent):
		cleared := task
		cleared.Pending = nil
		if err := s.saveTask(cleared); err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, err
	}
}

// checkPendingReceipt accepts only the original page with a verifiable
// receipt. Anything else leaves the task where it is.
func checkPendingReceipt(target string, generation uint64, pending store.ExportPending, remote Received) error {
	if err := remote.Page.Validate(); err != nil {
		return fmt.Errorf("%w: destination page is unverifiable: %v", ErrDestination, err)
	}
	if remote.Ack != acknowledgment(pending.PageID) || remote.Ack.PageID != pending.PageID {
		return fmt.Errorf("%w: destination receipt does not name page %s", ErrDestination, pending.PageID)
	}
	if remote.Page.Target != target || remote.Page.Generation != generation ||
		remote.Page.After != pending.After || remote.Page.Next != pending.Next {
		return fmt.Errorf("%w: destination holds a different page %s", ErrDestination, pending.PageID)
	}
	ids := pageIDs(remote.Page)
	if len(ids) != len(pending.TraceIDs) {
		return fmt.Errorf("%w: destination page %s has a different trace set", ErrDestination, pending.PageID)
	}
	for i := range ids {
		if ids[i] != pending.TraceIDs[i] {
			return fmt.Errorf("%w: destination page %s has a different trace set", ErrDestination, pending.PageID)
		}
	}
	return nil
}

// readPage fetches a receiver's stored page. A 404 is reported explicitly so
// the caller can resend; every other condition is an unverifiable read.
func (s *Sender) readPage(ctx context.Context, target, id string) (Received, error) {
	endpoint, err := url.Parse(target)
	if err != nil {
		return Received{}, fmt.Errorf("%w: %v", ErrDestination, err)
	}
	endpoint.Path = strings.TrimSuffix(endpoint.Path, "/") + "/" + id
	if endpoint.RawPath != "" {
		endpoint.RawPath = strings.TrimSuffix(endpoint.RawPath, "/") + "/" + id
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return Received{}, fmt.Errorf("%w: %v", ErrDestination, err)
	}
	req.Header.Set("Accept", "application/json")
	response, err := s.client.Do(req)
	if err != nil {
		return Received{}, errors.Join(ErrDestination, err)
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNotFound:
		return Received{}, errPageAbsent
	case http.StatusOK:
	default:
		return Received{}, fmt.Errorf("%w: readback status %d", ErrDestination, response.StatusCode)
	}
	var remote Received
	if err := intake.DecodeJSON(http.MaxBytesReader(nil, response.Body, MaxPayloadBytes+4096), &remote); err != nil {
		return Received{}, errors.Join(ErrDestination, err)
	}
	// Some destinations answer a readback with an explicit absence envelope
	// instead of a 404. Only an explicit, matching status clears the marker;
	// an unrecognized body stays unverifiable and holds the task.
	if remote.Status == StatusAbsent && remote.Page.ID == id && remote.Ack.PageID == id {
		return Received{}, errPageAbsent
	}
	return remote, nil
}

func pageIDs(page Page) []string {
	ids := make([]string, 0, len(page.Traces))
	for _, trace := range page.Traces {
		ids = append(ids, trace.ID)
	}
	return ids
}

// ResumeTask continues the named task from its recorded cursor without
// requiring the caller to repeat its filters. The task's own target is used,
// so the caller only names the task.
func (s *Sender) ResumeTask(ctx context.Context, id string) (Result, error) {
	if !assemble.ValidLabel(id) {
		return Result{}, ErrInvalid
	}
	task, ok, err := s.archive.ExportTask(id)
	if err != nil {
		return Result{}, err
	}
	if !ok {
		return Result{}, store.ErrNotFound
	}
	target, ok := s.targets[task.Target]
	if !ok {
		return Result{}, ErrTarget
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.continueTask(ctx, target, task, true)
}
