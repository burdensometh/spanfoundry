package store

import (
	"errors"
	"fmt"
	"slices"

	"spanfoundry/assemble"
)

// ErrExportConflict reports a task record that would rewrite the immutable
// request of an export task or move its page cursor backwards. A restarted
// sender keeps its original target, filters, fixed view generation and page
// order; a conflicting record is refused rather than merged.
var ErrExportConflict = errors.New("export task history conflicts with its recorded progress")

// ExportWindow mirrors the collector's half-open query window. It is stored
// with the task so that a resume cannot silently widen or narrow the read.
type ExportWindow struct {
	From  *int64 `json:"from,omitempty"`
	Until *int64 `json:"until,omitempty"`
}

func (w ExportWindow) Valid() bool {
	if (w.From != nil && *w.From < 0) || (w.Until != nil && *w.Until < 0) {
		return false
	}
	if w.From != nil && w.Until != nil && *w.Until <= *w.From {
		return false
	}
	return true
}

func (w ExportWindow) Equal(other ExportWindow) bool {
	equal := func(a, b *int64) bool {
		if a == nil || b == nil {
			return a == nil && b == nil
		}
		return *a == *b
	}
	return equal(w.From, other.From) && equal(w.Until, other.Until)
}

func (w ExportWindow) Clone() ExportWindow {
	if w.From != nil {
		from := *w.From
		w.From = &from
	}
	if w.Until != nil {
		until := *w.Until
		w.Until = &until
	}
	return w
}

// ExportPending identifies a page that was handed to the destination but has
// no locally committed confirmation yet. It is written before the page is
// transmitted, so a restart can tell an in-flight page from an unsent one.
type ExportPending struct {
	PageID   string   `json:"pageId"`
	After    string   `json:"after,omitempty"`
	Next     string   `json:"next"`
	TraceIDs []string `json:"traceIds"`
}

// ExportTask is a durable multi-page delivery. The request fields are pinned
// when the task first appears; Cursor, Pages, Complete and Pending advance as
// pages are confirmed. Generation is the fixed view cut, so traces committed
// after the task began belong only to a newly started task.
type ExportTask struct {
	ID         string         `json:"taskId"`
	Target     string         `json:"target"`
	Generation uint64         `json:"viewGeneration"`
	After      string         `json:"after,omitempty"`
	Service    string         `json:"service,omitempty"`
	Window     ExportWindow   `json:"window"`
	Limit      int            `json:"limit"`
	Cursor     string         `json:"cursor,omitempty"`
	Pages      int            `json:"pages"`
	Complete   bool           `json:"complete,omitempty"`
	Pending    *ExportPending `json:"pending,omitempty"`
}

func (t ExportTask) Validate() error {
	if !assemble.ValidLabel(t.ID) || !assemble.ValidLabel(t.Target) ||
		t.Generation == 0 || t.Limit < 1 || t.Limit > MaxExportPage ||
		(t.Service != "" && !assemble.ValidLabel(t.Service)) || !t.Window.Valid() ||
		(t.After != "" && !assemble.ValidID(t.After, 16)) ||
		(t.Cursor != "" && !assemble.ValidID(t.Cursor, 16)) || t.Pages < 0 {
		return errors.New("invalid export task")
	}
	if t.Complete && t.Pending != nil {
		return errors.New("complete export task still has a pending page")
	}
	if t.Pending == nil {
		return nil
	}
	p := t.Pending
	if !assemble.ValidID(p.PageID, 32) || p.After != t.Cursor ||
		!assemble.ValidID(p.Next, 16) || len(p.TraceIDs) == 0 ||
		len(p.TraceIDs) > t.Limit {
		return errors.New("invalid pending export page")
	}
	last := p.After
	for _, traceID := range p.TraceIDs {
		if !assemble.ValidID(traceID, 16) || traceID <= last {
			return errors.New("unordered pending page trace identity")
		}
		last = traceID
	}
	if last != p.Next {
		return errors.New("pending page end cursor differs from its last trace")
	}
	return nil
}

func (t ExportTask) Clone() ExportTask {
	t.Window = t.Window.Clone()
	if t.Pending != nil {
		pending := *t.Pending
		pending.TraceIDs = slices.Clone(t.Pending.TraceIDs)
		t.Pending = &pending
	}
	return t
}

func samePending(a, b *ExportPending) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.PageID == b.PageID && a.After == b.After && a.Next == b.Next &&
		slices.Equal(a.TraceIDs, b.TraceIDs)
}

// validateExportTransition enforces that a record is a forward-only extension
// of the task already in the index. Pinned request fields never change. The
// cursor moves in single-page steps: an advance consumes exactly one page,
// and an in-flight page may only be resolved (backfilled or cleared) at its
// own cursor. The zero value of previous means the task has not been seen.
func validateExportTransition(previous ExportTask, seen bool, t ExportTask) error {
	if !seen {
		if t.Cursor != t.After {
			return fmt.Errorf("%w: a new task must start at its recorded cursor", ErrExportConflict)
		}
		return nil
	}
	if previous.Target != t.Target || previous.Generation != t.Generation ||
		previous.After != t.After || previous.Service != t.Service ||
		previous.Limit != t.Limit || !previous.Window.Equal(t.Window) {
		return fmt.Errorf("%w: immutable request fields changed", ErrExportConflict)
	}
	if previous.Complete {
		return fmt.Errorf("%w: task is already complete", ErrExportConflict)
	}
	if t.Cursor < previous.Cursor {
		return fmt.Errorf("%w: cursor moved backwards", ErrExportConflict)
	}
	if t.Cursor == previous.Cursor {
		// The cursor holds still; only the in-flight marker may change.
		if t.Pages != previous.Pages {
			return fmt.Errorf("%w: page count changed without a cursor advance", ErrExportConflict)
		}
		if t.Pending != nil {
			if t.Pending.After != t.Cursor {
				return fmt.Errorf("%w: in-flight page does not start at the cursor", ErrExportConflict)
			}
			if previous.Pending != nil && !samePending(previous.Pending, t.Pending) {
				return fmt.Errorf("%w: in-flight page replaced", ErrExportConflict)
			}
		}
		return nil
	}
	// The cursor advanced by exactly one page.
	if t.Pages != previous.Pages+1 {
		return fmt.Errorf("%w: cursor advance must confirm exactly one page", ErrExportConflict)
	}
	if previous.Pending != nil {
		if t.Cursor != previous.Pending.Next {
			return fmt.Errorf("%w: advance does not resolve the in-flight page", ErrExportConflict)
		}
		if t.Pending != nil && t.Pending.After != t.Cursor {
			return fmt.Errorf("%w: new in-flight page does not start at the cursor", ErrExportConflict)
		}
	}
	return nil
}

// CheckExportTask reports whether a task snapshot could be appended without
// rewriting recorded progress. Callers can reject a conflicting resume before
// rebuilding any page.
func (a *Archive) CheckExportTask(task ExportTask) error {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return ErrClosed
	}
	return a.index.validateExportTask(task)
}

func (s *state) validateExportTask(t ExportTask) error {
	old, exists := s.tasks[t.ID]
	return validateExportTransition(old, exists, t)
}

func (s *state) applyExportTask(t ExportTask) {
	s.tasks[t.ID] = t.Clone()
}

// ExportTask returns the durable progress for a task identity. The boolean is
// false when the archive has never seen the task.
func (a *Archive) ExportTask(id string) (ExportTask, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return ExportTask{}, false, ErrClosed
	}
	task, ok := a.index.tasks[id]
	if !ok {
		return ExportTask{}, false, nil
	}
	return task.Clone(), true, nil
}

// ExportTasks returns every task in lexical identity order.
func (a *Archive) ExportTasks() ([]ExportTask, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	ids := make([]string, 0, len(a.index.tasks))
	for id := range a.index.tasks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	result := make([]ExportTask, 0, len(ids))
	for _, id := range ids {
		result = append(result, a.index.tasks[id].Clone())
	}
	return result, nil
}

// SaveExportTask appends a full task snapshot. A conflicting snapshot fails
// validation before anything is written.
func (a *Archive) SaveExportTask(task ExportTask) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return 0, err
	}
	task = task.Clone()
	record := a.newRecord(ExportRecord)
	record.Export = &task
	err := a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, err
	}
	return record.Generation, err
}

// sameExportTask reports whether two snapshots describe identical durable
// progress, including every pinned request field and the in-flight page.
func sameExportTask(a, b ExportTask) bool {
	return a.ID == b.ID && a.Target == b.Target && a.Generation == b.Generation &&
		a.After == b.After && a.Service == b.Service && a.Window.Equal(b.Window) &&
		a.Limit == b.Limit && a.Cursor == b.Cursor && a.Pages == b.Pages &&
		a.Complete == b.Complete && samePending(a.Pending, b.Pending)
}
