package exporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

var (
	ErrTarget      = errors.New("unknown export target")
	ErrDestination = errors.New("destination did not confirm delivery")
)

type Target struct {
	Name string
	URL  string
}

type Acknowledgment struct {
	PageID  string `json:"pageId"`
	Receipt string `json:"receipt"`
}

type Result struct {
	Page             Page            `json:"page"`
	Ack              *Acknowledgment `json:"ack,omitempty"`
	CommitGeneration uint64          `json:"commitGeneration,omitempty"`
	AlreadyConfirmed bool            `json:"alreadyConfirmed,omitempty"`
	// TaskID names the durable task this page belongs to. It is omitted for
	// ad-hoc deliveries that a caller drives itself with explicit cursors.
	TaskID string `json:"taskId,omitempty"`
	// Resumed reports that this call continued a task replayed from the
	// archive rather than starting a fresh one.
	Resumed bool `json:"resumed,omitempty"`
	// Backfilled reports that the destination had already accepted the page
	// durably and its verifiable receipt was recorded on a restart.
	Backfilled bool `json:"backfilled,omitempty"`
	// Complete reports that the task has no further pages.
	Complete bool `json:"complete,omitempty"`
}

type Sender struct {
	archive *store.Archive
	targets map[string]string
	client  *http.Client
}

func NewSender(archive *store.Archive, targets []Target, client *http.Client) (*Sender, error) {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	copy := *client
	copy.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	sender := &Sender{archive: archive, targets: make(map[string]string), client: &copy}
	for _, target := range targets {
		if !assemble.ValidLabel(target.Name) {
			return nil, errors.New("invalid target name")
		}
		if _, exists := sender.targets[target.Name]; exists {
			return nil, fmt.Errorf("duplicate target %q", target.Name)
		}
		parsed, err := url.Parse(target.URL)
		if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" ||
			(parsed.Scheme != "http" && parsed.Scheme != "https") {
			return nil, fmt.Errorf("invalid URL for target %q", target.Name)
		}
		sender.targets[target.Name] = parsed.String()
	}
	return sender, nil
}

func (s *Sender) Deliver(ctx context.Context, request Request) (Result, error) {
	if err := request.Validate(); err != nil {
		return Result{}, err
	}
	if _, ok := s.targets[request.Target]; !ok {
		return Result{}, ErrTarget
	}
	if request.TaskID != "" {
		return s.deliverTask(ctx, request)
	}
	page, err := s.pageFor(ctx, request, request.Generation, request.After)
	if err != nil {
		return Result{}, err
	}
	result := Result{Page: page, Complete: !page.More}
	if len(page.Traces) == 0 {
		return result, nil
	}
	if old, ok, err := s.archive.HasDelivery(request.Target, page.ID); err != nil {
		return Result{}, err
	} else if ok {
		result.Ack = &Acknowledgment{PageID: old.PageID, Receipt: old.Receipt}
		result.AlreadyConfirmed = true
		return result, nil
	}
	ack, err := s.send(ctx, s.targets[request.Target], page)
	if err != nil {
		return Result{}, err
	}
	position, err := s.confirm(page, ack)
	result.Ack = &ack
	result.CommitGeneration = position
	return result, err
}

// pageFor builds the next page at the fixed view generation. Generation zero
// means the current cut, and is resolved once per delivery so the cursor and
// the page contents refer to the same view.
func (s *Sender) pageFor(ctx context.Context, request Request, generation uint64, after string) (Page, error) {
	snapshot, err := s.archive.Snapshot(generation)
	if err != nil {
		return Page{}, err
	}
	cut := request
	cut.After = after
	return buildPage(ctx, snapshot, cut)
}

func (s *Sender) confirm(page Page, ack Acknowledgment) (uint64, error) {
	ids := make([]string, 0, len(page.Traces))
	for _, trace := range page.Traces {
		ids = append(ids, trace.ID)
	}
	return s.archive.Confirm(store.Delivery{
		Target: page.Target, PageID: ack.PageID, Receipt: ack.Receipt,
		After: page.After, Next: page.Next, Generation: page.Generation, TraceIDs: ids,
	})
}

func (s *Sender) send(ctx context.Context, target string, page Page) (Acknowledgment, error) {
	data, err := json.Marshal(page)
	if err != nil {
		return Acknowledgment{}, err
	}
	if len(data) > MaxPayloadBytes {
		return Acknowledgment{}, ErrPayloadTooLarge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(data))
	if err != nil {
		return Acknowledgment{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", page.ID)
	reply, err := s.client.Do(req)
	if err != nil {
		return Acknowledgment{}, errors.Join(ErrDestination, err)
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK && reply.StatusCode != http.StatusCreated {
		return Acknowledgment{}, fmt.Errorf("%w: status %d", ErrDestination, reply.StatusCode)
	}
	var ack Acknowledgment
	if err := intake.DecodeJSON(http.MaxBytesReader(nil, reply.Body, 16384), &ack); err != nil {
		return Acknowledgment{}, errors.Join(ErrDestination, err)
	}
	if ack.PageID != page.ID || !assemble.ValidLabel(ack.Receipt) ||
		strings.ContainsAny(ack.Receipt, "\r\n") {
		return Acknowledgment{}, fmt.Errorf("%w: invalid acknowledgment", ErrDestination)
	}
	return ack, nil
}
