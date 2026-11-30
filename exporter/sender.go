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
	"spanfoundry/query"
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
	Page             Page             `json:"page"`
	Ack              *Acknowledgment  `json:"ack,omitempty"`
	CommitGeneration uint64           `json:"commitGeneration,omitempty"`
	AlreadyConfirmed bool             `json:"alreadyConfirmed,omitempty"`
	Watermark        *store.Watermark `json:"watermark,omitempty"`
}

// SwitchResult reports a conversion from the v1 global cursor to per-segment
// positions. Switched distinguishes a fresh conversion from a rerun that found
// the switch already installed.
type SwitchResult struct {
	Watermark        store.Watermark `json:"watermark"`
	CommitGeneration uint64          `json:"commitGeneration,omitempty"`
	Switched         bool            `json:"switched"`
}

// SwitchRequest is the caller's original delivery query. The confirmed prefix
// these conditions select at the fixed read is what the switch converts.
type SwitchRequest struct {
	Target     string
	Generation uint64
	After      string
	Service    string
	Window     query.Window
}

func (s *Sender) Switch(request SwitchRequest) (SwitchResult, error) {
	if !assemble.ValidLabel(request.Target) || request.Generation == 0 ||
		(request.After != "" && !assemble.ValidID(request.After, 16)) ||
		(request.Service != "" && !assemble.ValidLabel(request.Service)) {
		return SwitchResult{}, ErrInvalid
	}
	if err := request.Window.Validate(); err != nil {
		return SwitchResult{}, errors.Join(ErrInvalid, err)
	}
	if _, ok := s.targets[request.Target]; !ok {
		return SwitchResult{}, ErrTarget
	}
	watermark, generation, switched, err := s.archive.Switch(store.SwitchRequest{
		Target: request.Target, Generation: request.Generation, After: request.After,
		Service: request.Service,
		Window:  store.Window{From: request.Window.From, Until: request.Window.Until},
	})
	if err != nil {
		return SwitchResult{}, err
	}
	return SwitchResult{Watermark: watermark, CommitGeneration: generation, Switched: switched}, nil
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
	target, ok := s.targets[request.Target]
	if !ok {
		return Result{}, ErrTarget
	}
	switched, hasWatermark, err := s.archive.Watermark(request.Target)
	if err != nil {
		return Result{}, err
	}
	if hasWatermark {
		return s.deliverSwitched(ctx, target, request, switched)
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return Result{}, err
	}
	page, err := buildPage(ctx, snapshot, request)
	if err != nil {
		return Result{}, err
	}
	result := Result{Page: page}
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

	ack, err := s.send(ctx, target, page)
	if err != nil {
		return Result{}, err
	}
	ids := make([]string, 0, len(page.Traces))
	for _, trace := range page.Traces {
		ids = append(ids, trace.ID)
	}
	position, err := s.archive.Confirm(store.Delivery{
		Target: page.Target, PageID: ack.PageID, Receipt: ack.Receipt,
		After: page.After, Next: page.Next, Generation: page.Generation, TraceIDs: ids,
	})
	result.Ack = &ack
	result.CommitGeneration = position
	return result, err
}

// deliverSwitched continues a target through its installed segment watermark.
// The fixed read, filters and cursor must be the ones the switch converted.
// A page built from the request is either the next continuation position or a
// retry of a page that was already confirmed; anything else refuses.
func (s *Sender) deliverSwitched(ctx context.Context, target string, request Request, watermark store.Watermark) (Result, error) {
	if request.Generation != watermark.Generation || request.Service != watermark.Service ||
		(request.Window.From != nil && watermark.From != nil && *request.Window.From != *watermark.From) ||
		(request.Window.From == nil) != (watermark.From == nil) ||
		(request.Window.Until != nil && watermark.Until != nil && *request.Window.Until != *watermark.Until) ||
		(request.Window.Until == nil) != (watermark.Until == nil) {
		return Result{}, errors.Join(store.ErrWatermarkMismatch, ErrInvalid)
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return Result{}, err
	}
	page, err := buildPage(ctx, snapshot, request)
	if err != nil {
		return Result{}, err
	}
	result := Result{Page: page, Watermark: &watermark}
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
	if request.After != watermark.Next {
		return Result{}, errors.Join(store.ErrWatermarkGap, ErrInvalid)
	}
	ack, err := s.send(ctx, target, page)
	if err != nil {
		return Result{}, err
	}
	ids := make([]string, 0, len(page.Traces))
	for _, trace := range page.Traces {
		ids = append(ids, trace.ID)
	}
	position, advanced, err := s.archive.Advance(store.Delivery{
		Target: page.Target, PageID: ack.PageID, Receipt: ack.Receipt,
		After: page.After, Next: page.Next, Generation: page.Generation, TraceIDs: ids,
	})
	result.Ack = &ack
	result.CommitGeneration = position
	result.Watermark = &advanced
	return result, err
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
