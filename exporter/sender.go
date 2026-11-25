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
