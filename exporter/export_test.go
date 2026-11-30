package exporter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
	"spanfoundry/store"
)

func writeTrace(t *testing.T, archive *store.Archive, n uint64) uint64 {
	t.Helper()
	batch := intake.Batch{Source: "edge", Sequence: n, Spans: []assemble.Span{{
		TraceID: fmt.Sprintf("%032x", n), ID: "0000000000000001", Service: "edge", Source: "edge", Clock: "edge",
		Name: "request", Start: 10, End: 11, Status: assemble.OK,
	}}}
	got, err := archive.Accept(batch)
	if err != nil {
		t.Fatal(err)
	}
	return got.Generation
}

func TestReceiverAndCheckpointRoundTrip(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	receiverDir := t.TempDir()
	receiver, err := OpenReceiver(receiverDir)
	if err != nil {
		t.Fatal(err)
	}
	targetServer := httptest.NewServer(receiver.Handler())
	sender, err := NewSender(archive, []Target{{Name: "local", URL: targetServer.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	writeTrace(t, archive, 1)
	cut := writeTrace(t, archive, 2)
	req := Request{Target: "local", Generation: cut, Limit: 1}
	page, err := sender.Deliver(context.Background(), req)
	if err != nil || page.Ack == nil || !page.Page.More || page.CommitGeneration != cut+1 {
		t.Fatalf("first delivery: %+v %v", page, err)
	}
	again, err := sender.Deliver(context.Background(), req)
	if err != nil || !again.AlreadyConfirmed || *again.Ack != *page.Ack {
		t.Fatalf("confirmation: %+v %v", again, err)
	}
	req.After = page.Page.Next
	final, err := sender.Deliver(context.Background(), req)
	if err != nil || final.Ack == nil || final.Page.More {
		t.Fatalf("final delivery: %+v %v", final, err)
	}
	targetServer.Close()
	if err := receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	check, err := archive.Checkpoint("local")
	if err != nil || check.PageID != final.Page.ID || check.Next != final.Page.Next || check.Generation != cut {
		t.Fatalf("checkpoint: %+v %v", check, err)
	}
	receiver, err = OpenReceiver(receiverDir)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	saved, err := receiver.read(page.Page.ID)
	if err != nil || saved.Ack != *page.Ack || !slices.Equal(saved.Page.Traces[0].Path, []string{"0000000000000001"}) {
		t.Fatalf("saved: %+v %v", saved, err)
	}
}

func TestInvalidAckDoesNotAdvanceCheckpoint(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	writeTrace(t, a, 1)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(Acknowledgment{PageID: "another-page", Receipt: "receipt"})
	}))
	defer fake.Close()
	sender, err := NewSender(a, []Target{{Name: "fake", URL: fake.URL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Deliver(context.Background(), Request{Target: "fake", Limit: 1}); !errors.Is(err, ErrDestination) {
		t.Fatal(err)
	}
	if _, err := a.Checkpoint("fake"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestExistingDropIsNotReevaluatedAfterPolicyChange(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Activate(sample.Policy{Version: 1, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	writeTrace(t, a, 1)
	if _, err := a.Activate(sample.Policy{Version: 2, DefaultRate: 10000}); err != nil {
		t.Fatal(err)
	}
	writeTrace(t, a, 2)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	view, _ := a.Snapshot(0)
	page, err := buildPage(context.Background(), view, Request{Target: "local", Limit: 2})
	if err != nil || len(page.Traces) != 1 || page.Traces[0].ID != fmt.Sprintf("%032x", 2) {
		t.Fatalf("page: %+v %v", page, err)
	}
}

// TestSealPreservesExportEligibility confirms that a sealed, kept trace and its
// recorded decision survive a reopen, and that export honours the same bits.
func TestSealPreservesExportEligibility(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Activate(sample.Policy{Version: 1, DefaultRate: sample.BasisPoints}); err != nil {
		t.Fatal(err)
	}
	writeTrace(t, a, 1)
	if _, err := a.Seal(fmt.Sprintf("%032x", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Activate(sample.Policy{Version: 2, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	writeTrace(t, a, 2)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	view, _ := a.Snapshot(0)
	page, err := buildPage(context.Background(), view, Request{Target: "local", Limit: 2})
	if err != nil || len(page.Traces) != 1 || page.Traces[0].ID != fmt.Sprintf("%032x", 1) {
		t.Fatalf("sealed kept page: %+v %v", page, err)
	}
}
