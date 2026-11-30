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
	"spanfoundry/query"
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

type exportFixture struct {
	archive *store.Archive
}

func newExportFixture(t *testing.T) exportFixture {
	t.Helper()
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return exportFixture{archive: a}
}

func (f exportFixture) accept(t *testing.T, source string, sequence uint64, spans ...assemble.Span) {
	t.Helper()
	if _, err := f.archive.Accept(intake.Batch{Source: source, Sequence: sequence, Spans: spans}); err != nil {
		t.Fatal(err)
	}
}

func projectSpan(id int, service string, start, end int64, parent *string) assemble.Span {
	return assemble.Span{
		TraceID: "00000000000000000000000000000002", ID: fmt.Sprintf("%016x", id),
		Source: service, Service: service, Clock: service, Name: "hop",
		Start: start, End: end, Status: assemble.OK, ParentID: parent,
	}
}

// A selected child whose parent is filtered out of the service view must keep
// its causal boundary: it is not promoted to a root, it appears in References
// with the parent ID, and it never contributes to the projected path.
func TestServiceViewDistinguishesBoundariesWithoutRootingChild(t *testing.T) {
	gateway := projectSpan(1, "gateway", 0, 100, nil)
	checkout := projectSpan(2, "checkout", 10, 90, &gateway.ID)

	t.Run("missing-parent", func(t *testing.T) {
		f := newExportFixture(t)
		defer f.archive.Close()
		f.accept(t, "checkout", 1, checkout)
		snapshot, _ := f.archive.Snapshot(0)
		page, err := buildPage(context.Background(), snapshot, Request{Target: "local", Limit: 5, Service: "checkout"})
		if err != nil {
			t.Fatal(err)
		}
		trace := page.Traces[0]
		if len(trace.Roots) != 0 || len(trace.Path) != 0 {
			t.Fatalf("boundary child was rooted: roots=%v path=%v", trace.Roots, trace.Path)
		}
		want := []query.Reference{{Child: checkout.ID, Parent: gateway.ID, Boundary: query.MissingParent}}
		if !slices.Equal(trace.References, want) {
			t.Fatalf("references: %+v", trace.References)
		}
	})

	t.Run("outside-service", func(t *testing.T) {
		f := newExportFixture(t)
		defer f.archive.Close()
		f.accept(t, "gateway", 1, gateway)
		f.accept(t, "checkout", 1, checkout)
		snapshot, _ := f.archive.Snapshot(0)
		page, err := buildPage(context.Background(), snapshot, Request{Target: "local", Limit: 5, Service: "checkout"})
		if err != nil {
			t.Fatal(err)
		}
		trace := page.Traces[0]
		if len(trace.Roots) != 0 || len(trace.Path) != 0 {
			t.Fatalf("filtered child was rooted: roots=%v path=%v", trace.Roots, trace.Path)
		}
		want := []query.Reference{{Child: checkout.ID, Parent: gateway.ID, Boundary: query.OutsideService}}
		if !slices.Equal(trace.References, want) {
			t.Fatalf("references: %+v", trace.References)
		}
	})

	t.Run("true-root-stays-root", func(t *testing.T) {
		f := newExportFixture(t)
		defer f.archive.Close()
		root := projectSpan(1, "checkout", 0, 100, nil)
		child := projectSpan(2, "checkout", 10, 90, &root.ID)
		f.accept(t, "checkout", 1, root, child)
		snapshot, _ := f.archive.Snapshot(0)
		page, err := buildPage(context.Background(), snapshot, Request{Target: "local", Limit: 5, Service: "checkout"})
		if err != nil {
			t.Fatal(err)
		}
		trace := page.Traces[0]
		if !slices.Equal(trace.Roots, []string{root.ID}) || len(trace.References) != 0 ||
			!slices.Equal(trace.Path, []string{root.ID, child.ID}) {
			t.Fatalf("true root projection: %+v", trace)
		}
		wantEdge := assemble.Edge{Child: child.ID, Parent: root.ID, Present: true}
		if !slices.Equal(trace.Edges, []assemble.Edge{wantEdge}) {
			t.Fatalf("edges: %+v", trace.Edges)
		}
	})
}

// Resending the same generation produces the identical page ID, and reading
// the original page back from the receiver preserves the original boundary
// even after a later generation fills in the parent. Only a new export changes.
func TestBoundaryPageIdentityIsStableAcrossGenerations(t *testing.T) {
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
	target := httptest.NewServer(receiver.Handler())
	sender, err := NewSender(archive, []Target{{Name: "local", URL: target.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	gateway := projectSpan(1, "gateway", 0, 100, nil)
	checkout := projectSpan(2, "checkout", 10, 90, &gateway.ID)
	receipt, err := archive.Accept(intake.Batch{Source: "checkout", Sequence: 1, Spans: []assemble.Span{checkout}})
	if err != nil {
		t.Fatal(err)
	}
	cut := receipt.Generation

	request := Request{Target: "local", Generation: cut, Limit: 1, Service: "checkout"}
	first, err := sender.Deliver(context.Background(), request)
	if err != nil || first.Ack == nil {
		t.Fatalf("first delivery: %+v %v", first, err)
	}
	original := first.Page
	if len(original.Traces[0].Roots) != 0 || len(original.Traces[0].References) != 1 ||
		original.Traces[0].References[0].Boundary != query.MissingParent {
		t.Fatalf("first page boundary: %+v", original.Traces[0])
	}
	again, err := sender.Deliver(context.Background(), request)
	if err != nil || again.Page.ID != original.ID {
		t.Fatalf("resend changed page identity: %q vs %q (%v)", again.Page.ID, original.ID, err)
	}

	// A later generation fills in the parent. The fixed-generation export of
	// the original cut must not change, and the stored page readback keeps its
	// original missing-parent boundary.
	archive.Accept(intake.Batch{Source: "gateway", Sequence: 1, Spans: []assemble.Span{gateway}})
	late, err := sender.Deliver(context.Background(), request)
	if err != nil || late.Page.ID != original.ID || late.AlreadyConfirmed == false {
		t.Fatalf("fixed-generation resend after new generation: %+v %v", late, err)
	}
	saved, err := receiver.read(original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Page.ID != original.ID || len(saved.Page.Traces[0].References) != 1 ||
		saved.Page.Traces[0].References[0].Boundary != query.MissingParent ||
		saved.Page.Traces[0].References[0].Parent != gateway.ID {
		t.Fatalf("stored page boundary changed: %+v", saved.Page.Traces[0])
	}

	// A fresh export at the latest generation sees the outside-service
	// boundary and a different page identity.
	snapshot, _ := archive.Snapshot(0)
	fresh, err := buildPage(context.Background(), snapshot, Request{Target: "local", Limit: 1, Service: "checkout"})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ID == original.ID || fresh.Traces[0].References[0].Boundary != query.OutsideService ||
		fresh.Traces[0].Revision <= cut {
		t.Fatalf("fresh export did not advance: %+v", fresh.Traces[0])
	}

	target.Close()
	if err := receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
}
