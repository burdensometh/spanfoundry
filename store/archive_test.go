package store_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
	"spanfoundry/store"
)

func span(source string, trace, id uint64, parent *string) assemble.Span {
	return assemble.Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", id), ParentID: parent,
		Name: "request", Source: source, Clock: source, Service: source,
		Start: int64(id), End: int64(id + 20), Status: assemble.OK,
	}
}

func incoming(seq uint64, spans ...assemble.Span) intake.Batch {
	return intake.Batch{Source: spans[0].Source, Sequence: seq, Spans: spans}
}

func TestV1RoundTripWithLateSpanAndHistoricalDecision(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{SegmentBytes: 512, Now: func() time.Time { return time.Unix(0, 75) }})
	if err != nil {
		t.Fatal(err)
	}
	root := span("edge", 1, 1, nil)
	child := span("worker", 1, 2, &root.ID)
	_, err = archive.Activate(sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: 0})
	if err != nil {
		t.Fatal(err)
	}
	first, err := archive.Accept(incoming(4, child))
	if err != nil {
		t.Fatal(err)
	}
	_, err = archive.Activate(sample.Policy{Version: 2, EffectiveAt: 20, DefaultRate: 10000})
	if err != nil {
		t.Fatal(err)
	}
	second, err := archive.Accept(incoming(4, root))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := archive.Snapshot(first.Generation)
	check, err := before.Read(root.TraceID)
	if err != nil || check.Keep || check.Decision.PolicyVersion != 1 || check.Revision.State != assemble.Incomplete {
		t.Fatalf("initial: %+v %v", check, err)
	}
	if _, err := store.Open(dir, store.Options{ReadOnly: true}); err == nil {
		t.Fatal("reader acquired a lock on a live writable archive")
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	before, _ = archive.Snapshot(first.Generation)
	after, _ := archive.Snapshot(second.Generation)
	old, err := before.Read(root.TraceID)
	if err != nil || old.Keep || old.Decision.Rationale != "unknown" {
		t.Fatalf("old: %+v %v", old, err)
	}
	latest, err := after.Read(root.TraceID)
	if err != nil || !latest.Keep || latest.Revision.State != assemble.Complete {
		t.Fatalf("latest: %+v %v", latest, err)
	}
	versions, err := after.History(root.TraceID)
	if err != nil || !slices.Equal(versions, []uint64{first.Generation, second.Generation}) {
		t.Fatalf("versions: %v %v", versions, err)
	}
	report, err := archive.Verify(0)
	if err != nil || report.Format != 1 || report.Frames != 4 || len(report.Segments) < 2 ||
		report.Records[store.BatchRecord] != 2 || report.Retained != 1 || len(report.Sources) != 2 {
		t.Fatalf("audit: %+v %v", report, err)
	}
	records, _, err := archive.Record(second.Generation)
	if err != nil || len(records.Batch.Spans) != 1 || records.Batch.Spans[0].ParentID != nil {
		t.Fatalf("wire source: %+v %v", records, err)
	}
}

func TestSyncFaultSeparatesRolledBackAndCommitted(t *testing.T) {
	dir := t.TempDir()
	trigger := store.BeforeSync
	injected := errors.New("controlled disk fault")
	fault := func(e store.Event) error {
		if e.Stage == trigger {
			return injected
		}
		return nil
	}
	a, err := store.Open(dir, store.Options{Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	batch := incoming(10, span("edge", 30, 1, nil))
	if _, err := a.Accept(batch); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	s, _ := a.Status()
	if s.Generation != 0 || s.Traces != 0 {
		t.Fatal(s)
	}
	trigger = store.AfterSync
	r, err := a.Accept(batch)
	if !errors.Is(err, store.ErrAlreadyCommitted) || r.Generation != 1 {
		t.Fatalf("receipt: %+v %v", r, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	s, _ = a.Status()
	if s.Generation != 1 || s.Traces != 1 || s.Sources[0].Highest != 10 {
		t.Fatal(s)
	}
}

func TestWritableReopenDropsOneIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	first := span("edge", 10, 1, nil)
	second := span("edge", 20, 2, nil)
	if _, err := a.Accept(incoming(1, first)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Accept(incoming(2, second)); err != nil {
		t.Fatal(err)
	}
	_, loc, err := a.Record(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(dir, loc.File), loc.Offset+loc.Size-2); err != nil {
		t.Fatal(err)
	}
	if r, err := store.Open(dir, store.Options{ReadOnly: true}); err == nil {
		r.Close()
		t.Fatal("read-only check ignored the torn tail")
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	view, _ := a.Snapshot(0)
	if _, err := view.Read(second.TraceID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := view.Read(first.TraceID); err != nil {
		t.Fatal(err)
	}
	if receipt, err := a.Accept(incoming(2, second)); err != nil || receipt.Generation != 2 {
		t.Fatalf("receipt: %+v %v", receipt, err)
	}
}

func TestConflictingIdentityDoesNotCommitOtherTraces(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	first := span("origin", 2, 1, nil)
	if _, err := a.Accept(incoming(1, first)); err != nil {
		t.Fatal(err)
	}
	altered := first
	altered.Name = "conflict"
	other := span("origin", 1, 2, nil)
	if _, err := a.Accept(incoming(2, other, altered)); !errors.Is(err, assemble.ErrConflict) {
		t.Fatal(err)
	}
	status, _ := a.Status()
	if status.Generation != 1 || status.Traces != 1 {
		t.Fatal(status)
	}
}

func TestConcurrentBatchesPublishDistinctGenerations(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var group sync.WaitGroup
	for n := uint64(1); n <= 12; n++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := a.Accept(incoming(n, span("ingress", n, 1, nil))); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	s, err := a.Status()
	if err != nil || s.Traces != 12 || s.Generation != 12 || s.Sources[0].Highest != 12 {
		t.Fatalf("status %+v %v", s, err)
	}
}

func TestSubtreeDecisionWaitsForParentAndOnlyReratesNewRevision(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	_, err = archive.Activate(sample.Policy{
		Version: 1, EffectiveAt: 0, DefaultRate: 0,
		Rules: []sample.Rule{{
			Name: "checkout-subtree", Service: "checkout", Subtree: true, OnlyComplete: true, Keep: true,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	gateway := span("gateway", 7, 10, nil)
	checkout := span("checkout", 7, 11, &gateway.ID)
	inventory := span("inventory", 7, 12, &checkout.ID)
	inventory.Status = assemble.Error
	// One source delivers all three spans, as a single agent collection would.
	for _, member := range []*assemble.Span{&checkout, &inventory} {
		member.Source = gateway.Source
	}

	// The error descends from checkout, but checkout's own parent is missing,
	// so the subtree rule cannot fire and the zero default rate drops it.
	partial, err := archive.Accept(incoming(1, checkout, inventory))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := archive.Snapshot(partial.Generation)
	dropped, err := before.Read(gateway.TraceID)
	if err != nil || dropped.Keep || dropped.Decision.Rationale != "default-rate" ||
		dropped.Decision.PolicyVersion != 1 || dropped.Decision.ServiceSpanID != "" {
		t.Fatalf("incomplete decision: %+v %v", dropped, err)
	}

	// Completing the parent produces a new revision whose decision names the
	// rule version, the checkout service span and the inventory error span.
	completed, err := archive.Accept(incoming(2, gateway))
	if err != nil {
		t.Fatal(err)
	}
	after, _ := archive.Snapshot(completed.Generation)
	kept, err := after.Read(gateway.TraceID)
	if err != nil || !kept.Keep || kept.Revision.State != assemble.Complete ||
		kept.Decision.PolicyVersion != 1 || kept.Decision.Rationale != "rule:checkout-subtree" ||
		kept.Decision.ServiceSpanID != checkout.ID || kept.Decision.ErrorSpanID != inventory.ID {
		t.Fatalf("completed decision: %+v %v", kept, err)
	}

	// The earlier revision keeps the decision it was published with.
	historical, err := before.Read(gateway.TraceID)
	if err != nil || historical.Keep || historical.Decision.Rationale != "default-rate" ||
		historical.Decision.ServiceSpanID != "" {
		t.Fatalf("historical decision: %+v %v", historical, err)
	}

	// A repeated payload adds no revision and therefore rerates nothing. The
	// batch still commits, but the stored decision stays the published one.
	repeat, err := archive.Accept(incoming(3, checkout))
	if err != nil || repeat.Accepted != 0 || repeat.Repeated != 1 || repeat.Generation != completed.Generation+1 {
		t.Fatalf("repeat: %+v %v", repeat, err)
	}
	latest, _ := archive.Snapshot(0)
	again, err := latest.Read(gateway.TraceID)
	if err != nil || again.Revision.Generation != kept.Revision.Generation ||
		!again.Keep || again.Decision.ServiceSpanID != checkout.ID ||
		again.Decision.PolicyVersion != 1 || again.Decision.Rationale != "rule:checkout-subtree" {
		t.Fatalf("repeat decision: %+v %v", again, err)
	}
}
