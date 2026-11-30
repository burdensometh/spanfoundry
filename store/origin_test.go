package store_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/store"
)

func originSpan(source, trace string, id uint64, parent *string) assemble.Span {
	return assemble.Span{
		TraceID: trace, ID: fmt.Sprintf("%016x", id), ParentID: parent,
		Name: "request", Source: source, Clock: source, Service: source,
		Start: int64(id), End: int64(id + 20), Status: assemble.OK,
	}
}

func originsBySpan(t *testing.T, trace store.Trace) map[string]store.SpanOrigin {
	t.Helper()
	result := make(map[string]store.SpanOrigin, len(trace.Origins))
	for _, origin := range trace.Origins {
		if _, exists := result[origin.SpanID]; exists {
			t.Fatalf("duplicate origin for %s", origin.SpanID)
		}
		result[origin.SpanID] = origin
	}
	return result
}

func TestOriginsCreditFirstBatchPerSpanAndGeneration(t *testing.T) {
	const trace = "0000000000000000000000000000000a"
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := originSpan("edge", trace, 1, nil)
	child := originSpan("worker", trace, 2, &root.ID)
	childBatch := incoming(7, child)
	first, err := a.Accept(childBatch)
	if err != nil {
		t.Fatal(err)
	}
	// A second source commits the late parent at the same sequence number.
	parentBatch := incoming(7, root)
	second, err := a.Accept(parentBatch)
	if err != nil {
		t.Fatal(err)
	}
	traceAt, err := a.Snapshot(second.Generation)
	if err != nil {
		t.Fatal(err)
	}
	view, err := traceAt.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	origins := originsBySpan(t, view)
	if got := origins[child.ID]; got.Source != "worker" || got.Sequence != 7 ||
		got.Generation != first.Generation || got.Location.File == "" || got.Location.Size == 0 {
		t.Fatalf("child origin: %+v", got)
	}
	if got := origins[root.ID]; got.Source != "edge" || got.Sequence != 7 || got.Generation != second.Generation {
		t.Fatalf("parent origin: %+v", got)
	}
	if len(view.Origins) != 2 || view.Origins[0].SpanID != root.ID || view.Origins[1].SpanID != child.ID {
		t.Fatalf("origin order follows members: %+v", view.Origins)
	}
	// The frame location names the batch frame that first carried the span.
	record, location, err := a.Record(origins[root.ID].Generation)
	if err != nil {
		t.Fatal(err)
	}
	if record.Batch == nil || record.Batch.Source != "edge" || locationsDiffer(location, origins[root.ID].Location) {
		t.Fatalf("parent frame: %+v %+v", record.Batch, location)
	}
}

func locationsDiffer(a, b store.RecordLocation) bool {
	return a != b
}

func TestOriginsRespectGenerationCutAndLateParent(t *testing.T) {
	const trace = "0000000000000000000000000000000b"
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := originSpan("edge", trace, 1, nil)
	child := originSpan("worker", trace, 2, &root.ID)
	first, err := a.Accept(incoming(1, child))
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.Accept(incoming(2, root))
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.Snapshot(first.Generation)
	if err != nil {
		t.Fatal(err)
	}
	early, err := old.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	if len(early.Origins) != 1 || early.Origins[0].SpanID != child.ID {
		t.Fatalf("old cut should only credit the visible child: %+v", early.Origins)
	}
	latest, err := a.Snapshot(second.Generation)
	if err != nil {
		t.Fatal(err)
	}
	after, err := latest.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Origins) != 2 {
		t.Fatalf("late parent should join with its own origin: %+v", after.Origins)
	}
	origins := originsBySpan(t, after)
	if origins[root.ID].Source != "edge" || origins[root.ID].Generation != second.Generation {
		t.Fatalf("late parent origin: %+v", origins[root.ID])
	}
}

func TestOriginsKeepOriginalAcrossRepeatSealAndResend(t *testing.T) {
	const trace = "0000000000000000000000000000000c"
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := originSpan("edge", trace, 1, nil)
	first, err := a.Accept(incoming(5, root))
	if err != nil {
		t.Fatal(err)
	}
	// Exact repeat from the same source and sequence: no new origin.
	if _, err := a.Accept(incoming(5, root)); err != nil {
		t.Fatal(err)
	}
	// Another source resends the same span under its own sequence: ignored.
	resend := originSpan("mirror", trace, 1, nil)
	if _, err := a.Accept(incoming(9, resend)); !errors.Is(err, assemble.ErrConflict) {
		t.Fatalf("resend from another source must conflict on identity: %v", err)
	}
	// Seal publishes a new revision but no new members.
	sealed, err := a.Seal(trace)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	view, err := latest.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	origins := originsBySpan(t, view)
	_, firstLocation, err := a.Record(first.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if got := origins[root.ID]; got.Source != "edge" || got.Sequence != 5 ||
		got.Generation != first.Generation || got.Location != firstLocation {
		t.Fatalf("seal changed origin: %+v", got)
	}
	if len(view.Origins) != 1 || view.Revision.Generation != sealed.Generation {
		t.Fatalf("seal view: %+v", view)
	}
}

func TestOriginsAbsentWhenBatchRollsBack(t *testing.T) {
	const trace = "0000000000000000000000000000000d"
	dir := t.TempDir()
	injected := errors.New("controlled disk fault")
	armed := true
	fault := func(e store.Event) error {
		if armed && e.Stage == store.BeforeSync && e.Generation == 1 {
			return injected
		}
		return nil
	}
	a, err := store.Open(dir, store.Options{Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	root := originSpan("edge", trace, 1, nil)
	batch := incoming(1, root)
	if _, err := a.Accept(batch); !errors.Is(err, injected) {
		t.Fatalf("expected rollback: %v", err)
	}
	snapshot, err := a.SnapshotAt(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snapshot.Read(trace); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("rolled-back trace must be invisible: %v", err)
	}
	status, err := a.Status()
	if err != nil || status.Generation != 0 || status.Traces != 0 {
		t.Fatalf("rollback status: %+v %v", status, err)
	}
	// A legitimate resubmission commits the batch and its credentials.
	armed = false
	receipt, err := a.Accept(batch)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := a.Snapshot(receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	view, err := committed.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Origins) != 1 {
		t.Fatalf("resubmitted batch credentials missing: %+v", view.Origins)
	}
	origin := view.Origins[0]
	if origin.SpanID != root.ID || origin.Source != "edge" || origin.Sequence != 1 ||
		origin.Generation != receipt.Generation {
		t.Fatalf("resubmitted origin: %+v", origin)
	}
	_, location, err := a.Record(receipt.Generation)
	if err != nil || origin.Location != location {
		t.Fatalf("resubmitted location: %+v %v", origin.Location, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOriginsAbsentForRolledBackSiblingTrace(t *testing.T) {
	const kept = "00000000000000000000000000000011"
	const spoiled = "00000000000000000000000000000012"
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := originSpan("edge", kept, 1, nil)
	if _, err := a.Accept(incoming(1, root)); err != nil {
		t.Fatal(err)
	}
	// A batch that both adds a fresh trace and conflicts on an existing span
	// must not commit either origin.
	fresh := originSpan("edge", kept, 3, nil)
	fresh.TraceID = spoiled
	altered := root
	altered.Name = "conflict"
	if _, err := a.Accept(incoming(2, fresh, altered)); !errors.Is(err, assemble.ErrConflict) {
		t.Fatalf("expected conflict: %v", err)
	}
	view, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.Read(spoiled); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("spoiled trace must be invisible: %v", err)
	}
	status, err := a.Status()
	if err != nil || status.Traces != 1 || status.Generation != 1 {
		t.Fatalf("status after rollback: %+v %v", status, err)
	}
}

func TestOriginsSurviveReopenAndResubmit(t *testing.T) {
	const trace = "0000000000000000000000000000000e"
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{Now: func() time.Time { return time.Unix(0, 1) }})
	if err != nil {
		t.Fatal(err)
	}
	root := originSpan("edge", trace, 1, nil)
	first, err := a.Accept(incoming(3, root))
	if err != nil {
		t.Fatal(err)
	}
	before, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	online, err := before.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	after, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	offline, err := after.Read(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !sameOrigins(online.Origins, offline.Origins) {
		t.Fatalf("reopen changed provenance: %+v vs %+v", online.Origins, offline.Origins)
	}
	if got := offline.Origins[0]; got.Source != "edge" || got.Sequence != 3 || got.Generation != first.Generation {
		t.Fatalf("offline origin: %+v", got)
	}
}

func sameOrigins(a, b []store.SpanOrigin) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
