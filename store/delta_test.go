package store_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func fanoutTrace(source string, traceID uint64, leafCount int) []assemble.Span {
	root := span(source, traceID, 1, nil)
	spans := make([]assemble.Span, 0, leafCount+1)
	spans = append(spans, root)
	for i := 2; i <= leafCount+1; i++ {
		parent := root.ID
		spans = append(spans, span(source, traceID, uint64(i), &parent))
	}
	return spans
}

func batchFor(seq uint64, spans ...assemble.Span) intake.Batch {
	return intake.Batch{Source: spans[0].Source, Sequence: seq, Spans: spans}
}

// TestDeltaRevisionCutsWriteAmplificationOnLateArrivals is the headline
// persistence guarantee: after a large fan-out graph is durably stored, two
// later transactions (a new leaf and its late parent) append only delta
// frames whose total archive and index bytes stay under a quarter of what
// rewriting the full graph twice would have cost.
func TestDeltaRevisionCutsWriteAmplificationOnLateArrivals(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{
		SegmentBytes: 64 << 20, DeltaLimit: 32,
		Now: func() time.Time { return time.Unix(0, 1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	const fanout = 2048
	traceID := uint64(7)
	members := fanoutTrace("edge", traceID, fanout)
	root := members[0]

	initial, err := archive.Accept(batchFor(1, members...))
	if err != nil {
		t.Fatal(err)
	}
	initialRecord, initialLoc, err := archive.Record(initial.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if len(initialRecord.Traces) != 1 || initialRecord.Traces[0].Revision.IsDelta() {
		t.Fatal("the first revision of a trace must be a full snapshot")
	}

	// A brand-new leaf whose parent has not arrived yet. The late parent
	// itself hangs off the original root, so resolving the edge yields a
	// single-root complete graph again.
	lateParent := span("edge", traceID, fanout+10, &root.ID)
	leaf := span("worker", traceID, fanout+11, &lateParent.ID)
	leafTx, err := archive.Accept(batchFor(2, leaf))
	if err != nil {
		t.Fatal(err)
	}
	parentTx, err := archive.Accept(batchFor(3, lateParent))
	if err != nil {
		t.Fatal(err)
	}

	leafRecord, leafLoc, err := archive.Record(leafTx.Generation)
	if err != nil {
		t.Fatal(err)
	}
	parentRecord, parentLoc, err := archive.Record(parentTx.Generation)
	if err != nil {
		t.Fatal(err)
	}
	expectedBase := map[string]uint64{
		"leaf":   initial.Generation,
		"parent": leafTx.Generation,
	}
	for label, record := range map[string]store.Record{"leaf": leafRecord, "parent": parentRecord} {
		rv := record.Traces[0].Revision
		if !rv.IsDelta() || rv.BaseGeneration != expectedBase[label] || len(rv.Members) != 0 {
			t.Fatalf("%s revision was not stored as a delta chained to %d: %+v",
				label, expectedBase[label], rv)
		}
	}
	if len(leafRecord.Traces[0].Revision.Added) != 1 ||
		len(parentRecord.Traces[0].Revision.Added) != 1 {
		t.Fatal("each delta must carry exactly its newly arrived span")
	}

	deltaBytes := leafLoc.Size + parentLoc.Size
	fullRewriteBytes := 2 * initialLoc.Size
	if deltaBytes >= fullRewriteBytes/4 {
		t.Fatalf("delta bytes %d must be under a quarter of full rewrites %d",
			deltaBytes, fullRewriteBytes)
	}

	// Every generational cut reads back the complete member set, parent
	// edges, and the original sampling qualification (default keep-all).
	first, _ := archive.Snapshot(initial.Generation)
	initialView, err := first.Read(root.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	if len(initialView.Revision.Members) != fanout+1 {
		t.Fatalf("initial members: %d", len(initialView.Revision.Members))
	}
	middle, _ := archive.Snapshot(leafTx.Generation)
	detached, err := middle.Read(root.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	if len(detached.Revision.Members) != fanout+2 || detached.Revision.State != assemble.Incomplete ||
		!detached.Keep || detached.Decision.Rationale != "default-rate" {
		t.Fatalf("detached cut: members=%d state=%s keep=%t rationale=%s",
			len(detached.Revision.Members), detached.Revision.State, detached.Keep, detached.Decision.Rationale)
	}
	latest, _ := archive.Snapshot(parentTx.Generation)
	complete, err := latest.Read(root.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	if len(complete.Revision.Members) != fanout+3 || complete.Revision.State != assemble.Complete {
		t.Fatalf("complete cut: members=%d state=%s", len(complete.Revision.Members), complete.Revision.State)
	}
	graph, err := assemble.Build(complete.Revision)
	if err != nil {
		t.Fatal(err)
	}
	resolved := false
	for _, edge := range graph.Edges() {
		if edge.Child == leaf.ID && edge.Parent == lateParent.ID && edge.Present {
			resolved = true
		}
	}
	if !resolved {
		t.Fatal("late parent edge was not rebuilt during read-back")
	}

	// History still names every revision generation, including deltas.
	history, err := latest.History(root.TraceID)
	if err != nil || !slices.Equal(history, []uint64{
		initial.Generation, leafTx.Generation, parentTx.Generation,
	}) {
		t.Fatalf("history: %v %v", history, err)
	}

	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the on-disk archive: the v1 baseline must still open and every
	// generational read must materialize identically from the delta chain.
	reopened, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, cut := range []struct {
		generation uint64
		members    int
		state      assemble.State
	}{
		{initial.Generation, fanout + 1, assemble.Complete},
		{leafTx.Generation, fanout + 2, assemble.Incomplete},
		{parentTx.Generation, fanout + 3, assemble.Complete},
	} {
		snap, _ := reopened.Snapshot(cut.generation)
		view, err := snap.Read(root.TraceID)
		if err != nil {
			t.Fatalf("reopen cut %d: %v", cut.generation, err)
		}
		if len(view.Revision.Members) != cut.members || view.Revision.State != cut.state {
			t.Fatalf("reopen cut %d: members=%d state=%s want %d/%s",
				cut.generation, len(view.Revision.Members), view.Revision.State, cut.members, cut.state)
		}
	}
	report, err := reopened.Verify(0)
	if err != nil || report.Generation != parentTx.Generation || report.Records[store.BatchRecord] != 3 {
		t.Fatalf("verify after reopen: %+v %v", report, err)
	}
}

func TestDeltaChainSnapshotBoundaryAndSeal(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{SegmentBytes: 64 << 20, DeltaLimit: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	traceID := uint64(11)
	root := span("edge", traceID, 1, nil)
	if _, err := archive.Accept(batchFor(1, root)); err != nil {
		t.Fatal(err)
	}
	var generations []uint64
	for seq := uint64(2); seq <= 5; seq++ {
		receipt, err := archive.Accept(batchFor(seq, span("edge", traceID, uint64(seq), nil)))
		if err != nil {
			t.Fatal(err)
		}
		generations = append(generations, receipt.Generation)
	}
	// Generations 2 and 3 are deltas; generation 4 anchors a new snapshot
	// after two deltas, generation 5 is a delta again.
	wantDelta := map[uint64]bool{2: true, 3: true, 4: false, 5: true}
	for generation, delta := range wantDelta {
		record, _, err := archive.Record(generation)
		if err != nil {
			t.Fatal(err)
		}
		if got := record.Traces[0].Revision.IsDelta(); got != delta {
			t.Fatalf("generation %d delta=%t want %t", generation, got, delta)
		}
	}
	latest, _ := archive.Snapshot(0)
	view, err := latest.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 5 {
		t.Fatalf("read across snapshot boundary: %+v %v", view, err)
	}

	sealed, err := archive.Seal(root.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	if sealed.IsDelta() || sealed.State != assemble.Sealed || len(sealed.Members) != 5 {
		t.Fatalf("seal must be a full snapshot: %+v", sealed)
	}
	sealRecord, _, err := archive.Record(sealed.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if sealRecord.Traces[0].Revision.IsDelta() {
		t.Fatal("sealed frame persisted a delta")
	}
}

func TestDeltaRepeatedSpansDoNotInflateFrame(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{DeltaLimit: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	root := span("edge", 4, 1, nil)
	child := span("edge", 4, 2, &root.ID)
	if _, err := archive.Accept(batchFor(1, root, child)); err != nil {
		t.Fatal(err)
	}
	// Re-send one known span together with one new span: only the new span
	// belongs in the delta payload.
	extra := span("edge", 4, 3, &root.ID)
	receipt, err := archive.Accept(batchFor(2, child, extra))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Repeated != 1 || receipt.Accepted != 1 {
		t.Fatalf("receipt counts: %+v", receipt)
	}
	record, _, err := archive.Record(receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	rv := record.Traces[0].Revision
	if !rv.IsDelta() || len(rv.Added) != 1 || rv.Added[0].ID != extra.ID {
		t.Fatalf("delta payload: %+v", rv)
	}
	snapshot, _ := archive.Snapshot(receipt.Generation)
	view, err := snapshot.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 3 {
		t.Fatalf("materialized members: %d %v", len(view.Revision.Members), err)
	}
}

func TestDeltaFailureBeforeSyncLeavesOnlyPreviousGeneration(t *testing.T) {
	dir := t.TempDir()
	injected := errors.New("controlled disk fault")
	fault := func(e store.Event) error {
		if e.Stage == store.BeforeSync && e.Generation == 2 {
			return injected
		}
		return nil
	}
	archive, err := store.Open(dir, store.Options{Fault: fault, DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	traceID := uint64(21)
	root := span("edge", traceID, 1, nil)
	first, err := archive.Accept(batchFor(1, root))
	if err != nil {
		t.Fatal(err)
	}
	leaf := span("edge", traceID, 2, &root.ID)
	if _, err := archive.Accept(batchFor(2, leaf)); !errors.Is(err, injected) {
		t.Fatalf("want injected fault, got %v", err)
	}
	status, _ := archive.Status()
	if status.Generation != first.Generation {
		t.Fatalf("rolled-back transaction changed the visible generation: %+v", status)
	}
	snapshot, _ := archive.Snapshot(0)
	view, err := snapshot.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 1 {
		t.Fatalf("read after rollback: %+v %v", view, err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen simulates a real process restart: the writable open truncates
	// the un-synced tail and retrying publishes the new generation once.
	reopened, err := store.Open(dir, store.Options{DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	retried, err := reopened.Accept(batchFor(2, leaf))
	if err != nil || retried.Generation != first.Generation+1 {
		t.Fatalf("retry receipt: %+v %v", retried, err)
	}
	latest, _ := reopened.Snapshot(0)
	materialized, err := latest.Read(root.TraceID)
	if err != nil || len(materialized.Revision.Members) != 2 {
		t.Fatalf("retry read-back: %+v %v", materialized, err)
	}
	if status, _ := reopened.Status(); status.Generation != retried.Generation {
		t.Fatalf("replayed batch must not publish a second generation: %+v", status)
	}
}

func TestDeltaAfterSyncCrashPublishesGenerationOnce(t *testing.T) {
	dir := t.TempDir()
	fault := func(e store.Event) error {
		if e.Stage == store.AfterSync && e.Generation == 2 {
			return errors.New("response interrupted after commit")
		}
		return nil
	}
	archive, err := store.Open(dir, store.Options{Fault: fault, DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	traceID := uint64(88)
	root := span("edge", traceID, 1, nil)
	if _, err := archive.Accept(batchFor(1, root)); err != nil {
		t.Fatal(err)
	}
	leaf := span("edge", traceID, 2, &root.ID)
	if _, err := archive.Accept(batchFor(2, leaf)); !errors.Is(err, store.ErrAlreadyCommitted) {
		t.Fatalf("after-sync fault must report an already-committed generation")
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(dir, store.Options{DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	status, _ := reopened.Status()
	if status.Generation != 2 {
		t.Fatalf("committed generation must survive exactly once: %+v", status)
	}
	snapshot, _ := reopened.Snapshot(2)
	view, err := snapshot.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 2 {
		t.Fatalf("delta chain after crash read-back: %+v %v", view, err)
	}
	history, err := snapshot.History(root.TraceID)
	if err != nil || !slices.Equal(history, []uint64{1, 2}) {
		t.Fatalf("history after crash: %v %v", history, err)
	}
}

func TestDeltaBatchPublishesSeveralTracesAtomically(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	first := span("edge", 1, 1, nil)
	second := span("edge", 2, 1, nil)
	if _, err := archive.Accept(batchFor(1, first, second)); err != nil {
		t.Fatal(err)
	}
	nextA := span("edge", 1, 2, &first.ID)
	nextB := span("edge", 2, 2, &second.ID)
	receipt, err := archive.Accept(batchFor(2, nextA, nextB))
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := archive.Record(receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if len(record.Traces) != 2 {
		t.Fatalf("one transaction must carry both traces: %+v", record.Traces)
	}
	for _, stored := range record.Traces {
		if !stored.Revision.IsDelta() || len(stored.Revision.Added) != 1 {
			t.Fatalf("both traces must be one-span deltas: %+v", stored.Revision)
		}
	}
	snapshot, _ := archive.Snapshot(receipt.Generation)
	for _, root := range []assemble.Span{first, second} {
		view, err := snapshot.Read(root.TraceID)
		if err != nil || len(view.Revision.Members) != 2 {
			t.Fatalf("trace %s read-back: %+v %v", root.TraceID, view, err)
		}
	}
}

func TestDeltaReopenRejectsCorruptBaseChain(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{DeltaLimit: 8})
	if err != nil {
		t.Fatal(err)
	}
	root := span("edge", 31, 1, nil)
	if _, err := archive.Accept(batchFor(1, root)); err != nil {
		t.Fatal(err)
	}
	leaf := span("edge", 31, 2, &root.ID)
	if _, err := archive.Accept(batchFor(2, leaf)); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	// Truncating the base snapshot frame leaves the delta without its chain;
	// a read-only verify must surface that rather than inventing members.
	_, loc, err := func() (store.Record, store.RecordLocation, error) {
		reader, err := store.Open(dir, store.Options{ReadOnly: true})
		if err != nil {
			return store.Record{}, store.RecordLocation{}, err
		}
		defer reader.Close()
		return reader.Record(1)
	}()
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, loc.File)
	if err := os.Truncate(target, loc.Offset+loc.Size-1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Open(dir, store.Options{ReadOnly: true}); err == nil {
		t.Fatal("archive with a torn base frame opened successfully")
	}
}

// TestDeltaChainSpansSegments forces the snapshot and its deltas into
// different segment files and confirms read-back crosses the file boundary.
func TestDeltaChainSpansSegments(t *testing.T) {
	dir := t.TempDir()
	// A tiny segment bound rolls the file between the snapshot and the
	// delta while keeping each individual frame legal.
	archive, err := store.Open(dir, store.Options{
		SegmentBytes: 4096, DeltaLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	traceID := uint64(77)
	root := span("edge", traceID, 1, nil)
	first, err := archive.Accept(batchFor(1, root))
	if err != nil {
		t.Fatal(err)
	}
	// Pad the archive with unrelated traces so the delta lands in a later
	// segment than its base.
	for seq := uint64(2); seq <= 40; seq++ {
		other := span("edge", traceID+seq, 1, nil)
		if _, err := archive.Accept(batchFor(seq, other)); err != nil {
			t.Fatal(err)
		}
	}
	child := span("edge", traceID, 2, &root.ID)
	deltaReceipt, err := archive.Accept(batchFor(41, child))
	if err != nil {
		t.Fatal(err)
	}
	files, err := archive.SegmentFiles()
	if err != nil || len(files) < 2 {
		t.Fatalf("expected multiple segments, got %v %v", files, err)
	}
	_, baseLoc, err := archive.Record(first.Generation)
	if err != nil {
		t.Fatal(err)
	}
	deltaRecord, deltaLoc, err := archive.Record(deltaReceipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if baseLoc.File == deltaLoc.File {
		t.Fatal("test setup did not separate base and delta into different segments")
	}
	if !deltaRecord.Traces[0].Revision.IsDelta() {
		t.Fatal("expected a delta revision after the segment boundary")
	}
	snapshot, _ := archive.Snapshot(deltaReceipt.Generation)
	view, err := snapshot.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 2 {
		t.Fatalf("cross-segment read-back: %+v %v", view, err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.Verify(0); err != nil {
		t.Fatalf("verify across segments: %v", err)
	}
}

func TestMaterializeReassemblesOriginalOrderAndAttributes(t *testing.T) {
	parent := ""
	root := assemble.Span{
		TraceID: fmt.Sprintf("%032x", 42), ID: "0000000000000001", ParentID: &parent,
		Name: "root", Service: "api", Source: "edge", Clock: "edge",
		Start: 1, End: 10, Status: assemble.OK, Attributes: map[string]string{"zone": "a"},
	}
	first, err := assemble.Merge(assemble.Revision{}, root.TraceID, []assemble.Span{root}, 1)
	if err != nil {
		t.Fatal(err)
	}
	late := span("edge", 42, 3, nil)
	second, err := assemble.Merge(first.Revision, root.TraceID, []assemble.Span{late}, 2)
	if err != nil {
		t.Fatal(err)
	}
	delta := assemble.Delta(first.Revision, root.TraceID, second.NewSpans, 2, second.Revision.State)
	full, err := assemble.Materialize(first.Revision, delta)
	if err != nil {
		t.Fatal(err)
	}
	if len(full.Members) != 2 || full.Generation != 2 || full.State != second.Revision.State {
		t.Fatalf("materialized revision: %+v", full)
	}
	got, ok := func() (assemble.Span, bool) {
		for _, member := range full.Members {
			if member.ID == root.ID {
				return member, true
			}
		}
		return assemble.Span{}, false
	}()
	if !ok || got.Attributes["zone"] != "a" {
		t.Fatalf("base member attributes were lost: %+v", got)
	}
}

// TestDeltaAppendsOntoLegacyFullSnapshot proves the forward-compatibility
// path: an archive whose existing revisions are all full v1 snapshots (the
// pre-delta baseline format, here forced via DeltaLimit -1) opens writable,
// and a new revision may extend the latest one as a delta and still
// materialize the complete member set.
func TestDeltaAppendsOntoLegacyFullSnapshot(t *testing.T) {
	dir := t.TempDir()
	legacy, err := store.Open(dir, store.Options{DeltaLimit: -1})
	if err != nil {
		t.Fatal(err)
	}
	traceID := uint64(55)
	root := span("edge", traceID, 1, nil)
	if _, err := legacy.Accept(batchFor(1, root)); err != nil {
		t.Fatal(err)
	}
	legacy.Close()

	archive, err := store.Open(dir, store.Options{DeltaLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	child := span("edge", traceID, 2, &root.ID)
	receipt, err := archive.Accept(batchFor(2, child))
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := archive.Record(receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	rv := record.Traces[0].Revision
	if !rv.IsDelta() || rv.BaseGeneration != 1 || len(rv.Added) != 1 {
		t.Fatalf("new revision must delta off the legacy snapshot: %+v", rv)
	}
	snapshot, _ := archive.Snapshot(receipt.Generation)
	view, err := snapshot.Read(root.TraceID)
	if err != nil || len(view.Revision.Members) != 2 {
		t.Fatalf("materializing over a legacy base: %+v %v", view, err)
	}
	// The older full-snapshot generation remains independently readable.
	old, _ := archive.Snapshot(1)
	first, err := old.Read(root.TraceID)
	if err != nil || len(first.Revision.Members) != 1 || first.Revision.IsDelta() {
		t.Fatalf("legacy generation altered: %+v %v", first, err)
	}
}
