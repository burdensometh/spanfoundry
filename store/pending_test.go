package store_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func heldSpan(source string, seq, trace uint64) assemble.Span {
	return assemble.Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", seq),
		Name: "request", Source: source, Clock: source, Service: source,
		Start: int64(seq), End: int64(seq + 20), Status: assemble.OK,
	}
}

func TestOutOfOrderBatchesHoldUntilHoleClosesThenDrainInOrder(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{Now: func() time.Time { return time.Unix(0, 5) }})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()

	// Sequence 2 and 3 arrive before 1: both must be held, invisible to
	// graph and sampling, and must not publish.
	hold2, err := archive.Accept(incoming(2, heldSpan("edge", 2, 9)))
	if err != nil || !hold2.Held || hold2.Generation == 0 || hold2.NextSequence != 1 {
		t.Fatalf("hold seq2: %+v %v", hold2, err)
	}
	hold3, err := archive.Accept(incoming(3, heldSpan("edge", 3, 9)))
	if err != nil || !hold3.Held {
		t.Fatalf("hold seq3: %+v %v", hold3, err)
	}

	view, err := archive.Pending("edge")
	if err != nil {
		t.Fatal(err)
	}
	wantPositions := []intake.PendingPosition{
		{Sequence: 1, Accepted: false},
		{Sequence: 2, Accepted: true},
		{Sequence: 3, Accepted: true},
	}
	if view.NextSequence != 1 || view.Held != 2 || view.Limit != store.DefaultPendingLimit ||
		!slices.Equal(view.Positions, wantPositions) {
		t.Fatalf("pending view: %+v", view)
	}

	// Held spans must not appear in any graph or sampling result.
	snapshot, _ := archive.Snapshot(0)
	if ids, err := snapshot.IDs(""); err != nil || len(ids) != 0 {
		t.Fatalf("held batch leaked into graph: %v %v", ids, err)
	}
	status, _ := archive.Status()
	if status.Traces != 0 || status.Sources[0].NextSequence != 0 ||
		status.Sources[0].HighestSequence != 3 || status.Sources[0].Batches != 0 {
		t.Fatalf("status while held: %+v", status)
	}

	// Closing the hole with seq 1 publishes 1, then drains 2 and 3 in
	// sequence order, each as its own generation: holds took gen 1-2,
	// so the three batch frames land on gen 3, 4 and 5.
	release, err := archive.Accept(incoming(1, heldSpan("edge", 1, 9)))
	if err != nil || release.Held || release.Generation != 5 || release.NextSequence != 4 {
		t.Fatalf("drain: %+v %v", release, err)
	}
	snapshot, _ = archive.Snapshot(0)
	trace, err := snapshot.Read(fmt.Sprintf("%032x", 9))
	if err != nil || len(trace.Revision.Members) != 3 {
		t.Fatalf("published graph: %+v %v", trace, err)
	}
	history, err := snapshot.SourceHistory(store.SourceRequest{Source: "edge", Limit: 100})
	if err != nil || len(history.Batches) != 3 ||
		history.Progress.NextSequence != 4 || history.Progress.Batches != 3 ||
		history.Progress.HighestSequence != 3 {
		t.Fatalf("history after drain: %+v %v", history, err)
	}
	for i, entry := range history.Batches {
		if entry.Sequence != uint64(i+1) || entry.Generation != uint64(i+3) {
			t.Fatalf("batch %d published out of order: %+v", i, entry)
		}
	}
	cleared, err := archive.Pending("edge")
	if err != nil || cleared.Held != 0 || len(cleared.Positions) != 0 || cleared.NextSequence != 4 {
		t.Fatalf("pending not cleared: %+v %v", cleared, err)
	}
}

func TestPendingOverflowRejectsOnlyTheOffendingSource(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{PendingLimit: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()

	// Source "edge": hold seq 2 and 3, filling its two slots.
	for _, seq := range []uint64{2, 3} {
		if receipt, err := archive.Accept(incoming(seq, heldSpan("edge", seq, seq))); err != nil || !receipt.Held {
			t.Fatalf("edge seq %d: %+v %v", seq, receipt, err)
		}
	}
	// The next beyond-cursor batch overflows only this source.
	_, err = archive.Accept(incoming(5, heldSpan("edge", 5, 5)))
	if !errors.Is(err, store.ErrPendingOverflow) {
		t.Fatalf("want pending overflow, got %v", err)
	}
	// An equal-content resend of an already held sequence stays
	// idempotent and never takes another slot.
	resend, err := archive.Accept(incoming(3, heldSpan("edge", 3, 3)))
	if err != nil || !resend.Held || resend.Generation == 0 {
		t.Fatalf("held resend: %+v %v", resend, err)
	}
	view, _ := archive.Pending("edge")
	if view.Held != 2 {
		t.Fatalf("resend consumed a slot: %+v", view)
	}

	// Other sources are unaffected and publish normally.
	other, err := archive.Accept(incoming(1, heldSpan("peer", 1, 77)))
	if err != nil || other.Held || other.Generation == 0 {
		t.Fatalf("peer source blocked by edge overflow: %+v %v", other, err)
	}

	// Refilling the hole drains the full queue and frees capacity again.
	if _, err := archive.Accept(incoming(1, heldSpan("edge", 1, 1))); err != nil {
		t.Fatal(err)
	}
	after, err := archive.Accept(incoming(5, heldSpan("edge", 5, 5)))
	if err != nil || !after.Held {
		t.Fatalf("freed capacity did not accept a new hold: %+v %v", after, err)
	}
}

func TestIdenticalResendIsIdempotentAtEveryStage(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	first := incoming(1, heldSpan("edge", 1, 5))
	receipt, err := archive.Accept(first)
	if err != nil {
		t.Fatal(err)
	}
	again, err := archive.Accept(incoming(1, heldSpan("edge", 1, 5)))
	if err != nil || again.Held || again.Generation != receipt.Generation ||
		again.Repeated != 1 || again.NextSequence != 2 {
		t.Fatalf("published resend: %+v %v", again, err)
	}
	// A different payload at the same sequence is still a hard conflict.
	conflicting := heldSpan("edge", 1, 5)
	conflicting.Name = "changed"
	if _, err := archive.Accept(incoming(1, conflicting)); !errors.Is(err, store.ErrSourceConflict) {
		t.Fatalf("conflict: %v", err)
	}
	// A held sequence resend returns the hold generation, no second frame.
	held := incoming(3, heldSpan("edge", 3, 6))
	holdReceipt, err := archive.Accept(held)
	if err != nil || !holdReceipt.Held {
		t.Fatalf("hold: %+v %v", holdReceipt, err)
	}
	heldResend, err := archive.Accept(incoming(3, heldSpan("edge", 3, 6)))
	if err != nil || !heldResend.Held || heldResend.Generation != holdReceipt.Generation {
		t.Fatalf("held resend: %+v %v", heldResend, err)
	}
	before, _ := archive.Status()
	if _, err := archive.Accept(incoming(3, heldSpan("edge", 3, 6))); err != nil {
		t.Fatal(err)
	}
	after, _ := archive.Status()
	if before.Generation != after.Generation {
		t.Fatal("idempotent held resend appended a frame")
	}
}

func TestPendingStateSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{PendingLimit: 3})
	if err != nil {
		t.Fatal(err)
	}
	for _, seq := range []uint64{2, 4} {
		if _, err := archive.Accept(incoming(seq, heldSpan("edge", seq, seq))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := archive.Accept(incoming(1, heldSpan("peer", 1, 40))); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := store.Open(dir, store.Options{ReadOnly: true, PendingLimit: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	view, err := reopened.Pending("edge")
	if err != nil {
		t.Fatal(err)
	}
	want := []intake.PendingPosition{
		{Sequence: 1, Accepted: false},
		{Sequence: 2, Accepted: true},
		{Sequence: 3, Accepted: false},
		{Sequence: 4, Accepted: true},
	}
	if view.NextSequence != 1 || view.Held != 2 || !slices.Equal(view.Positions, want) {
		t.Fatalf("reopened pending: %+v", view)
	}
	// Held spans remain invisible after reopen.
	snapshot, _ := reopened.Snapshot(0)
	if ids, _ := snapshot.IDs(""); len(ids) != 1 || ids[0] != fmt.Sprintf("%032x", 40) {
		t.Fatalf("held spans leaked across reopen: %v", ids)
	}
	report, err := reopened.Verify(0)
	if err != nil || report.Records[store.HoldRecord] != 2 || report.Records[store.BatchRecord] != 1 {
		t.Fatalf("verify: %+v %v", report, err)
	}
	if report.Sources[0].NextSequence != 0 || report.Sources[0].HighestSequence != 4 {
		t.Fatalf("audit progress: %+v", report.Sources)
	}
}

func TestReopenCompletesADrainInterruptedByRestart(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Hold 2 and 3 behind missing 1, then restart before filling the hole.
	for _, seq := range []uint64{2, 3} {
		if _, err := archive.Accept(incoming(seq, heldSpan("edge", seq, 9))); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	receipt, err := archive.Accept(incoming(1, heldSpan("edge", 1, 9)))
	if err != nil || receipt.NextSequence != 4 {
		t.Fatalf("drain after reopen: %+v %v", receipt, err)
	}
	snapshot, _ := archive.Snapshot(0)
	trace, err := snapshot.Read(fmt.Sprintf("%032x", 9))
	if err != nil || len(trace.Revision.Members) != 3 {
		t.Fatalf("graph: %+v %v", trace, err)
	}
}

func TestFirstBatchMustStartAtSequenceOne(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{PendingLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	// A source cannot publish before its one-based cursor; seq 2 is held.
	held, err := archive.Accept(incoming(2, heldSpan("edge", 2, 1)))
	if err != nil || !held.Held {
		t.Fatalf("seq2: %+v %v", held, err)
	}
	// With one slot occupied, seq 3 overflows instead of publishing.
	if _, err := archive.Accept(incoming(3, heldSpan("edge", 3, 1))); !errors.Is(err, store.ErrPendingOverflow) {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := archive.Pending("unknown"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("unknown source: %v", err)
	}
}

func TestHoldFrameRollsBackOnSyncFaultAndRetriesCleanly(t *testing.T) {
	dir := t.TempDir()
	injected := errors.New("controlled hold disk fault")
	fault := func(event store.Event) error {
		if event.Kind == store.HoldRecord && event.Stage == store.BeforeSync {
			return injected
		}
		return nil
	}
	archive, err := store.Open(dir, store.Options{Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if _, err := archive.Accept(incoming(2, heldSpan("edge", 2, 9))); !errors.Is(err, injected) {
		t.Fatalf("hold fault: %v", err)
	}
	if _, err := archive.Pending("edge"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("rolled-back hold left state: %v", err)
	}
	status, _ := archive.Status()
	if status.Generation != 0 {
		t.Fatalf("rolled-back hold advanced generation: %+v", status)
	}
	// After the error the archive still accepts a normal contiguous batch.
	if _, err := archive.Accept(incoming(1, heldSpan("edge", 1, 9))); err != nil {
		t.Fatalf("publish after rollback: %v", err)
	}
}

func TestPendingWindowMarksEveryHoleAndHeldPosition(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{PendingLimit: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	// Hold only 2 and 5; sequences 1, 3 and 4 stay explicit holes.
	for _, seq := range []uint64{2, 5} {
		if _, err := archive.Accept(incoming(seq, heldSpan("edge", seq, 8))); err != nil {
			t.Fatal(err)
		}
	}
	view, err := archive.Pending("edge")
	if err != nil {
		t.Fatal(err)
	}
	want := []intake.PendingPosition{
		{Sequence: 1, Accepted: false},
		{Sequence: 2, Accepted: true},
		{Sequence: 3, Accepted: false},
		{Sequence: 4, Accepted: false},
		{Sequence: 5, Accepted: true},
	}
	if !slices.Equal(view.Positions, want) || view.Held != 2 {
		t.Fatalf("sparse window: %+v", view)
	}
}

func TestStaleUnseenSequenceIsRejectedButResendStaysIdempotent(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if _, err := archive.Accept(incoming(1, heldSpan("edge", 1, 1))); err != nil {
		t.Fatal(err)
	}
	// Cursor is now 2; a never-seen sequence behind it cannot be ordered in.
	if _, err := archive.Accept(incoming(1, heldSpan("edge", 1, 2))); !errors.Is(err, store.ErrSourceConflict) {
		t.Fatalf("different payload at seq1: %v", err)
	}
	// Publishing the next contiguous batch moves the cursor to 3.
	if _, err := archive.Accept(incoming(2, heldSpan("edge", 2, 2))); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Accept(incoming(1, heldSpan("edge", 1, 1))); err != nil {
		t.Fatalf("equal-content historical resend must stay idempotent: %v", err)
	}
}
