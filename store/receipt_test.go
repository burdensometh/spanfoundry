package store_test

import (
	"errors"
	"sync"
	"testing"

	"spanfoundry/intake"
	"spanfoundry/store"
)

func mustAccept(t *testing.T, a *store.Archive, batch intake.Batch) intake.Receipt {
	t.Helper()
	receipt, err := a.Accept(batch)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Generation == 0 || receipt.Accepted < 0 || receipt.Repeated < 0 {
		t.Fatalf("invalid receipt: %+v", receipt)
	}
	return receipt
}

func sourceBatches(t *testing.T, a *store.Archive, source string) uint64 {
	t.Helper()
	view, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	history, err := view.SourceHistory(store.SourceRequest{Source: source, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	return history.Progress.Batches
}

func TestDuplicateBatchReturnsFirstReceipt(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := span("edge", 10, 1, nil)
	child := span("edge", 10, 2, &root.ID)
	batch := incoming(7, root, child)
	first := mustAccept(t, a, batch)
	if first.Accepted != 2 || first.Repeated != 0 {
		t.Fatalf("first receipt: %+v", first)
	}
	again := mustAccept(t, a, batch)
	if again != first {
		t.Fatalf("resubmission: %+v differs from first %+v", again, first)
	}
	status, err := a.Status()
	if err != nil || status.Generation != first.Generation || status.Traces != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
	if batches := sourceBatches(t, a, "edge"); batches != 1 {
		t.Fatalf("source history grew to %d batches", batches)
	}
	view, _ := a.Snapshot(0)
	versions, err := view.History(root.TraceID)
	if err != nil || len(versions) != 1 {
		t.Fatalf("revisions grew: %v %v", versions, err)
	}
}

func TestConcurrentDuplicateBatchesCommitOnce(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	batch := incoming(3, span("edge", 5, 1, nil))
	const senders = 16
	receipts := make([]intake.Receipt, senders)
	errs := make([]error, senders)
	var group sync.WaitGroup
	for i := range senders {
		group.Add(1)
		go func() {
			defer group.Done()
			receipts[i], errs[i] = a.Accept(batch)
		}()
	}
	group.Wait()
	for i := range senders {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if receipts[i] != receipts[0] {
			t.Fatalf("sender %d: %+v differs from %+v", i, receipts[i], receipts[0])
		}
	}
	status, err := a.Status()
	if err != nil || status.Generation != 1 || status.Traces != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
	if batches := sourceBatches(t, a, "edge"); batches != 1 {
		t.Fatalf("source history grew to %d batches", batches)
	}
}

func TestSameSequenceAcrossSourcesAndConflict(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	one := span("edge", 1, 1, nil)
	first := mustAccept(t, a, incoming(4, one))
	other := span("worker", 2, 2, nil)
	second := mustAccept(t, a, incoming(4, other))
	if second.Generation == first.Generation {
		t.Fatalf("independent source reused generation: %+v", second)
	}
	altered := one
	altered.Name = "changed"
	if _, err := a.Accept(incoming(4, altered)); !errors.Is(err, store.ErrSourceConflict) {
		t.Fatalf("changed payload: %v", err)
	}
	again := mustAccept(t, a, incoming(4, one))
	if again != first {
		t.Fatalf("resubmission: %+v differs from first %+v", again, first)
	}
	status, err := a.Status()
	if err != nil || status.Generation != second.Generation || status.Traces != 2 {
		t.Fatalf("status: %+v %v", status, err)
	}
}

func TestDuplicateBatchSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	root := span("edge", 10, 1, nil)
	batch := incoming(1, root)
	first := mustAccept(t, a, batch)
	child := span("edge", 10, 2, &root.ID)
	latest := mustAccept(t, a, incoming(2, child))
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// A fresh merge would report the span as repeated; the recovered receipt
	// must be the one returned by the first commit.
	again := mustAccept(t, a, batch)
	if again != first {
		t.Fatalf("resubmission after reopen: %+v differs from first %+v", again, first)
	}
	status, err := a.Status()
	if err != nil || status.Generation != latest.Generation || status.Traces != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
	if batches := sourceBatches(t, a, "edge"); batches != 2 {
		t.Fatalf("source history grew to %d batches", batches)
	}
	view, _ := a.Snapshot(0)
	versions, err := view.History(root.TraceID)
	if err != nil || len(versions) != 2 {
		t.Fatalf("revisions grew: %v %v", versions, err)
	}
	report, err := a.Verify(0)
	if err != nil || report.Records[store.BatchRecord] != 2 {
		t.Fatalf("audit: %+v %v", report, err)
	}
}

func TestResubmissionRecoversReceiptAfterCommittedFault(t *testing.T) {
	dir := t.TempDir()
	injected := errors.New("controlled disk fault")
	triggered := false
	fault := func(e store.Event) error {
		if !triggered && e.Stage == store.AfterSync && e.Kind == store.BatchRecord {
			triggered = true
			return injected
		}
		return nil
	}
	a, err := store.Open(dir, store.Options{Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	batch := incoming(9, span("edge", 30, 1, nil))
	committed, err := a.Accept(batch)
	if !errors.Is(err, store.ErrAlreadyCommitted) || committed.Generation != 1 {
		t.Fatalf("interrupted commit: %+v %v", committed, err)
	}
	again := mustAccept(t, a, batch)
	if again != committed {
		t.Fatalf("resubmission: %+v differs from committed %+v", again, committed)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	onceMore := mustAccept(t, a, batch)
	if onceMore != committed {
		t.Fatalf("resubmission after reopen: %+v differs from committed %+v", onceMore, committed)
	}
	status, err := a.Status()
	if err != nil || status.Generation != 1 || status.Traces != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
	if batches := sourceBatches(t, a, "edge"); batches != 1 {
		t.Fatalf("source history grew to %d batches", batches)
	}
}

func TestPartialRepeatBatchReceiptSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	one := span("edge", 1, 1, nil)
	two := span("edge", 2, 2, nil)
	batch := incoming(1, one, two)
	first := mustAccept(t, a, batch)
	if first.Accepted != 2 || first.Repeated != 0 {
		t.Fatalf("first receipt: %+v", first)
	}
	// A later batch repeats one span and adds another to the same trace.
	more := span("edge", 1, 3, &one.ID)
	mustAccept(t, a, incoming(2, one, more))
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	again := mustAccept(t, a, batch)
	if again != first {
		t.Fatalf("resubmission after reopen: %+v differs from first %+v", again, first)
	}
	status, err := a.Status()
	if err != nil || status.Generation != 2 || status.Traces != 2 {
		t.Fatalf("status: %+v %v", status, err)
	}
}

func TestSealedTraceDuplicateStillReturnsFirstReceipt(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := span("edge", 10, 1, nil)
	batch := incoming(1, root)
	first := mustAccept(t, a, batch)
	if _, err := a.Seal(root.TraceID); err != nil {
		t.Fatal(err)
	}
	again := mustAccept(t, a, batch)
	if again != first {
		t.Fatalf("resubmission after seal: %+v differs from first %+v", again, first)
	}
	status, err := a.Status()
	if err != nil || status.Generation != 2 {
		t.Fatalf("status: %+v %v", status, err)
	}
}
