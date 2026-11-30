package store_test

import (
	"context"
	"fmt"
	"testing"

	"spanfoundry/sample"
	"spanfoundry/store"
)

func intp(v int64) *int64 { return &v }

// scanIDs returns the visited IDs and stats for a scan. The manual predicate
// applies the documented window and keep semantics directly to the decoded
// revision, independent of any index.
func scanIDs(t *testing.T, snapshot store.Snapshot, filter store.TraceFilter, manual func(store.Trace) bool) ([]string, store.ReadStats) {
	t.Helper()
	visited := make([]string, 0)
	stats, err := snapshot.ScanFilter(context.Background(), "", filter, func(trace store.Trace) bool {
		if !manual(trace) {
			t.Fatalf("prefilter admitted %s that manual filter rejects", trace.Revision.TraceID)
		}
		visited = append(visited, trace.Revision.TraceID)
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return visited, stats
}

func TestScanFilterMatchesWindowSemantics(t *testing.T) {
	dir := t.TempDir()
	a, err := store.Open(dir, store.Options{SegmentBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	// Three traces kept, two dropped by a rate-zero policy, so keep-only is
	// observable. Starts straddle the window boundaries.
	starts := map[uint64]int64{1: 50, 2: 100, 3: 150, 4: 200, 5: 250}
	for seq := uint64(1); seq <= 3; seq++ {
		s := span("edge", seq, 1, nil)
		s.Start, s.End = starts[seq], starts[seq]+10
		if _, err := a.Accept(incoming(seq, s)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Activate(sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(4); seq <= 5; seq++ {
		s := span("edge", seq, 1, nil)
		s.Start, s.End = starts[seq], starts[seq]+10
		if _, err := a.Accept(incoming(seq, s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen read-only: the earliest-start and keep metadata must be rebuilt
	// from the frames alone.
	a, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	snapshot, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}

	cases := []store.TraceFilter{
		{},
		{From: intp(100)},
		{Until: intp(200)},
		{From: intp(100), Until: intp(200)},
		{From: intp(150), Until: intp(150)}, // empty half-open window
		{From: intp(50), Until: intp(250)},
		{KeepOnly: true},
		{From: intp(150), Until: intp(300), KeepOnly: true},
	}
	for _, filter := range cases {
		manual := func(trace store.Trace) bool {
			start := trace.Revision.Members[0].Start
			if filter.KeepOnly && !trace.Keep {
				return false
			}
			if filter.From != nil && start < *filter.From {
				return false
			}
			if filter.Until != nil && start >= *filter.Until {
				return false
			}
			return true
		}
		got, stats := scanIDs(t, snapshot, filter, manual)
		want := make([]string, 0)
		all, err := snapshot.IDs("")
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range all {
			trace, err := snapshot.Read(id)
			if err != nil {
				t.Fatal(err)
			}
			if manual(trace) {
				want = append(want, id)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("filter %+v: got %v want %v", filter, got, want)
		}
		if stats.Frames != len(want) || stats.Frames+stats.Skipped != len(all) {
			t.Fatalf("filter %+v: frames %d skipped %d want %d of %d", filter, stats.Frames, stats.Skipped, len(want), len(all))
		}
	}

	// A read-only snapshot must not claim to have read the skipped frames.
	store.ResetObservedReads()
	_, stats := scanIDs(t, snapshot, store.TraceFilter{From: intp(150), Until: intp(200)},
		func(trace store.Trace) bool {
			return trace.Revision.Members[0].Start >= 150 && trace.Revision.Members[0].Start < 200
		})
	observed := store.ObserveReads()
	if observed.Frames != stats.Frames || observed.Bytes != stats.Bytes {
		t.Fatalf("reported %d/%d decoded %d/%d", stats.Frames, stats.Bytes, observed.Frames, observed.Bytes)
	}
}

// Guard the earliest-start index against a revision whose members are not in
// start order by accepting spans out of order into one trace.
func TestScanFilterUsesFirstMemberStart(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := span("edge", 7, 1, nil)
	root.Start, root.End = 500, 600
	if _, err := a.Accept(incoming(1, root)); err != nil {
		t.Fatal(err)
	}
	// A second span with an earlier start changes the earliest member start.
	earlier := span("edge", 7, 2, &root.ID)
	earlier.Start, earlier.End = 300, 350
	if _, err := a.Accept(incoming(2, earlier)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	filter := store.TraceFilter{From: intp(250), Until: intp(400)}
	var visited []string
	if _, err := snapshot.ScanFilter(context.Background(), "", filter, func(trace store.Trace) bool {
		if trace.Revision.Generation != 2 {
			t.Fatalf("selected revision %d", trace.Revision.Generation)
		}
		visited = append(visited, trace.Revision.TraceID)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(visited) != 1 {
		t.Fatalf("visited %v", visited)
	}
}
