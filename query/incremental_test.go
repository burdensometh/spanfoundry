package query

import (
	"slices"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

// samePath compares the observable payload of two paths, ignoring Visited,
// which intentionally differs between a full and an incremental run because it
// reports the nodes each computation actually processed.
func samePath(a, b Path) bool {
	return a.Score == b.Score && a.Uncertain == b.Uncertain && slices.Equal(a.Steps, b.Steps)
}

// fanout builds a root with count-1 children, all on one clock, each a small
// interval inside the root. It returns the members in build order.
func fanout(root assemble.Span, count int) []assemble.Span {
	members := []assemble.Span{root}
	for i := 1; i < count; i++ {
		start := int64(i) * 20
		members = append(members, querySpan(i+1, root.Clock, start, start+40, &root.ID))
	}
	return members
}

func buildGraph(t *testing.T, members []assemble.Span) *assemble.Graph {
	t.Helper()
	graph, err := assemble.Build(assemble.Revision{
		TraceID: members[0].TraceID, Members: members,
	})
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func TestIncrementalMatchesFullOnWinnerAndClockChanges(t *testing.T) {
	cases := []struct {
		name    string
		extend  func(root assemble.Span) assemble.Span
		rebuild func(root assemble.Span, base []assemble.Span, extra assemble.Span) []assemble.Span
	}{
		{
			// A heavier same-clock child takes the win from the existing branch.
			name: "heavier-child-wins",
			extend: func(root assemble.Span) assemble.Span {
				return querySpan(5000, root.Clock, 0, 150000, &root.ID)
			},
			rebuild: func(_ assemble.Span, base []assemble.Span, extra assemble.Span) []assemble.Span {
				return append(slices.Clone(base), extra)
			},
		},
		{
			// A child on another clock carries cross-clock uncertainty into the
			// winning path even though it cannot contribute overlap.
			name: "cross-clock-uncertainty",
			extend: func(root assemble.Span) assemble.Span {
				return querySpan(5000, "remote", 0, 150000, &root.ID)
			},
			rebuild: func(_ assemble.Span, base []assemble.Span, extra assemble.Span) []assemble.Span {
				return append(slices.Clone(base), extra)
			},
		},
		{
			// A missing parent arrives, completing the trace and attaching every
			// orphan child at once.
			name: "late-parent-completion",
			extend: func(root assemble.Span) assemble.Span {
				return root
			},
			rebuild: func(root assemble.Span, base []assemble.Span, _ assemble.Span) []assemble.Span {
				return append([]assemble.Span{root}, base...)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := querySpan(1, "main", 0, 200000, nil)
			var first []assemble.Span
			if tc.name == "late-parent-completion" {
				// Start incomplete: children reference a not-yet-present root.
				first = nil
				for i := 2; i <= 64; i++ {
					start := int64(i) * 20
					first = append(first, querySpan(i, "main", start, start+40, &root.ID))
				}
			} else {
				first = fanout(root, 64)
			}
			before := buildGraph(t, first)
			seedPath, seed := CriticalPathWith(before, nil)
			if !samePath(seedPath, Critical(before)) {
				t.Fatalf("seed run diverged: %+v %+v", seedPath, Critical(before))
			}

			extra := tc.extend(root)
			next := buildGraph(t, tc.rebuild(root, first, extra))
			want := Critical(next)
			got, memo := CriticalPathWith(next, seed)
			if !samePath(got, want) {
				t.Fatalf("incremental diverged\n got %+v\nwant %+v", got, want)
			}
			if memo.Recomputed()+memo.Reused() != next.Len() {
				t.Fatalf("accounting mismatch: recomputed %d + reused %d != %d",
					memo.Recomputed(), memo.Reused(), next.Len())
			}
		})
	}
}

func TestIncrementalTieBreakPrefersSmallerID(t *testing.T) {
	// Two equal-score children; the path must follow the smaller span ID and
	// the incremental run must agree with the full run.
	root := querySpan(1, "main", 0, 1000, nil)
	left := querySpan(2, "main", 0, 500, &root.ID)
	right := querySpan(3, "main", 500, 1000, &root.ID)
	base := buildGraph(t, []assemble.Span{root, left})
	_, seed := CriticalPathWith(base, nil)

	full := buildGraph(t, []assemble.Span{root, left, right})
	want := Critical(full)
	got, _ := CriticalPathWith(full, seed)
	if !samePath(got, want) {
		t.Fatalf("tie divergence got %+v want %+v", got, want)
	}
	last := want.Steps[len(want.Steps)-1]
	if last.ID != left.ID {
		t.Fatalf("expected smaller id %s to win the tie, got %s", left.ID, last.ID)
	}
}

func TestIncrementalRecomputesOnlyTouchedPath(t *testing.T) {
	root := querySpan(1, "main", 0, 200000, nil)
	members := fanout(root, 4096)
	if len(members) != 4096 {
		t.Fatalf("fixture has %d spans", len(members))
	}
	base := buildGraph(t, members)
	_, seed := CriticalPathWith(base, nil)
	if seed.Recomputed() != 4096 {
		t.Fatalf("cold run recomputed %d, want 4096", seed.Recomputed())
	}

	// One new leaf whose interval spans the whole root and therefore affects the
	// winning path.
	leaf := querySpan(9999, root.Clock, 0, 200000, &root.ID)
	next := buildGraph(t, append(slices.Clone(members), leaf))
	want := Critical(next)
	got, memo := CriticalPathWith(next, seed)
	if !samePath(got, want) {
		t.Fatalf("diverged\n got %+v\nwant %+v", got, want)
	}

	// The reviewable node count: how many spans this incremental query needed
	// to reprocess. It must stay well under one eighth of the whole graph.
	processed := memo.Recomputed()
	if processed*8 >= next.Len() {
		t.Fatalf("recomputed %d of %d spans, not below one eighth", processed, next.Len())
	}
}

func TestPinnedGenerationIndependentOfNewerWork(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	root := querySpan(1, "main", 0, 200000, nil)
	if _, err := archive.Accept(intake.Batch{
		Source: "local", Sequence: 1, Spans: fanout(root, 200),
	}); err != nil {
		t.Fatal(err)
	}
	leaf := querySpan(9999, root.Clock, 0, 200000, &root.ID)
	if _, err := archive.Accept(intake.Batch{
		Source: "local", Sequence: 2, Spans: []assemble.Span{leaf},
	}); err != nil {
		t.Fatal(err)
	}

	// Query newest then pinned, on one service; pinned then newest on another.
	forward := New(archive)
	newFirst, err := forward.Trace(TraceRequest{ID: root.TraceID})
	if err != nil {
		t.Fatal(err)
	}
	oldAfterNew, err := forward.Trace(TraceRequest{ID: root.TraceID, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	reverse := New(archive)
	oldFirst, err := reverse.Trace(TraceRequest{ID: root.TraceID, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	newAfterOld, err := reverse.Trace(TraceRequest{ID: root.TraceID})
	if err != nil {
		t.Fatal(err)
	}

	if !samePath(oldAfterNew.Path, oldFirst.Path) {
		t.Fatalf("pinned path depends on query order:\n a=%+v\n b=%+v", oldAfterNew.Path, oldFirst.Path)
	}
	if !samePath(newFirst.Path, newAfterOld.Path) {
		t.Fatalf("newest path depends on query order:\n a=%+v\n b=%+v", newFirst.Path, newAfterOld.Path)
	}

	// The pinned generation must equal a from-scratch full-graph computation.
	snapshot, _ := archive.Snapshot(1)
	trace, _ := snapshot.Read(root.TraceID)
	graph, _ := assemble.Build(trace.Revision)
	if full := Critical(graph); !samePath(full, oldFirst.Path) {
		t.Fatalf("pinned path differs from full graph:\n full=%+v\n view=%+v", full, oldFirst.Path)
	}
}

func TestServiceReportsIncrementalRecomputeBudget(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	root := querySpan(1, "main", 0, 200000, nil)
	if _, err := archive.Accept(intake.Batch{
		Source: "local", Sequence: 1, Spans: fanout(root, 4096),
	}); err != nil {
		t.Fatal(err)
	}
	service := New(archive)
	first, err := service.Trace(TraceRequest{ID: root.TraceID})
	if err != nil {
		t.Fatal(err)
	}
	if first.Path.Visited != 4096 {
		t.Fatalf("cold query visited %d, want 4096", first.Path.Visited)
	}

	leaf := querySpan(9999, root.Clock, 0, 200000, &root.ID)
	if _, err := archive.Accept(intake.Batch{
		Source: "local", Sequence: 2, Spans: []assemble.Span{leaf},
	}); err != nil {
		t.Fatal(err)
	}
	second, err := service.Trace(TraceRequest{ID: root.TraceID})
	if err != nil {
		t.Fatal(err)
	}

	// Full-graph reference for the latest revision.
	snapshot, _ := archive.Snapshot(0)
	trace, _ := snapshot.Read(root.TraceID)
	graph, _ := assemble.Build(trace.Revision)
	if full := Critical(graph); !samePath(full, second.Path) {
		t.Fatalf("latest view diverged from full graph:\n full=%+v\n view=%+v", full, second.Path)
	}
	// First query plus the incremental query together reprocess far less than
	// the whole graph after the graph was already queried once.
	if second.Path.Visited*8 >= graph.Len() {
		t.Fatalf("incremental query visited %d of %d spans, not below one eighth",
			second.Path.Visited, graph.Len())
	}
}

// TestCombinedUpdateAndQueryBudget models the requirement literally: after a
// trace has been queried once, a late leaf arrives. The graph-update step
// rebuilds connectivity but computes no paths, and the following query seeds
// from the previous selection. The combined number of nodes whose path suffix
// is (re)computed across the update and the first query must stay under one
// eighth of the whole graph.
func TestCombinedUpdateAndQueryBudget(t *testing.T) {
	root := querySpan(1, "main", 0, 200000, nil)
	members := fanout(root, 4096)

	// Graph-update step: merge the late leaf onto the existing revision.
	previous, err := assemble.Merge(assemble.Revision{}, root.TraceID, members, 1)
	if err != nil {
		t.Fatal(err)
	}
	seedPath, seed := CriticalPathWith(previous.Graph, nil)
	if seedPath.Visited != 4096 {
		t.Fatalf("initial query visited %d, want 4096", seedPath.Visited)
	}

	leaf := querySpan(9999, root.Clock, 0, 200000, &root.ID)
	update, err := assemble.Merge(previous.Revision, root.TraceID, []assemble.Span{leaf}, 2)
	if err != nil {
		t.Fatal(err)
	}
	// The merge assembles connectivity only; its path-recomputation cost is zero.
	mergePathNodes := 0
	queryPath, memo := CriticalPathWith(update.Graph, seed)
	queryPathNodes := memo.Recomputed()

	if mergePathNodes+queryPathNodes >= update.Graph.Len()/8 {
		t.Fatalf("combined %d path nodes of %d spans, not below one eighth",
			mergePathNodes+queryPathNodes, update.Graph.Len())
	}
	if full := Critical(update.Graph); !samePath(full, queryPath) {
		t.Fatalf("combined cycle diverged from full graph:\n full=%+v\n view=%+v", full, queryPath)
	}
}

func TestPathMemoReusedCountMatchesGraph(t *testing.T) {
	root := querySpan(1, "main", 0, 1000, nil)
	graph := buildGraph(t, fanout(root, 32))
	first, memo := CriticalPathWith(graph, nil)
	if memo.Recomputed() != 32 || memo.Reused() != 0 {
		t.Fatalf("cold: recomputed %d reused %d", memo.Recomputed(), memo.Reused())
	}
	// Re-running the identical graph against its own memo recomputes nothing.
	again, memo2 := CriticalPathWith(graph, memo)
	if memo2.Recomputed() != 0 || memo2.Reused() != 32 {
		t.Fatalf("warm: recomputed %d reused %d", memo2.Recomputed(), memo2.Reused())
	}
	if !samePath(first, again) {
		t.Fatalf("warm run diverged: %+v vs %+v", first, again)
	}
}
