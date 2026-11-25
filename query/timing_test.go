package query

import (
	"slices"
	"testing"

	"spanfoundry/assemble"
)

func TestLocalTimingExplainsOverlapTiesAndGaps(t *testing.T) {
	root := querySpan(1, "main", 10, 100, nil)
	a := querySpan(2, "main", 0, 30, &root.ID)
	b := querySpan(3, "main", 20, 40, &root.ID)
	c := querySpan(4, "main", 30, 50, &root.ID)
	foreign := querySpan(5, "remote", 5, 80, &root.ID)
	disjoint := querySpan(6, "main", 100, 110, &root.ID)
	graph, err := assemble.Build(assemble.Revision{TraceID: root.TraceID,
		Members: []assemble.Span{a, b, c, foreign, disjoint, root}})
	if err != nil {
		t.Fatal(err)
	}
	result := timeSpan(graph, root)
	want := []TimingBand{
		{Interval{10, 20}, 1}, {Interval{20, 40}, 2}, {Interval{40, 50}, 1}, {Interval{50, 100}, 0},
	}
	if !slices.Equal(result.Timeline, want) || result.Covered != 40 ||
		result.Exclusive != 50 || result.PeakChildren != 2 {
		t.Fatalf("local contribution: %+v", result)
	}
	for _, child := range result.Children {
		if (child.ID == foreign.ID && (child.Relation != Unaligned || child.Overlap != nil)) ||
			(child.ID == disjoint.ID && child.Relation != Disjoint) {
			t.Fatal(child)
		}
	}
	path := Critical(graph)
	if path.Steps[0].Local != result.Exclusive {
		t.Fatal(path)
	}
}
