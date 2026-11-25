package assemble

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func member(trace uint64, id uint64, parent *string) Span {
	return Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", id), ParentID: parent,
		Name: "request", Service: "api", Source: "node-A", Clock: "clock-A",
		Start: int64(id), End: int64(id + 100), Status: OK,
	}
}

func TestMergeLateParentAcrossSources(t *testing.T) {
	root := member(1, 1, nil)
	child := member(1, 2, &root.ID)
	child.Source = "node-B"
	first, err := Merge(Revision{}, child.TraceID, []Span{child}, 1)
	if err != nil || first.Revision.State != Incomplete {
		t.Fatalf("first: %+v %v", first, err)
	}
	if got := first.Graph.Edges(); len(got) != 1 || got[0].Present {
		t.Fatalf("missing parent status: %+v", got)
	}
	second, err := Merge(first.Revision, child.TraceID, []Span{root}, 2)
	if err != nil || second.Revision.State != Complete {
		t.Fatalf("second: %+v %v", second, err)
	}
	if got := second.Graph.Walk(); !slices.Equal(got, []string{root.ID, child.ID}) {
		t.Fatal(got)
	}
	if first.Revision.State != Incomplete || first.Graph.Edges()[0].Present {
		t.Fatal("changed previously published graph")
	}
}

func TestMergeConflictsCyclesAndSeals(t *testing.T) {
	root := member(1, 1, nil)
	leaf := member(1, 2, &root.ID)
	first, err := Merge(Revision{}, root.TraceID, []Span{root}, 1)
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := Merge(first.Revision, root.TraceID, []Span{root}, 2)
	if err != nil || repeat.Repeated != 1 || repeat.Revision.Generation != 1 {
		t.Fatalf("repeat: %+v %v", repeat, err)
	}
	altered := root
	altered.Name = "changed"
	if _, err := Merge(first.Revision, root.TraceID, []Span{altered}, 2); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	cycle := root
	cycle.ParentID = &leaf.ID
	if _, err := Merge(Revision{}, root.TraceID, []Span{cycle, leaf}, 1); !errors.Is(err, ErrInvalidGraph) {
		t.Fatal(err)
	}
	frozen, err := Seal(first.Revision, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Merge(frozen, root.TraceID, []Span{leaf}, 3); !errors.Is(err, ErrSealed) {
		t.Fatal(err)
	}
}

func TestSpanCopiesMutableParts(t *testing.T) {
	parent := ""
	root := member(1, 1, &parent)
	root.Attributes = map[string]string{"region": "east"}
	result, err := Merge(Revision{}, root.TraceID, []Span{root}, 1)
	if err != nil {
		t.Fatal(err)
	}
	root.Attributes["region"] = "west"
	member, _ := result.Graph.Span(root.ID)
	*member.ParentID = "invalid"
	member.Attributes["region"] = "south"
	again, _ := result.Graph.Span(root.ID)
	if again.Parent() != "" || again.Attributes["region"] != "east" {
		t.Fatal(again)
	}
}
