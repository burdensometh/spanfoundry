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
	empty := ""
	root := member(1, 1, &empty)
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

func TestRootEvidenceClassifiesMembers(t *testing.T) {
	empty := ""
	explicit := member(1, 1, &empty)
	unknown := member(1, 2, nil)
	child := member(1, 3, &explicit.ID)
	missing := "00000000000000ff"
	orphan := member(1, 4, &missing)
	revision := Revision{TraceID: explicit.TraceID, Members: []Span{explicit, unknown, child, orphan}}
	graph, err := Build(revision)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(graph.Roots(), []string{explicit.ID}) ||
		!slices.Equal(graph.UnknownRoots(), []string{unknown.ID}) ||
		!slices.Equal(graph.Detached(), []string{orphan.ID}) {
		t.Fatalf("classification: %v %v %v", graph.Roots(), graph.UnknownRoots(), graph.Detached())
	}
	summary := graph.Summary()
	if summary.Roots != 1 || summary.UnknownRoots != 1 || summary.MissingParents != 1 {
		t.Fatalf("summary: %+v", summary)
	}
	if graph.State() != Incomplete || graph.LegacyState() != Incomplete {
		t.Fatalf("states: %v %v", graph.State(), graph.LegacyState())
	}
	if got := graph.Walk(); len(got) != 4 {
		t.Fatalf("walk skipped members: %v", got)
	}

	// A single span without a parent field was a v1 root but is not a
	// confirmed root under the evidence rule.
	lone := Revision{TraceID: explicit.TraceID, Members: []Span{unknown}}
	alone, err := Build(lone)
	if err != nil {
		t.Fatal(err)
	}
	if alone.State() != Incomplete || alone.LegacyState() != Complete {
		t.Fatalf("legacy differs: %v %v", alone.State(), alone.LegacyState())
	}
}

func TestStoredEvidenceIsCheckedAgainstMembers(t *testing.T) {
	empty := ""
	explicit := member(1, 1, &empty)
	unknown := member(1, 2, nil)
	revision := Revision{TraceID: explicit.TraceID, Members: []Span{explicit, unknown}}
	revision.Evidence = EvidenceOf(revision.Members)
	if _, err := Build(revision); err != nil {
		t.Fatal(err)
	}

	corrupt := revision.Clone()
	corrupt.Evidence[unknown.ID] = ExplicitRoot
	if _, err := Build(corrupt); !errors.Is(err, ErrInvalidGraph) {
		t.Fatalf("corrupt evidence accepted: %v", err)
	}
	dropped := revision.Clone()
	delete(dropped.Evidence, unknown.ID)
	if _, err := Build(dropped); !errors.Is(err, ErrInvalidGraph) {
		t.Fatalf("incomplete evidence accepted: %v", err)
	}
	extra := revision.Clone()
	extra.Evidence["00000000000000ff"] = UnknownRoot
	if _, err := Build(extra); !errors.Is(err, ErrInvalidGraph) {
		t.Fatalf("stray evidence accepted: %v", err)
	}
}

func TestMergePublishesEvidence(t *testing.T) {
	empty := ""
	root := member(1, 1, &empty)
	child := member(1, 2, &root.ID)
	first, err := Merge(Revision{}, root.TraceID, []Span{child}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := first.Revision.Evidence[child.ID]; got != DeclaredParent {
		t.Fatalf("first evidence: %v", got)
	}
	second, err := Merge(first.Revision, root.TraceID, []Span{root}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Revision.Evidence) != 2 ||
		second.Revision.Evidence[root.ID] != ExplicitRoot ||
		second.Revision.Evidence[child.ID] != DeclaredParent {
		t.Fatalf("merged evidence: %+v", second.Revision.Evidence)
	}
	sealed, err := Seal(second.Revision, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(sealed.Evidence) != 2 || sealed.Evidence[root.ID] != ExplicitRoot {
		t.Fatalf("seal dropped evidence: %+v", sealed.Evidence)
	}
}
