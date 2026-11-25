package query

import (
	"fmt"
	"slices"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func querySpan(id int, clock string, start, end int64, parent *string) assemble.Span {
	return assemble.Span{
		TraceID: "00000000000000000000000000000001", ID: fmt.Sprintf("%016x", id),
		Source: "local", Clock: clock, Service: clock, Name: "hop",
		Start: start, End: end, Status: assemble.OK, ParentID: parent,
	}
}

func TestCriticalUsesUnionAndSeparatesClockDomains(t *testing.T) {
	root := querySpan(1, "main", 0, 100, nil)
	first := querySpan(2, "main", 20, 70, &root.ID)
	second := querySpan(3, "main", 40, 90, &root.ID)
	remote := querySpan(4, "remote", 0, 60, &root.ID)
	g, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: []assemble.Span{remote, second, first, root}})
	if err != nil {
		t.Fatal(err)
	}
	result := Critical(g)
	if result.Score != 90 || len(result.Steps) != 2 || result.Steps[0].Local != 30 ||
		result.Steps[1].ID != remote.ID || !result.Steps[1].UnknownFromParent || !result.Uncertain {
		t.Fatal(result)
	}
}

func TestReadRevisionDifferenceAndTopology(t *testing.T) {
	root := querySpan(1, "main", 0, 100, nil)
	child := querySpan(2, "remote", 10, 20, &root.ID)
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	for i, s := range []assemble.Span{child, root} {
		if _, err := archive.Accept(intake.Batch{Source: s.Source, Sequence: uint64(i + 1), Spans: []assemble.Span{s}}); err != nil {
			t.Fatal(err)
		}
	}
	reader := New(archive)
	diff, err := reader.Diff(DiffRequest{ID: root.TraceID, From: 1, Through: 2})
	if err != nil || !slices.Equal(diff.Added, []string{root.ID}) || len(diff.Resolved) != 1 ||
		!diff.Resolved[0].Present || diff.Resolved[0].Child != child.ID {
		t.Fatalf("diff: %+v %v", diff, err)
	}
	prior, err := reader.Topology(root.TraceID, 1)
	if err != nil || len(prior.Routes) != 0 || prior.Services[0].Detached != 1 {
		t.Fatalf("prior topology: %+v %v", prior, err)
	}
	next, err := reader.Topology(root.TraceID, 2)
	if err != nil || len(next.Routes) != 1 || next.Routes[0].CrossClock != 1 ||
		next.Routes[0].Caller != "main" || next.Routes[0].Callee != "remote" {
		t.Fatalf("latest topology: %+v %v", next, err)
	}
}

func TestReadFilterAndCursor(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	for i := int64(1); i <= 4; i++ {
		root := querySpan(1, "main", i*10, i*10+10, nil)
		root.TraceID = fmt.Sprintf("%032x", i)
		if _, err := archive.Accept(intake.Batch{Source: root.Source, Sequence: uint64(i), Spans: []assemble.Span{root}}); err != nil {
			t.Fatal(err)
		}
	}
	reader := New(archive)
	from, until := int64(20), int64(40)
	first, err := reader.List(ListRequest{Limit: 1, Window: Window{From: &from, Until: &until}, Service: "main"})
	if err != nil || len(first.Items) != 1 || first.Items[0].Summary.Start != 20 || first.Next == "" {
		t.Fatalf("page one: %+v %v", first, err)
	}
	second, err := reader.List(ListRequest{
		Limit: 1, Window: Window{From: &from, Until: &until}, Service: "main", After: first.Next, Generation: first.Generation,
	})
	if err != nil || len(second.Items) != 1 || second.Items[0].Summary.Start != 30 || second.Next != "" {
		t.Fatalf("page two: %+v %v", second, err)
	}
}
