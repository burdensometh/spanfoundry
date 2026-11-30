package query

import (
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

// A projection shows only explicit empty parents as roots, lists spans whose
// parent field was omitted as unknown root evidence, and keeps the concrete
// identifier of a declared parent that has not arrived.
func TestProjectSeparatesTrueRootsFromUnknownEvidence(t *testing.T) {
	empty := ""
	explicit := querySpan(1, "main", 0, 100, &empty)
	unknown := querySpan(2, "main", 10, 20, nil)
	child := querySpan(3, "main", 30, 40, &explicit.ID)
	missing := "00000000000000ff"
	orphan := querySpan(4, "main", 50, 60, &missing)
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	batch := intake.Batch{Source: "local", Sequence: 1, Spans: []assemble.Span{explicit, unknown, child, orphan}}
	if _, err := archive.Accept(batch); err != nil {
		t.Fatal(err)
	}
	view, err := New(archive).Trace(TraceRequest{ID: explicit.TraceID})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Projection.Roots) != 1 || view.Projection.Roots[0] != explicit.ID {
		t.Fatalf("roots: %+v", view.Projection.Roots)
	}
	if len(view.Projection.UnknownRoots) != 1 || view.Projection.UnknownRoots[0] != unknown.ID {
		t.Fatalf("unknown roots: %+v", view.Projection.UnknownRoots)
	}
	if view.Summary.Roots != 1 || view.Summary.UnknownRoots != 1 || view.Summary.MissingParents != 1 {
		t.Fatalf("summary: %+v", view.Summary)
	}
	if view.State != assemble.Incomplete {
		t.Fatalf("state: %v", view.State)
	}
	if len(view.Projection.References) != 1 ||
		view.Projection.References[0].Parent != missing ||
		view.Projection.References[0].Boundary != MissingParent {
		t.Fatalf("references: %+v", view.Projection.References)
	}

	filtered, err := New(archive).Trace(TraceRequest{ID: explicit.TraceID, Service: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered.Projection.Roots) != 0 || len(filtered.Projection.UnknownRoots) != 0 {
		t.Fatalf("filtered: %+v", filtered.Projection)
	}
}
