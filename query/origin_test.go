package query

import (
	"encoding/json"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func TestOriginsAgreeOnlineAndAfterReopen(t *testing.T) {
	const trace = "0000000000000000000000000000000f"
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	root := querySpan(1, "main", 0, 100, nil)
	root.TraceID, root.Source = trace, "main"
	child := querySpan(2, "remote", 10, 20, &root.ID)
	child.TraceID, child.Source = trace, "main"
	// One batch carries both members, so both credentials commit together.
	first, err := archive.Accept(intake.Batch{Source: "main", Sequence: 4, Spans: []assemble.Span{child, root}})
	if err != nil {
		t.Fatal(err)
	}
	online, err := New(archive).Origins(OriginRequest{ID: trace})
	if err != nil {
		t.Fatal(err)
	}
	if len(online.Origins) != 2 || online.Generation != first.Generation {
		t.Fatalf("online: %+v", online)
	}
	for _, origin := range online.Origins {
		if origin.Source != "main" || origin.Sequence != 4 || origin.Generation != first.Generation {
			t.Fatalf("batch credentials: %+v", origin)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	offline, err := New(archive).Origins(OriginRequest{ID: trace, Generation: first.Generation})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(online)
	after, _ := json.Marshal(offline)
	if string(before) != string(after) {
		t.Fatalf("offline differs: %s vs %s", before, after)
	}
}

func TestOriginsFollowVisibleCutAndServiceFilter(t *testing.T) {
	const trace = "00000000000000000000000000000010"
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	root := querySpan(1, "main", 0, 100, nil)
	root.TraceID, root.Source = trace, "main"
	child := querySpan(2, "remote", 10, 20, &root.ID)
	child.TraceID, child.Source = trace, "remote"
	early, err := archive.Accept(intake.Batch{Source: "remote", Sequence: 1, Spans: []assemble.Span{child}})
	if err != nil {
		t.Fatal(err)
	}
	late, err := archive.Accept(intake.Batch{Source: "main", Sequence: 2, Spans: []assemble.Span{root}})
	if err != nil {
		t.Fatal(err)
	}
	service := New(archive)
	cut, err := service.Origins(OriginRequest{ID: trace, Generation: early.Generation})
	if err != nil || len(cut.Origins) != 1 || cut.Origins[0].SpanID != child.ID {
		t.Fatalf("fixed cut: %+v %v", cut, err)
	}
	if cut.Origins[0].Source != "remote" || cut.Origins[0].Sequence != 1 {
		t.Fatalf("fixed cut credentials: %+v", cut.Origins[0])
	}
	latest, err := service.Origins(OriginRequest{ID: trace, Generation: late.Generation})
	if err != nil || len(latest.Origins) != 2 {
		t.Fatalf("late parent: %+v %v", latest, err)
	}
	view, err := service.Trace(TraceRequest{ID: trace, Service: "remote"})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Origins) != 1 || view.Origins[0].SpanID != child.ID {
		t.Fatalf("service view should carry only visible credentials: %+v", view.Origins)
	}
}
