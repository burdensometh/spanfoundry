package sample

import (
	"testing"

	"spanfoundry/assemble"
)

func TestSamplingScheduleAndEvaluation(t *testing.T) {
	version1 := Policy{Version: 1, EffectiveAt: 10, DefaultRate: 10000}
	version2 := Policy{
		Version: 2, EffectiveAt: 10,
		Rules: []Rule{{Name: "errors", RequireError: true, Service: "api", Keep: true, OnlyComplete: true}},
	}
	future := Policy{Version: 3, EffectiveAt: 50}
	var s Schedule
	for _, policy := range []Policy{future, version2, version1} {
		if err := s.Add(policy); err != nil {
			t.Fatal(err)
		}
	}
	for at, want := range map[int64]uint64{9: 0, 10: 2, 11: 2, 50: 3} {
		if have := s.Active(at); have.Version != want || Select(s.Policies(), at).Version != want {
			t.Fatalf("at %d: got %d want %d", at, have.Version, want)
		}
	}
	empty := ""
	root := assemble.Span{
		TraceID: "00000000000000000000000000000001", ID: "0000000000000001", Source: "api",
		Service: "api", Clock: "remote", Name: "request", Start: 10, End: 20, Status: assemble.Error,
		ParentID: &empty,
	}
	g, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: []assemble.Span{root}})
	if err != nil {
		t.Fatal(err)
	}
	if d := Evaluate(version2, g); !d.Keep || d.PolicyVersion != 2 || d.Rationale != "rule:errors" {
		t.Fatal(d)
	}
	missing := "0000000000000002"
	root.ParentID = &missing
	detached, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: []assemble.Span{root}})
	if err != nil {
		t.Fatal(err)
	}
	if d := Evaluate(version2, detached); d.Keep || d.Rationale != "default-rate" {
		t.Fatal(d)
	}
}
