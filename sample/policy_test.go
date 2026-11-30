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
	root := assemble.Span{
		TraceID: "00000000000000000000000000000001", ID: "0000000000000001", Source: "api",
		Service: "api", Clock: "remote", Name: "request", Start: 10, End: 20, Status: assemble.Error,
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

func TestOverrideHalfOpenWindowAndSelection(t *testing.T) {
	override := Override{
		Version: 4, TraceID: "00000000000000000000000000000001",
		From: 100, Until: 200,
	}
	if err := override.Validate(); err != nil {
		t.Fatal(err)
	}
	for at, want := range map[int64]bool{99: false, 100: true, 199: true, 200: false, 201: false} {
		if have := override.AppliesTo(at); have != want {
			t.Fatalf("at %d: applies %v want %v", at, have, want)
		}
	}
	open := Override{Version: 5, TraceID: override.TraceID, From: 300}
	if err := open.Validate(); err != nil {
		t.Fatal(err)
	}
	if !open.AppliesTo(1 << 62) {
		t.Fatal("open override should not expire")
	}

	other := Override{Version: 3, TraceID: "00000000000000000000000000000002", From: 100, Until: 200}
	superseding := Override{Version: 6, TraceID: override.TraceID, From: 100, Until: 500}
	overrides := []Override{override, other, superseding}
	for at, want := range map[int64]uint64{100: 6, 150: 6, 250: 6, 499: 6, 500: 0, 99: 0} {
		active, ok := SelectOverride(overrides, override.TraceID, at)
		if want == 0 {
			if ok {
				t.Fatalf("at %d: unexpected override %+v", at, active)
			}
			continue
		}
		if !ok || active.Version != want {
			t.Fatalf("at %d: got %+v want version %d", at, active, want)
		}
	}
	if d := EvaluateOverride(override); !d.Keep || d.OverrideVersion != 4 || d.Rationale != OverrideRationale {
		t.Fatal(d)
	}
	if d := EvaluateOverride(open); !d.Keep || d.OverrideVersion != 5 {
		t.Fatalf("an override always keeps: %+v", d)
	}
}

func TestOverrideSupersededByReplacement(t *testing.T) {
	trace := "00000000000000000000000000000001"
	// Older and newer windows overlap in [150, 200). The newer version names
	// the decision inside the overlap.
	older := Override{Version: 1, TraceID: trace, From: 100, Until: 300}
	newer := Override{Version: 2, TraceID: trace, From: 150, Until: 200}
	overrides := []Override{older, newer}
	if active, _ := SelectOverride(overrides, trace, 120); active.Version != 1 {
		t.Fatalf("before replacement: %+v", active)
	}
	for _, at := range []int64{150, 175, 199} {
		if active, ok := SelectOverride(overrides, trace, at); !ok || active.Version != 2 {
			t.Fatalf("at %d: got %+v want version 2", at, active)
		}
	}
	// After the newer window closes the older one resumes.
	if active, ok := SelectOverride(overrides, trace, 250); !ok || active.Version != 1 {
		t.Fatalf("after replacement: %+v %v", active, ok)
	}
}

func TestOverrideValidation(t *testing.T) {
	valid := Override{Version: 1, TraceID: "0000000000000000000000000000000a", From: 5}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Override{
		{Version: 0, TraceID: valid.TraceID},
		{Version: 1, TraceID: "not-a-trace"},
		{Version: 1, TraceID: valid.TraceID, From: -1},
		{Version: 1, TraceID: valid.TraceID, From: 10, Until: 10},
		{Version: 1, TraceID: valid.TraceID, From: 10, Until: 9},
		{Version: 1, TraceID: valid.TraceID, From: 1, Reason: "bad\nreason"},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("expected invalid: %+v", bad)
		}
	}
}
