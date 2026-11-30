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

func policySpan(id, service, parent string, status assemble.Status) assemble.Span {
	span := assemble.Span{
		TraceID: "00000000000000000000000000000001", ID: id, Service: service,
		Name: "hop", Source: service, Clock: service,
		Start: 1, End: 2, Status: status,
	}
	if parent != "" {
		span.ParentID = &parent
	}
	return span
}

func buildTrace(t *testing.T, members ...assemble.Span) *assemble.Graph {
	t.Helper()
	g, err := assemble.Build(assemble.Revision{TraceID: members[0].TraceID, Members: members})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestSubtreeRuleKeepsDescendantErrorAndExposesEvidence(t *testing.T) {
	root := policySpan("0000000000000001", "gateway", "", assemble.OK)
	checkout := policySpan("0000000000000010", "checkout", root.ID, assemble.OK)
	leaf := policySpan("0000000000000020", "inventory", checkout.ID, assemble.Error)
	policy := Policy{
		Version: 4,
		Rules: []Rule{{
			Name: "checkout-error-subtree", Service: "checkout", Subtree: true, Keep: true, OnlyComplete: true,
		}},
	}
	decision := Evaluate(policy, buildTrace(t, root, leaf, checkout))
	if !decision.Keep || decision.PolicyVersion != 4 || decision.Rationale != "rule:checkout-error-subtree" ||
		decision.ServiceSpanID != checkout.ID || decision.ErrorSpanID != leaf.ID {
		t.Fatalf("decision: %+v", decision)
	}
}

func TestSubtreeRuleChoosesCandidatesBySpanID(t *testing.T) {
	root := policySpan("0000000000000001", "gateway", "", assemble.OK)
	first := policySpan("0000000000000011", "checkout", root.ID, assemble.OK)
	second := policySpan("0000000000000010", "checkout", root.ID, assemble.OK)
	// Identifiers are chosen so the smaller service span holds the larger
	// error span and the larger service span holds the smaller error span.
	firstError := policySpan("0000000000000030", "inventory", first.ID, assemble.Error)
	secondError := policySpan("0000000000000020", "inventory", second.ID, assemble.Error)
	policy := Policy{Version: 5, Rules: []Rule{{Name: "subtree", Service: "checkout", Subtree: true, Keep: true}}}
	decision := Evaluate(policy, buildTrace(t, secondError, firstError, second, first, root))
	if decision.ServiceSpanID != second.ID || decision.ErrorSpanID != secondError.ID {
		t.Fatalf("decision: %+v", decision)
	}
}

func TestSubtreeRuleChoosesSmallestErrorSpanIDUnderService(t *testing.T) {
	root := policySpan("0000000000000001", "gateway", "", assemble.OK)
	checkout := policySpan("0000000000000010", "checkout", root.ID, assemble.OK)
	worker := policySpan("0000000000000020", "worker", checkout.ID, assemble.OK)
	later := policySpan("0000000000000050", "inventory", worker.ID, assemble.Error)
	earlier := policySpan("0000000000000040", "inventory", checkout.ID, assemble.Error)
	policy := Policy{Version: 6, Rules: []Rule{{Name: "subtree", Service: "checkout", Subtree: true, Keep: true}}}
	decision := Evaluate(policy, buildTrace(t, root, checkout, worker, later, earlier))
	if decision.ServiceSpanID != checkout.ID || decision.ErrorSpanID != earlier.ID {
		t.Fatalf("decision: %+v", decision)
	}
}

func TestSubtreeRuleNeedsErrorBelowServiceAndUniqueRealRoot(t *testing.T) {
	root := policySpan("0000000000000001", "gateway", "", assemble.OK)
	checkout := policySpan("0000000000000010", "checkout", root.ID, assemble.OK)
	sibling := policySpan("0000000000000011", "billing", root.ID, assemble.OK)
	siblingError := policySpan("0000000000000020", "billing", sibling.ID, assemble.Error)
	policy := Policy{Version: 7, Rules: []Rule{{Name: "subtree", Service: "checkout", Subtree: true, Keep: true}}}
	decision := Evaluate(policy, buildTrace(t, root, checkout, sibling, siblingError))
	if decision.Keep || decision.Rationale != "default-rate" || decision.ServiceSpanID != "" {
		t.Fatalf("unrelated error: %+v", decision)
	}

	// An error on the service node itself is not a descendant error.
	errorService := policySpan("0000000000000012", "checkout", root.ID, assemble.Error)
	decision = Evaluate(policy, buildTrace(t, root, errorService))
	if decision.Rationale != "default-rate" {
		t.Fatalf("self error: %+v", decision)
	}

	// Missing parents leave the decision to older rules and the default rate.
	orphan := policySpan("0000000000000013", "checkout", "00000000000000ff", assemble.OK)
	orphanError := policySpan("0000000000000021", "inventory", orphan.ID, assemble.Error)
	decision = Evaluate(policy, buildTrace(t, orphan, orphanError))
	if decision.Keep || decision.Rationale != "default-rate" || decision.ServiceSpanID != "" || decision.ErrorSpanID != "" {
		t.Fatalf("incomplete: %+v", decision)
	}

	// A second real root makes the trace ambiguous even when every parent is
	// present; the rule must not guess which root the service hangs from.
	otherRoot := policySpan("0000000000000002", "gateway", "", assemble.OK)
	connected := policySpan("0000000000000014", "checkout", root.ID, assemble.OK)
	connectedError := policySpan("0000000000000022", "inventory", connected.ID, assemble.Error)
	decision = Evaluate(policy, buildTrace(t, root, otherRoot, connected, connectedError))
	if decision.Rationale != "default-rate" {
		t.Fatalf("multiple roots: %+v", decision)
	}
}

func TestSubtreeRuleFallsBackToEarlierRulesWhileIncomplete(t *testing.T) {
	orphan := policySpan("0000000000000013", "checkout", "00000000000000ff", assemble.OK)
	orphanError := policySpan("0000000000000021", "inventory", orphan.ID, assemble.Error)
	policy := Policy{Version: 8, Rules: []Rule{
		{Name: "subtree", Service: "checkout", Subtree: true, Keep: true},
		{Name: "errors", RequireError: true, Keep: true},
	}}
	decision := Evaluate(policy, buildTrace(t, orphan, orphanError))
	if !decision.Keep || decision.Rationale != "rule:errors" || decision.ServiceSpanID != "" {
		t.Fatalf("fallback: %+v", decision)
	}
}

func TestSubtreeRuleRequiresService(t *testing.T) {
	policy := Policy{Version: 9, Rules: []Rule{{Name: "broken", Subtree: true, Keep: true}}}
	if err := policy.Validate(); err == nil {
		t.Fatal("subtree rule without a service was accepted")
	}
}
