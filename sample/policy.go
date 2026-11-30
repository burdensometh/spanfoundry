package sample

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"

	"spanfoundry/assemble"
)

const BasisPoints = 10000
const MaxRules = 128

type Rule struct {
	Name         string `json:"name"`
	Service      string `json:"service,omitempty"`
	RequireError bool   `json:"requireError,omitempty"`
	OnlyComplete bool   `json:"onlyComplete,omitempty"`
	MinDuration  int64  `json:"minDurationNanos,omitempty"`
	Subtree      bool   `json:"subtree,omitempty"`
	Keep         bool   `json:"keep"`
}

type Policy struct {
	Version     uint64 `json:"version"`
	EffectiveAt int64  `json:"effectiveUnixNano"`
	DefaultRate int    `json:"defaultKeepBasisPoints"`
	Rules       []Rule `json:"rules,omitempty"`
}

type Decision struct {
	Keep          bool   `json:"keep"`
	PolicyVersion uint64 `json:"policyVersion,omitempty"`
	Rationale     string `json:"rationale"`
	ServiceSpanID string `json:"serviceSpanId,omitempty"`
	ErrorSpanID   string `json:"errorSpanId,omitempty"`
}

func DefaultPolicy() Policy {
	return Policy{DefaultRate: BasisPoints}
}

func (p Policy) Clone() Policy {
	p.Rules = slices.Clone(p.Rules)
	return p
}

func (p Policy) Validate() error {
	if p.Version == 0 || p.EffectiveAt < 0 || p.DefaultRate < 0 ||
		p.DefaultRate > BasisPoints || len(p.Rules) > MaxRules {
		return errors.New("invalid policy bounds")
	}
	names := make(map[string]struct{})
	for _, rule := range p.Rules {
		if !assemble.ValidLabel(rule.Name) || rule.MinDuration < 0 ||
			(rule.Service != "" && !assemble.ValidLabel(rule.Service)) {
			return fmt.Errorf("invalid sampling rule %q", rule.Name)
		}
		if rule.Subtree && rule.Service == "" {
			return fmt.Errorf("subtree sampling rule %q requires a service", rule.Name)
		}
		if _, exists := names[rule.Name]; exists {
			return fmt.Errorf("duplicate rule %q", rule.Name)
		}
		names[rule.Name] = struct{}{}
	}
	return nil
}

// Select applies the policy with the latest activated time. A larger
// version at the same activation time supersedes lower versions.
func Select(policies []Policy, at int64) Policy {
	active := DefaultPolicy()
	for _, policy := range policies {
		if policy.EffectiveAt > at {
			continue
		}
		if comparePolicy(policy, active) > 0 {
			active = policy
		}
	}
	return active
}

func comparePolicy(a, b Policy) int {
	if byTime := cmp.Compare(a.EffectiveAt, b.EffectiveAt); byTime != 0 {
		return byTime
	}
	return cmp.Compare(a.Version, b.Version)
}

func Evaluate(policy Policy, graph *assemble.Graph) Decision {
	info := graph.Summary()
	for _, rule := range policy.Rules {
		if rule.OnlyComplete && graph.State() != assemble.Complete {
			continue
		}
		if rule.RequireError && info.Errors == 0 {
			continue
		}
		if rule.MinDuration > info.End-info.Start {
			continue
		}
		if rule.Service != "" && !slices.Contains(info.Services, rule.Service) {
			continue
		}
		if rule.Subtree {
			// A subtree rule needs the parent graph. Missing parents leave the
			// choice to rules that do not depend on structure and to the rate.
			serviceSpan, errorSpan, ok := subtreeEvidence(graph, rule.Service)
			if !ok {
				continue
			}
			return Decision{
				Keep: rule.Keep, PolicyVersion: policy.Version,
				Rationale: "rule:" + rule.Name, ServiceSpanID: serviceSpan, ErrorSpanID: errorSpan,
			}
		}
		return Decision{Keep: rule.Keep, PolicyVersion: policy.Version, Rationale: "rule:" + rule.Name}
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(graph.TraceID()))
	return Decision{
		Keep:          hash.Sum64()%BasisPoints < uint64(policy.DefaultRate),
		PolicyVersion: policy.Version,
		Rationale:     "default-rate",
	}
}

// subtreeEvidence reports the service span and the error span that support a
// subtree rule. The rule applies only to a complete graph with a unique real
// root: the service span must reach that root through present parent edges and
// an error span must sit strictly below it. Candidate pairs are ordered by
// their span identifiers so the same graph always yields the same evidence.
func subtreeEvidence(graph *assemble.Graph, service string) (string, string, bool) {
	if service == "" || graph.State() != assemble.Complete {
		return "", "", false
	}
	order := graph.Walk()
	lowest := make(map[string]string, len(order))
	for i := len(order) - 1; i >= 0; i-- {
		id := order[i]
		best := ""
		for _, child := range graph.Children(id) {
			if facts, ok := graph.Facts(child); ok && facts.Status == assemble.Error {
				best = earlierID(best, child)
			}
			best = earlierID(best, lowest[child])
		}
		if best != "" {
			lowest[id] = best
		}
	}
	connected := connectedToRoot(graph, graph.Roots()[0])
	var serviceSpan, errorSpan string
	for _, id := range order {
		facts, ok := graph.Facts(id)
		if !ok || facts.Service != service || !connected[id] {
			continue
		}
		found, ok := lowest[id]
		if !ok {
			continue
		}
		if serviceSpan == "" || id < serviceSpan || (id == serviceSpan && found < errorSpan) {
			serviceSpan, errorSpan = id, found
		}
	}
	return serviceSpan, errorSpan, serviceSpan != ""
}

func earlierID(a, b string) string {
	if a == "" || (b != "" && b < a) {
		return b
	}
	return a
}

// connectedToRoot follows only present parent edges from the unique root.
// Build rejects cycles, so a single traversal settles every member.
func connectedToRoot(graph *assemble.Graph, root string) map[string]bool {
	connected := map[string]bool{root: true}
	stack := []string{root}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, child := range graph.Children(id) {
			if !connected[child] {
				connected[child] = true
				stack = append(stack, child)
			}
		}
	}
	return connected
}

func LegacyDecision(keep bool) Decision {
	return Decision{Keep: keep, Rationale: "unknown"}
}
