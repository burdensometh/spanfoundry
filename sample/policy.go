package sample

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"unicode/utf8"

	"spanfoundry/assemble"
)

const BasisPoints = 10000
const MaxRules = 128
const MaxRationaleBytes = 512

// UnknownRationale labels a decision whose explanation predates the
// explanatory decision format, so its cause was never recorded.
const UnknownRationale = "unknown"

type Rule struct {
	Name         string `json:"name"`
	Service      string `json:"service,omitempty"`
	RequireError bool   `json:"requireError,omitempty"`
	OnlyComplete bool   `json:"onlyComplete,omitempty"`
	MinDuration  int64  `json:"minDurationNanos,omitempty"`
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
}

// Validate covers the persisted explanation. A decision without a policy
// version is a migrated v1 decision: it preserves the original keep bit, has
// no known policy version, and reports an explicit unknown rationale. The
// built-in default policy also has version zero, but its rationale is recorded.
func (d Decision) Validate() error {
	if !utf8.ValidString(d.Rationale) || d.Rationale == "" || len(d.Rationale) > MaxRationaleBytes {
		return errors.New("invalid decision rationale")
	}
	if d.PolicyVersion != 0 && d.Rationale == UnknownRationale {
		return errors.New("versioned decision requires a recorded explanation")
	}
	return nil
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

func LegacyDecision(keep bool) Decision {
	return Decision{Keep: keep, Rationale: UnknownRationale}
}
