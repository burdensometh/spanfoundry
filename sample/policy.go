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

// OverrideRationale marks a decision produced by a manual trace hold rather
// than by the activated policy.
const OverrideRationale = "override"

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
	Keep            bool   `json:"keep"`
	PolicyVersion   uint64 `json:"policyVersion,omitempty"`
	OverrideVersion uint64 `json:"overrideVersion,omitempty"`
	Rationale       string `json:"rationale"`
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
	return Decision{Keep: keep, Rationale: "unknown"}
}

// An Override is an operator's manual hold on one trace. It applies only to
// new revisions of that trace whose transaction commits inside the half-open
// window [From, Until). A zero Until leaves the hold open-ended. While it
// applies an override takes precedence over the ordinary policy and always
// keeps the revision.
type Override struct {
	Version uint64 `json:"version"`
	TraceID string `json:"traceId"`
	From    int64  `json:"fromUnixNano"`
	Until   int64  `json:"untilUnixNano"`
	Reason  string `json:"reason,omitempty"`
}

func (o Override) Validate() error {
	if o.Version == 0 || !assemble.ValidID(o.TraceID, 16) || o.From < 0 ||
		(o.Until != 0 && o.Until <= o.From) {
		return errors.New("invalid override bounds")
	}
	if o.Reason != "" && !assemble.ValidLabel(o.Reason) {
		return errors.New("invalid override reason")
	}
	return nil
}

// AppliesTo reports whether the override governs a revision committed at the
// supplied wall-clock time. The window is half-open: From inclusive, Until
// exclusive.
func (o Override) AppliesTo(at int64) bool {
	return at >= o.From && (o.Until == 0 || at < o.Until)
}

func compareOverride(a, b Override) int {
	// A replacement override carries a larger version. Among overlapping
	// windows the newest override names the published decision; the window
	// only decides whether an override applies at a commit time.
	if byVersion := cmp.Compare(a.Version, b.Version); byVersion != 0 {
		return byVersion
	}
	return cmp.Compare(a.From, b.From)
}

// SelectOverride returns the highest-version override for the trace whose
// window contains at. Selection prefers the newest override so a replacement
// supersedes an older overlapping hold. An override becomes visible only once
// its activation record has been committed, which the caller enforces by
// supplying only committed overrides.
func SelectOverride(overrides []Override, traceID string, at int64) (Override, bool) {
	var active Override
	found := false
	for _, override := range overrides {
		if override.TraceID != traceID || !override.AppliesTo(at) {
			continue
		}
		if !found || compareOverride(override, active) > 0 {
			active = override
			found = true
		}
	}
	return active, found
}

// EvaluateOverride returns the decision for a revision governed by an active
// override. The decision keeps the override's own identifier so that later
// policy or override changes never rewrite an already published keep bit.
func EvaluateOverride(override Override) Decision {
	return Decision{Keep: true, OverrideVersion: override.Version, Rationale: OverrideRationale}
}
