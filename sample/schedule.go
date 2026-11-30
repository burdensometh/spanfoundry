package sample

import (
	"errors"
	"slices"
)

var ErrPolicyVersion = errors.New("policy version already exists")
var ErrOverrideVersion = errors.New("override version already exists")

type Schedule struct {
	policies []Policy
}

func (s *Schedule) Add(policy Policy) error {
	if err := policy.Validate(); err != nil {
		return err
	}
	for _, existing := range s.policies {
		if existing.Version == policy.Version {
			return ErrPolicyVersion
		}
	}
	s.policies = append(s.policies, policy.Clone())
	slices.SortFunc(s.policies, comparePolicy)
	return nil
}

func (s Schedule) Policies() []Policy {
	result := make([]Policy, 0, len(s.policies))
	for _, policy := range s.policies {
		result = append(result, policy.Clone())
	}
	return result
}

func (s Schedule) Active(at int64) Policy {
	index, _ := slices.BinarySearchFunc(s.policies, at, func(policy Policy, cut int64) int {
		if policy.EffectiveAt <= cut {
			return -1
		}
		return 1
	})
	if index == 0 {
		return DefaultPolicy()
	}
	return s.policies[index-1].Clone()
}
