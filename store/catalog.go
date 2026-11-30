package store

import (
	"slices"
	"sort"

	"spanfoundry/intake"
	"spanfoundry/sample"
)

type Status struct {
	Format     int                     `json:"format"`
	Generation uint64                  `json:"generation"`
	Segments   int                     `json:"segments"`
	Bytes      int64                   `json:"bytes"`
	Traces     int                     `json:"traces"`
	Sources    []intake.SourceProgress `json:"sources"`
	Policies   int                     `json:"policies"`
	Deliveries int                     `json:"deliveries"`
}

func (a *Archive) Status() (Status, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Status{}, ErrClosed
	}
	s := Status{
		Format: FormatVersion, Generation: a.index.generation, Segments: len(a.segments),
		Traces: len(a.index.traces), Policies: len(a.index.policies), Deliveries: len(a.index.deliveries),
		Sources: make([]intake.SourceProgress, 0, len(a.index.sources)),
	}
	for _, part := range a.segments {
		s.Bytes += part.size
	}
	for _, source := range a.index.sources {
		s.Sources = append(s.Sources, source)
	}
	sort.Slice(s.Sources, func(i, j int) bool {
		return s.Sources[i].Source < s.Sources[j].Source
	})
	return s, nil
}

func (s Snapshot) History(id string) ([]uint64, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	refs := a.index.traces[id]
	if len(refs) == 0 || refs[0].generation > s.Generation {
		return nil, ErrNotFound
	}
	all := make([]uint64, 0, len(refs))
	for _, ref := range refs {
		if ref.generation > s.Generation {
			break
		}
		all = append(all, ref.generation)
	}
	return all, nil
}

func (s Snapshot) Policies() ([]sample.Policy, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	result := make([]sample.Policy, 0)
	for _, ref := range a.index.policies {
		if ref.generation > s.Generation {
			break
		}
		result = append(result, ref.policy.Clone())
	}
	return result, nil
}

func (s Snapshot) AuditPolicy(timestamp int64) (sample.Policy, error) {
	policies, err := s.Policies()
	if err != nil {
		return sample.Policy{}, err
	}
	return sample.Select(policies, timestamp), nil
}

// Overrides returns every commit-visible override activation record up to the
// snapshot's cut. They are independent of the policy schedule so both can be
// checked separately after reopening.
func (s Snapshot) Overrides() ([]sample.Override, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	result := make([]sample.Override, 0, len(a.index.overrides))
	for _, ref := range a.index.overrides {
		if ref.generation > s.Generation {
			break
		}
		result = append(result, ref.override)
	}
	return result, nil
}

func (a *Archive) Checkpoint(target string) (Delivery, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Delivery{}, ErrClosed
	}
	page, ok := a.index.checkpoints[target]
	if !ok {
		return Delivery{}, ErrNotFound
	}
	return cloneDelivery(page), nil
}

func (a *Archive) Deliveries(target string) ([]Delivery, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	result := make([]Delivery, 0)
	for _, page := range a.index.deliveries {
		if target == "" || page.Target == target {
			result = append(result, cloneDelivery(page))
		}
	}
	return result, nil
}

func (a *Archive) HasDelivery(target, pageID string) (Delivery, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Delivery{}, false, ErrClosed
	}
	index, ok := a.index.deliveryKeys[deliveryKey{target: target, pageID: pageID}]
	if !ok {
		return Delivery{}, false, nil
	}
	return cloneDelivery(a.index.deliveries[index]), true, nil
}

func (a *Archive) SegmentFiles() ([]string, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	names := make([]string, 0, len(a.segments))
	for i := range a.segments {
		names = append(names, segmentName(i+1))
	}
	return slices.Clip(names), nil
}
