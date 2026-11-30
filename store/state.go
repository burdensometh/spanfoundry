package store

import (
	"errors"
	"fmt"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

type sampleDecision = sample.Decision

type sourceKey struct {
	source   string
	sequence uint64
}

type deliveryKey struct {
	target string
	pageID string
}

type traceRef struct {
	generation uint64
	pos        position
	ordinal    int
	decision   sample.Decision
	// start is the earliest member start of this revision. It is captured
	// per revision so a late-arriving earlier span changes only later cuts.
	start int64
}

type policyRef struct {
	policy     sample.Policy
	generation uint64
}

type state struct {
	generation    uint64
	records       []position
	traces        map[string][]traceRef
	sources       map[string]intake.SourceProgress
	sourceHashes  map[sourceKey]string
	sourceRecords map[string][]sourceRef
	policies      []policyRef
	schedule      sample.Schedule
	deliveries    []Delivery
	deliveryKeys  map[deliveryKey]int
	checkpoints   map[string]Delivery
}

func newState() state {
	return state{
		traces:        make(map[string][]traceRef),
		sources:       make(map[string]intake.SourceProgress),
		sourceHashes:  make(map[sourceKey]string),
		sourceRecords: make(map[string][]sourceRef),
		deliveryKeys:  make(map[deliveryKey]int),
		checkpoints:   make(map[string]Delivery),
	}
}

var ErrSourceConflict = errors.New("source sequence already has another payload")
var ErrDeliveryConflict = errors.New("page already has a different receipt")

func (s *state) validate(r Record, replay bool) error {
	if err := r.validate(s.generation); err != nil {
		return err
	}
	switch r.Kind {
	case BatchRecord:
		hash, err := r.Batch.Fingerprint()
		if err != nil {
			return err
		}
		key := sourceKey{source: r.Batch.Source, sequence: r.Batch.Sequence}
		if old, exists := s.sourceHashes[key]; exists && old != hash {
			return ErrSourceConflict
		}
	case PolicyRecord:
		for _, ref := range s.policies {
			if ref.policy.Version == r.Policy.Version {
				return sample.ErrPolicyVersion
			}
		}
	case DeliveryRecord:
		key := deliveryKey{target: r.Delivery.Target, pageID: r.Delivery.PageID}
		if _, exists := s.deliveryKeys[key]; exists {
			return ErrDeliveryConflict
		}
		for _, id := range r.Delivery.TraceIDs {
			trace, ok := at(s.traces[id], r.Delivery.Generation)
			if !ok || !trace.decision.Keep {
				return errors.New("delivery contains trace outside its kept view")
			}
		}
	}
	for _, trace := range r.Traces {
		rv := trace.Revision
		if r.Kind == SealRecord && len(s.traces[rv.TraceID]) == 0 {
			return errors.New("seal refers to an unknown trace")
		}
		if replay {
			g, err := assemble.Build(rv)
			if err != nil {
				return fmt.Errorf("invalid trace %s: %w", rv.TraceID, err)
			}
			if rv.State != assemble.Sealed && rv.State != g.State() {
				return errors.New("stored graph state differs from its members")
			}
		}
	}
	return nil
}

func (s *state) apply(r Record, pos position, decisions map[string]sampleDecision) {
	s.generation = r.Generation
	s.records = append(s.records, pos)
	for ordinal, stored := range r.Traces {
		id := stored.Revision.TraceID
		decision, ok := decisions[id]
		if !ok {
			decision = sample.LegacyDecision(stored.Keep)
		}
		var start int64
		if len(stored.Revision.Members) > 0 {
			// The window filter is defined over the earliest member start.
			// Merge and Seal store members in (start, span ID) order, but the
			// minimum keeps the index correct for any accepted revision and
			// is captured per revision so a late earlier span affects only
			// cuts that see the new revision.
			start = stored.Revision.Members[0].Start
			for _, span := range stored.Revision.Members[1:] {
				start = min(start, span.Start)
			}
		}
		s.traces[id] = append(s.traces[id], traceRef{
			generation: r.Generation, pos: pos, ordinal: ordinal, decision: decision, start: start,
		})
	}
	switch r.Kind {
	case BatchRecord:
		batch := r.Batch
		progress := s.sources[batch.Source]
		progress.Source = batch.Source
		progress.Highest = max(progress.Highest, batch.Sequence)
		progress.Batches++
		s.sources[batch.Source] = progress
		s.sourceRecords[batch.Source] = append(s.sourceRecords[batch.Source], sourceRef{generation: r.Generation, sequence: batch.Sequence})
		hash, _ := batch.Fingerprint() // Validated before apply.
		s.sourceHashes[sourceKey{source: batch.Source, sequence: batch.Sequence}] = hash
	case PolicyRecord:
		policy := r.Policy.Clone()
		s.policies = append(s.policies, policyRef{policy: policy, generation: r.Generation})
		_ = s.schedule.Add(policy) // The version and rule bounds were validated.
	case DeliveryRecord:
		page := cloneDelivery(*r.Delivery)
		s.deliveryKeys[deliveryKey{target: page.Target, pageID: page.PageID}] = len(s.deliveries)
		s.deliveries = append(s.deliveries, page)
		s.checkpoints[page.Target] = page
	}
}

func at(refs []traceRef, generation uint64) (traceRef, bool) {
	index, _ := slices.BinarySearchFunc(refs, generation, func(ref traceRef, cutoff uint64) int {
		if ref.generation <= cutoff {
			return -1
		}
		return 1
	})
	if index == 0 {
		return traceRef{}, false
	}
	return refs[index-1], true
}

func cloneDelivery(page Delivery) Delivery {
	page.TraceIDs = slices.Clone(page.TraceIDs)
	return page
}

func sameDelivery(a, b Delivery) bool {
	return a.Target == b.Target && a.PageID == b.PageID && a.Receipt == b.Receipt &&
		a.After == b.After && a.Next == b.Next && a.Generation == b.Generation &&
		slices.Equal(a.TraceIDs, b.TraceIDs)
}
