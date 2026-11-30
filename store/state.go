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
}

type policyRef struct {
	policy     sample.Policy
	generation uint64
}

// holdRef locates a durable hold frame for one held source sequence.
type holdRef struct {
	generation uint64
	sequence   uint64
	pos        position
}

type state struct {
	generation    uint64
	records       []position
	traces        map[string][]traceRef
	sources       map[string]intake.SourceProgress
	sourceHashes  map[sourceKey]string
	sourceRecords map[string][]sourceRef
	holds         map[string][]holdRef
	pendingLimit  int
	policies      []policyRef
	schedule      sample.Schedule
	deliveries    []Delivery
	deliveryKeys  map[deliveryKey]int
	checkpoints   map[string]Delivery
}

func newState(pendingLimit int) state {
	return state{
		traces:        make(map[string][]traceRef),
		sources:       make(map[string]intake.SourceProgress),
		sourceHashes:  make(map[sourceKey]string),
		sourceRecords: make(map[string][]sourceRef),
		holds:         make(map[string][]holdRef),
		pendingLimit:  pendingLimit,
		deliveryKeys:  make(map[deliveryKey]int),
		checkpoints:   make(map[string]Delivery),
	}
}

var ErrSourceConflict = errors.New("source sequence already has another payload")
var ErrPendingOverflow = errors.New("source pending area is full")
var ErrDeliveryConflict = errors.New("page already has a different receipt")

// nextSequence returns the contiguous publish cursor for a source. The
// cursor starts at one and advances only when the next batch is published.
func (s *state) nextSequence(source string) uint64 {
	return s.sources[source].NextSequence + 1
}

func (s *state) heldCount(source string) int {
	return len(s.holds[source])
}

// pendingView builds the explicitly queryable pending window for a source.
func (s *state) pendingView(source string) intake.PendingView {
	next := s.nextSequence(source)
	highest := s.sources[source].HighestSequence
	held := s.holds[source]
	view := intake.PendingView{
		Source: source, NextSequence: next, Held: len(held),
		Limit: s.pendingLimit, Positions: make([]intake.PendingPosition, 0, highest+1-next),
	}
	for sequence := next; sequence <= highest; sequence++ {
		index, found := slices.BinarySearchFunc(held, sequence, func(ref holdRef, want uint64) int {
			if ref.sequence >= want {
				return 0
			}
			return -1
		})
		accepted := found && index < len(held) && held[index].sequence == sequence
		view.Positions = append(view.Positions, intake.PendingPosition{
			Sequence: sequence, Accepted: accepted,
		})
	}
	return view
}

// observeHighest tracks the greatest observed sequence for a source even
// while the batch waits in the pending area.
func (s *state) observeHighest(source string, sequence uint64) {
	progress := s.sources[source]
	progress.Source = source
	progress.HighestSequence = max(progress.HighestSequence, sequence)
	s.sources[source] = progress
}

func (s *state) validate(r Record, replay bool) error {
	if err := r.validate(s.generation); err != nil {
		return err
	}
	switch r.Kind {
	case BatchRecord, HoldRecord:
		hash, err := r.Batch.Fingerprint()
		if err != nil {
			return err
		}
		key := sourceKey{source: r.Batch.Source, sequence: r.Batch.Sequence}
		if old, exists := s.sourceHashes[key]; exists && old != hash {
			return ErrSourceConflict
		}
		if r.Kind == HoldRecord {
			for _, ref := range s.holds[r.Batch.Source] {
				if ref.sequence == r.Batch.Sequence {
					return errors.New("duplicate hold for a held source sequence")
				}
			}
		}
		if replay {
			// Replayed frames must reproduce the same intake ordering: a
			// batch extends the contiguous one-based cursor, and a hold
			// always sits beyond it.
			if r.Kind == BatchRecord && r.Batch.Sequence != s.nextSequence(r.Batch.Source) {
				return errors.New("replayed batch breaks contiguous source publishing")
			}
			if r.Kind == HoldRecord && r.Batch.Sequence <= s.nextSequence(r.Batch.Source) {
				return errors.New("replayed hold does not sit beyond the source cursor")
			}
		}
		if !replay {
			switch r.Kind {
			case HoldRecord:
				// Only sequences beyond the contiguous cursor enter the
				// bounded pending area, and only the offending source is
				// rejected when its quota is exhausted.
				if r.Batch.Sequence <= s.nextSequence(r.Batch.Source) {
					return errors.New("hold is only for sequences beyond the contiguous cursor")
				}
				if s.heldCount(r.Batch.Source) >= s.pendingLimit {
					return ErrPendingOverflow
				}
			case BatchRecord:
				if r.Batch.Sequence != s.nextSequence(r.Batch.Source) {
					return errors.New("batch publish must extend the contiguous source cursor")
				}
			}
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
		s.traces[id] = append(s.traces[id], traceRef{
			generation: r.Generation, pos: pos, ordinal: ordinal, decision: decision,
		})
	}
	switch r.Kind {
	case BatchRecord:
		batch := r.Batch
		s.observeHighest(batch.Source, batch.Sequence)
		progress := s.sources[batch.Source]
		progress.Batches++
		progress.NextSequence = max(progress.NextSequence, batch.Sequence)
		s.sources[batch.Source] = progress
		s.sourceRecords[batch.Source] = append(s.sourceRecords[batch.Source], sourceRef{generation: r.Generation, sequence: batch.Sequence})
		hash, _ := batch.Fingerprint() // Validated before apply.
		s.sourceHashes[sourceKey{source: batch.Source, sequence: batch.Sequence}] = hash
		// Publishing the contiguous batch releases its hold, if one exists.
		if held := s.holds[batch.Source]; len(held) > 0 && held[0].sequence == batch.Sequence {
			s.holds[batch.Source] = held[1:]
			if len(s.holds[batch.Source]) == 0 {
				delete(s.holds, batch.Source)
			}
		}
	case HoldRecord:
		batch := r.Batch
		s.observeHighest(batch.Source, batch.Sequence)
		s.holds[batch.Source] = append(s.holds[batch.Source], holdRef{
			generation: r.Generation, sequence: batch.Sequence, pos: pos,
		})
		slices.SortFunc(s.holds[batch.Source], func(a, b holdRef) int {
			if a.sequence < b.sequence {
				return -1
			}
			if a.sequence > b.sequence {
				return 1
			}
			return 0
		})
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
