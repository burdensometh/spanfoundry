package store

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

func (a *Archive) Accept(batch intake.Batch) (intake.Receipt, error) {
	if err := batch.Validate(); err != nil {
		return intake.Receipt{}, err
	}
	batch = batch.Clone()
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return intake.Receipt{}, err
	}
	if err := a.checkBatchKey(batch); err != nil {
		return intake.Receipt{}, err
	}
	record := a.newRecord(BatchRecord)
	record.Batch = &batch
	receipt, decisions, err := a.mergeBatch(&record)
	if err != nil {
		return intake.Receipt{}, err
	}
	err = a.append(record, decisions)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return intake.Receipt{}, err
	}
	return receipt, err
}

func (a *Archive) checkBatchKey(batch intake.Batch) error {
	key := sourceKey{source: batch.Source, sequence: batch.Sequence}
	old, exists := a.index.sourceHashes[key]
	if !exists {
		return nil
	}
	hash, err := batch.Fingerprint()
	if err != nil {
		return err
	}
	if old != hash {
		return ErrSourceConflict
	}
	return nil
}

func (a *Archive) mergeBatch(r *Record) (intake.Receipt, map[string]sampleDecision, error) {
	batch := r.Batch
	receipt := intake.Receipt{Source: batch.Source, Sequence: batch.Sequence, Generation: r.Generation}
	grouped := make(map[string][]assemble.Span)
	for _, span := range batch.Spans {
		grouped[span.TraceID] = append(grouped[span.TraceID], span)
	}
	ids := make([]string, 0, len(grouped))
	for id := range grouped {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	policy := a.index.schedule.Active(r.CommittedAt)
	decisions := make(map[string]sampleDecision, len(ids))
	for _, id := range ids {
		var previous assemble.Revision
		if ref, ok := at(a.index.traces[id], a.index.generation); ok {
			stored, err := a.readTrace(ref)
			if err != nil {
				return intake.Receipt{}, nil, err
			}
			previous = stored.Revision
		}
		change, err := assemble.Merge(previous, id, grouped[id], r.Generation)
		if err != nil {
			return intake.Receipt{}, nil, fmt.Errorf("trace %s: %w", id, err)
		}
		receipt.Accepted += change.Added
		receipt.Repeated += change.Repeated
		if change.Added == 0 {
			continue
		}
		decision := sample.Evaluate(policy, change.Graph)
		decisions[id] = decision
		r.Traces = append(r.Traces, StoredTrace{Revision: change.Revision, Keep: decision.Keep})
	}
	return receipt, decisions, nil
}

func (a *Archive) Activate(policy sample.Policy) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return 0, err
	}
	record := a.newRecord(PolicyRecord)
	copy := policy.Clone()
	record.Policy = &copy
	err := a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, err
	}
	return record.Generation, err
}

// SealRequirements binds each participating source to the minimum sequence
// that must already be confirmed before a trace can finalize.
type SealRequirements map[string]uint64

var ErrInvalidSeal = errors.New("invalid seal requirements")

// MissingSealWatermark reports a participating source whose confirmed
// sequence is still below the requested minimum.
type MissingSealWatermark struct {
	Source    string `json:"source"`
	Required  uint64 `json:"requiredSequence"`
	Confirmed uint64 `json:"confirmedSequence"`
}

// SealOutcome is either a pending wait or a committed terminal revision. When
// Pending is true the request left the trace writable and names the sources
// still outstanding in Missing.
type SealOutcome struct {
	TraceID    string                 `json:"traceId"`
	Generation uint64                 `json:"viewGeneration"`
	State      assemble.State         `json:"state"`
	Revision   uint64                 `json:"revision,omitempty"`
	Sealed     bool                   `json:"sealed"`
	Pending    bool                   `json:"pending"`
	Missing    []MissingSealWatermark `json:"missing,omitempty"`
	Watermarks []SealWatermark        `json:"watermarks,omitempty"`
}

func (a *Archive) Seal(id string, requirements SealRequirements) (SealOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return SealOutcome{}, err
	}
	ref, ok := at(a.index.traces[id], a.index.generation)
	if !ok {
		return SealOutcome{}, ErrNotFound
	}
	stored, err := a.readTrace(ref)
	if err != nil {
		return SealOutcome{}, err
	}
	// A reclaimed trace stays terminal, so replaying the request observes the
	// one committed revision rather than attempting a second seal.
	if stored.Revision.State == assemble.Sealed {
		return a.sealedOutcome(id, stored), nil
	}
	missing, err := a.sealShortfall(stored.Revision, requirements)
	if err != nil {
		return SealOutcome{}, err
	}
	if len(missing) > 0 {
		return SealOutcome{
			TraceID: id, Generation: a.index.generation, State: stored.Revision.State,
			Pending: true, Missing: missing,
		}, nil
	}
	record := a.newRecord(SealRecord)
	next, err := assemble.Seal(stored.Revision, record.Generation)
	if err != nil {
		return SealOutcome{}, err
	}
	watermarks := a.sealWatermarks(stored.Revision)
	record.Traces = []StoredTrace{{Revision: next, Keep: stored.Keep}}
	record.Seal = &SealStamp{Sources: watermarks}
	err = a.append(record, map[string]sampleDecision{id: ref.decision})
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return SealOutcome{}, err
	}
	return SealOutcome{
		TraceID: id, Generation: a.index.generation, State: assemble.Sealed, Revision: next.Generation,
		Sealed: true, Watermarks: watermarks,
	}, err
}

// sealShortfall confirms that the request names exactly the sources that
// contributed members. It returns participating sources whose confirmed
// sequence has not yet reached their bound, in lexical order.
func (a *Archive) sealShortfall(revision assemble.Revision, requirements SealRequirements) ([]MissingSealWatermark, error) {
	if len(requirements) == 0 {
		return nil, fmt.Errorf("%w: no source requirements", ErrInvalidSeal)
	}
	participating := make(map[string]struct{}, len(revision.Members))
	for _, span := range revision.Members {
		participating[span.Source] = struct{}{}
	}
	for source := range requirements {
		if _, ok := participating[source]; !ok {
			return nil, fmt.Errorf("%w: %s is not a participating source", ErrInvalidSeal, source)
		}
	}
	missing := make([]MissingSealWatermark, 0, len(participating))
	for source := range participating {
		required, ok := requirements[source]
		if !ok {
			return nil, fmt.Errorf("%w: missing requirement for %s", ErrInvalidSeal, source)
		}
		if required == 0 {
			return nil, fmt.Errorf("%w: %s requires a positive sequence", ErrInvalidSeal, source)
		}
		confirmed := a.index.sources[source].Highest
		if confirmed < required {
			missing = append(missing, MissingSealWatermark{
				Source: source, Required: required, Confirmed: confirmed,
			})
		}
	}
	slices.SortFunc(missing, func(x, y MissingSealWatermark) int {
		return cmp.Compare(x.Source, y.Source)
	})
	return missing, nil
}

// sealWatermarks records the confirmed sequence of every participating
// source at the instant the seal commits.
func (a *Archive) sealWatermarks(revision assemble.Revision) []SealWatermark {
	seen := make(map[string]struct{}, len(revision.Members))
	for _, span := range revision.Members {
		seen[span.Source] = struct{}{}
	}
	watermarks := make([]SealWatermark, 0, len(seen))
	for source := range seen {
		watermarks = append(watermarks, SealWatermark{Source: source, Sequence: a.index.sources[source].Highest})
	}
	slices.SortFunc(watermarks, func(x, y SealWatermark) int {
		return cmp.Compare(x.Source, y.Source)
	})
	return watermarks
}

func (a *Archive) sealedOutcome(id string, stored StoredTrace) SealOutcome {
	seal, ok := a.index.seals[id]
	if !ok {
		return SealOutcome{
			TraceID: id, Generation: a.index.generation, State: stored.Revision.State,
			Revision: stored.Revision.Generation, Sealed: true,
		}
	}
	return SealOutcome{
		TraceID: id, Generation: a.index.generation, State: stored.Revision.State,
		Revision: stored.Revision.Generation, Sealed: true, Watermarks: seal.Sources,
	}
}

func (a *Archive) Confirm(page Delivery) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return 0, err
	}
	page = cloneDelivery(page)
	key := deliveryKey{target: page.Target, pageID: page.PageID}
	if i, ok := a.index.deliveryKeys[key]; ok {
		if sameDelivery(a.index.deliveries[i], page) {
			return a.index.generation, nil
		}
		return 0, ErrDeliveryConflict
	}
	record := a.newRecord(DeliveryRecord)
	record.Delivery = &page
	err := a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, err
	}
	return record.Generation, err
}
