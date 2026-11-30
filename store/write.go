package store

import (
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
	overrides := a.committedOverrides()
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
		if override, ok := sample.SelectOverride(overrides, id, r.CommittedAt); ok {
			decision = sample.EvaluateOverride(override)
		}
		decisions[id] = decision
		r.Traces = append(r.Traces, StoredTrace{
			Revision: change.Revision, Keep: decision.Keep, OverrideVersion: decision.OverrideVersion,
		})
	}
	return receipt, decisions, nil
}

// committedOverrides returns a snapshot of every override activation record
// already in the index. Merge only consults these, so an override can never
// affect a revision committed before its own activation record.
func (a *Archive) committedOverrides() []sample.Override {
	overrides := make([]sample.Override, 0, len(a.index.overrides))
	for _, ref := range a.index.overrides {
		overrides = append(overrides, ref.override)
	}
	return overrides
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

// ActivateOverride publishes an operator hold. It applies to new revisions of
// the named trace whose commit time falls inside the override's half-open
// window. Existing decisions are left untouched.
func (a *Archive) ActivateOverride(override sample.Override) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return 0, err
	}
	record := a.newRecord(OverrideRecord)
	copy := override
	record.Override = &copy
	err := a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, err
	}
	return record.Generation, err
}

func (a *Archive) Seal(id string) (assemble.Revision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return assemble.Revision{}, err
	}
	ref, ok := at(a.index.traces[id], a.index.generation)
	if !ok {
		return assemble.Revision{}, ErrNotFound
	}
	stored, err := a.readTrace(ref)
	if err != nil {
		return assemble.Revision{}, err
	}
	if stored.Revision.State == assemble.Sealed {
		return stored.Revision, nil
	}
	record := a.newRecord(SealRecord)
	next, err := assemble.Seal(stored.Revision, record.Generation)
	if err != nil {
		return assemble.Revision{}, err
	}
	record.Traces = []StoredTrace{{
		Revision: next, Keep: stored.Keep, OverrideVersion: stored.OverrideVersion,
	}}
	err = a.append(record, map[string]sampleDecision{id: ref.decision})
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return assemble.Revision{}, err
	}
	return next, err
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
