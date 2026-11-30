package store

import (
	"errors"
	"fmt"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

var ErrStaleSequence = errors.New("batch sequence precedes the contiguous source cursor")

// Accept enforces per-source contiguous publishing. A batch at the source
// cursor publishes immediately; a batch beyond the cursor enters the
// source pending area until the hole closes. Overflow rejects only the
// affected source, and identical resends never take a second slot.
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
	// An equal-content resend of an already handled sequence is
	// idempotent: it reports the existing position without another slot.
	// A different payload at the same sequence remains a hard conflict.
	if receipt, repeated, err := a.duplicateReceipt(batch); err != nil {
		return receipt, err
	} else if repeated {
		return receipt, nil
	}
	if err := a.checkBatchKey(batch); err != nil {
		return intake.Receipt{}, err
	}
	cursor := a.index.nextSequence(batch.Source)
	switch {
	case batch.Sequence > cursor:
		return a.acceptHold(batch)
	case batch.Sequence < cursor:
		// An unseen sequence behind the cursor can never be ordered in;
		// equal-content resends were already handled above.
		return intake.Receipt{}, ErrStaleSequence
	}
	receipt, err := a.publishBatch(batch)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return intake.Receipt{}, err
	}
	if drainErr := a.drainHolds(batch.Source, &receipt); drainErr != nil {
		return receipt, drainErr
	}
	return receipt, err
}

// duplicateReceipt answers equal-content resends. Published sequences
// return their original generation; held sequences return the hold frame
// so clients can retry safely after an interrupted response.
func (a *Archive) duplicateReceipt(batch intake.Batch) (intake.Receipt, bool, error) {
	hash, err := batch.Fingerprint()
	if err != nil {
		return intake.Receipt{}, false, err
	}
	old, exists := a.index.sourceHashes[sourceKey{source: batch.Source, sequence: batch.Sequence}]
	if !exists || old != hash {
		return intake.Receipt{}, false, nil
	}
	for _, ref := range a.index.sourceRecords[batch.Source] {
		if ref.sequence == batch.Sequence {
			return intake.Receipt{
				Source: batch.Source, Sequence: batch.Sequence, Generation: ref.generation,
				Repeated: len(batch.Spans), NextSequence: a.index.nextSequence(batch.Source),
			}, true, nil
		}
	}
	for _, ref := range a.index.holds[batch.Source] {
		if ref.sequence == batch.Sequence {
			return intake.Receipt{
				Source: batch.Source, Sequence: batch.Sequence, Generation: ref.generation,
				Repeated: len(batch.Spans), Held: true, NextSequence: a.index.nextSequence(batch.Source),
			}, true, nil
		}
	}
	return intake.Receipt{}, false, nil
}

func (a *Archive) acceptHold(batch intake.Batch) (intake.Receipt, error) {
	if a.index.heldCount(batch.Source) >= a.index.pendingLimit {
		return intake.Receipt{}, ErrPendingOverflow
	}
	record := a.newRecord(HoldRecord)
	record.Batch = &batch
	if err := a.append(record, nil); err != nil {
		if errors.Is(err, ErrAlreadyCommitted) {
			return intake.Receipt{
				Source: batch.Source, Sequence: batch.Sequence, Generation: record.Generation,
				Repeated: len(batch.Spans), Held: true, NextSequence: a.index.nextSequence(batch.Source),
			}, err
		}
		return intake.Receipt{}, err
	}
	return intake.Receipt{
		Source: batch.Source, Sequence: batch.Sequence, Generation: record.Generation,
		Held: true, NextSequence: a.index.nextSequence(batch.Source),
	}, nil
}

// publishBatch merges one batch at the contiguous cursor into the graph
// and appends a normal batch frame with its sampling decisions.
func (a *Archive) publishBatch(batch intake.Batch) (intake.Receipt, error) {
	record := a.newRecord(BatchRecord)
	record.Batch = &batch
	receipt, decisions, err := a.mergeBatch(&record)
	if err != nil {
		return intake.Receipt{}, err
	}
	receipt.NextSequence = a.index.nextSequence(batch.Source)
	err = a.append(record, decisions)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return intake.Receipt{}, err
	}
	receipt.NextSequence = a.index.nextSequence(batch.Source)
	return receipt, err
}

// drainHolds publishes every held batch whose hole just closed, in
// sequence order. Each release is its own durable generation, so a crash
// mid-drain resumes from the surviving holds on reopen.
func (a *Archive) drainHolds(source string, receipt *intake.Receipt) error {
	for {
		held := a.index.holds[source]
		if len(held) == 0 || held[0].sequence != a.index.nextSequence(source) {
			return nil
		}
		record, err := a.readRecord(held[0].pos)
		if err != nil {
			return err
		}
		released, publishErr := a.publishBatch(record.Batch.Clone())
		if publishErr != nil && !errors.Is(publishErr, ErrAlreadyCommitted) {
			return publishErr
		}
		*receipt = released
		if publishErr != nil {
			return publishErr
		}
	}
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
	record.Traces = []StoredTrace{{Revision: next, Keep: stored.Keep}}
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
