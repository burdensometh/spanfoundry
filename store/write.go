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
	if _, switched := a.index.watermarks[page.Target]; switched {
		return 0, ErrWatermarkRequired
	}
	record := a.newRecord(DeliveryRecord)
	record.Delivery = &page
	err := a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, err
	}
	return record.Generation, err
}

// SwitchRequest carries the caller's original v1 query conditions. The
// collector converts the target's confirmed global cursor into per-segment
// positions at the fixed read; the caller does not supply positions.
type SwitchRequest struct {
	Target     string
	Generation uint64
	After      string
	Service    string
	Window     Window
}

// Switch converts a target's confirmed v1 cursor into a segment watermark.
// Repeating the switch with the same conditions returns the installed
// watermark without writing again, so a rerun after an interrupted conversion
// continues where the durable record left off. Conditions that disagree with
// the installed switch, or that the confirmed prefix does not reproduce,
// refuse the switch.
func (a *Archive) Switch(request SwitchRequest) (Watermark, uint64, bool, error) {
	if !assemble.ValidLabel(request.Target) || request.Generation == 0 ||
		(request.After != "" && !assemble.ValidID(request.After, 16)) ||
		(request.Service != "" && !assemble.ValidLabel(request.Service)) ||
		(request.Window.From != nil && *request.Window.From < 0) || (request.Window.Until != nil && *request.Window.Until < 0) ||
		(request.Window.From != nil && request.Window.Until != nil && *request.Window.Until <= *request.Window.From) {
		return Watermark{}, 0, false, ErrWatermarkMismatch
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return Watermark{}, 0, false, err
	}
	if request.Generation > a.index.generation {
		return Watermark{}, 0, false, ErrNotFound
	}
	if existing, ok := a.index.watermarks[request.Target]; ok {
		// The fixed read, filters and original cursor must be the ones the
		// installed switch converted. Segment positions may have advanced
		// since, which a rerun must not reset.
		if existing.Generation != request.Generation || existing.After != request.After ||
			existing.Service != request.Service || !samePoint(existing.From, request.Window.From) ||
			!samePoint(existing.Until, request.Window.Until) {
			return Watermark{}, 0, false, ErrWatermarkConflict
		}
		return existing.Clone(), a.index.generation, false, nil
	}
	checkpoint, ok := a.index.checkpoints[request.Target]
	if !ok {
		return Watermark{}, 0, false, fmt.Errorf("%w: target has no confirmed v1 page", ErrWatermarkMismatch)
	}
	candidate := Watermark{
		Target: request.Target, Generation: request.Generation, After: request.After,
		Service: request.Service, From: cloneInt64(request.Window.From), Until: cloneInt64(request.Window.Until),
		PrefixNext: checkpoint.Next, Next: checkpoint.Next,
	}
	candidate.Origin = OriginOf(candidate)
	watermark, err := a.deriveSwitch(candidate, a.index.legacyDeliveries(request.Target), checkpoint,
		func(id string, generation uint64) (int, bool) {
			return a.index.segmentOf(id, generation)
		})
	if err != nil {
		return Watermark{}, 0, false, err
	}
	record := a.newRecord(WatermarkRecord)
	record.Watermark = &watermark
	err = a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return Watermark{}, record.Generation, false, err
	}
	return watermark.Clone(), record.Generation, true, err
}

// Advance continues a switched target. The page must start exactly at the
// installed continuation position and deliver the traces the fixed read
// exposes after it in lexical order. The new position is committed with the
// delivery receipt so the two never diverge.
func (a *Archive) Advance(page Delivery) (uint64, Watermark, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return 0, Watermark{}, err
	}
	page = cloneDelivery(page)
	key := deliveryKey{target: page.Target, pageID: page.PageID}
	if i, ok := a.index.deliveryKeys[key]; ok {
		if sameDelivery(a.index.deliveries[i], page) {
			if watermark, exists := a.index.watermarks[page.Target]; exists {
				return a.index.generation, watermark.Clone(), nil
			}
		}
		return 0, Watermark{}, ErrDeliveryConflict
	}
	current, ok := a.index.watermarks[page.Target]
	if !ok {
		return 0, Watermark{}, ErrWatermarkRequired
	}
	if err := a.advanceContinuity(current, page); err != nil {
		return 0, Watermark{}, err
	}
	next, err := current.Advance(func(id string) (int, bool) {
		return a.index.segmentOf(id, page.Generation)
	}, page)
	if err != nil {
		return 0, Watermark{}, err
	}
	record := a.newRecord(DeliveryRecord)
	record.Delivery = &page
	record.Watermark = &next
	err = a.append(record, nil)
	if err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return 0, Watermark{}, err
	}
	return record.Generation, next.Clone(), err
}

// Watermark returns the installed segment watermark for a target.
func (a *Archive) Watermark(target string) (Watermark, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Watermark{}, false, ErrClosed
	}
	watermark, ok := a.index.watermarks[target]
	if !ok {
		return Watermark{}, false, nil
	}
	return watermark.Clone(), true, nil
}
