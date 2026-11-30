package store

import (
	"errors"
	"slices"

	"spanfoundry/intake"
)

const MaxSourcePage = 1000

type SourceRequest struct {
	Source string
	After  uint64
	Limit  int
}

type SourceBatch struct {
	Generation  uint64         `json:"generation"`
	Sequence    uint64         `json:"sequence"`
	SpanCount   int            `json:"spans"`
	Published   int            `json:"publishedRevisions"`
	CommittedAt int64          `json:"committedUnixNano"`
	Location    RecordLocation `json:"location"`
}

type SourceHistory struct {
	Source     string                `json:"source"`
	Generation uint64                `json:"viewGeneration"`
	Progress   intake.SourceProgress `json:"progress"`
	Batches    []SourceBatch         `json:"batches"`
	Next       uint64                `json:"next,omitempty"`
}

type sourceRef struct {
	generation uint64
	sequence   uint64
}

func (s Snapshot) SourceHistory(request SourceRequest) (SourceHistory, error) {
	if request.Limit <= 0 || request.Limit > MaxSourcePage || request.After > s.Generation {
		return SourceHistory{}, errors.New("invalid source history page")
	}
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return SourceHistory{}, ErrClosed
	}
	refs := a.index.sourceRecords[request.Source]
	stop := firstSourceAfter(refs, s.Generation)
	if stop == 0 {
		return SourceHistory{}, ErrNotFound
	}
	result := SourceHistory{
		Source: request.Source, Generation: s.Generation,
		Progress: intake.SourceProgress{Source: request.Source, Batches: uint64(stop)},
		Batches:  make([]SourceBatch, 0, request.Limit),
	}
	// The endpoint reports the highest observed sequence. Commit order
	// remains authoritative when a source arrives out of order.
	for _, ref := range refs[:stop] {
		result.Progress.Highest = max(result.Progress.Highest, ref.sequence)
	}
	first := firstSourceAfter(refs[:stop], request.After)
	end := min(stop, first+request.Limit)
	for _, ref := range refs[first:end] {
		entry, err := a.sourceBatch(ref, request.Source)
		if err != nil {
			return SourceHistory{}, err
		}
		result.Batches = append(result.Batches, entry)
	}
	if end < stop {
		result.Next = refs[end-1].generation
	}
	return result, nil
}

func firstSourceAfter(refs []sourceRef, generation uint64) int {
	index, _ := slices.BinarySearchFunc(refs, generation, func(ref sourceRef, cut uint64) int {
		if ref.generation <= cut {
			return -1
		}
		return 1
	})
	return index
}

func (a *Archive) sourceBatch(ref sourceRef, source string) (SourceBatch, error) {
	pos := a.index.records[ref.generation-1]
	record, err := a.readRecord(pos)
	if err != nil {
		return SourceBatch{}, err
	}
	if record.Batch == nil || record.Batch.Source != source || record.Batch.Sequence != ref.sequence {
		return SourceBatch{}, errors.New("source position differs from its archive frame")
	}
	return SourceBatch{
		Generation: ref.generation, Sequence: ref.sequence, SpanCount: len(record.Batch.Spans),
		Published: len(record.Traces), CommittedAt: record.CommittedAt,
		Location: RecordLocation{File: segmentName(pos.Segment+1, a.format), Offset: pos.Offset, Size: pos.Size},
	}, nil
}
