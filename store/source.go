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

// Pending reports the current durable pending window of a source,
// including empty holes and held positions. A read-only reopen answers
// from the replayed hold frames, so positions survive restarts.
func (a *Archive) Pending(source string) (intake.PendingView, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return intake.PendingView{}, ErrClosed
	}
	if _, known := a.index.sources[source]; !known {
		return intake.PendingView{}, ErrNotFound
	}
	view := a.index.pendingView(source)
	return view, nil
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
	progress := intake.SourceProgress{Source: request.Source, Batches: uint64(stop)}
	// Published batches are append-ordered in sourceRecords. The
	// contiguous cursor and highest published sequence come only from
	// batches visible inside the requested cut.
	for _, ref := range refs[:stop] {
		progress.HighestSequence = max(progress.HighestSequence, ref.sequence)
	}
	// Holds beyond the cut can raise the observed highest sequence even
	// though they are not part of the published history.
	if current := a.index.sources[request.Source]; current.HighestSequence > progress.HighestSequence {
		progress.HighestSequence = current.HighestSequence
	}
	if len(refs[:stop]) > 0 {
		progress.NextSequence = refs[:stop][stop-1].sequence + 1
	}
	result := SourceHistory{
		Source: request.Source, Generation: s.Generation,
		Progress: progress, Batches: make([]SourceBatch, 0, request.Limit),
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
		return SourceBatch{}, errors.New("source position differs from its v1 frame")
	}
	return SourceBatch{
		Generation: ref.generation, Sequence: ref.sequence, SpanCount: len(record.Batch.Spans),
		Published: len(record.Traces), CommittedAt: record.CommittedAt,
		Location: RecordLocation{File: segmentName(pos.Segment + 1), Offset: pos.Offset, Size: pos.Size},
	}, nil
}
