package store

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"spanfoundry/assemble"
)

type Trace struct {
	StoredTrace
	Decision sampleDecision `json:"decision"`
	Origins  []SpanOrigin   `json:"origins"`
}

type Snapshot struct {
	archive    *Archive
	Generation uint64
}

type ReadStats struct {
	Frames int   `json:"frames"`
	Bytes  int64 `json:"bytes"`
}

type RecordLocation struct {
	File   string `json:"file"`
	Offset int64  `json:"offset"`
	Size   int64  `json:"bytes"`
}

func (p position) location() RecordLocation {
	return RecordLocation{File: segmentName(p.Segment + 1), Offset: p.Offset, Size: p.Size}
}

func (a *Archive) Snapshot(generation uint64) (Snapshot, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Snapshot{}, ErrClosed
	}
	if generation > a.index.generation {
		return Snapshot{}, ErrNotFound
	}
	if generation == 0 {
		generation = a.index.generation
	}
	return Snapshot{archive: a, Generation: generation}, nil
}

// SnapshotAt is useful when zero is an explicit empty cut. It shares the
// same immutable record positions used by Snapshot.
func (a *Archive) SnapshotAt(generation uint64) (Snapshot, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Snapshot{}, ErrClosed
	}
	if generation > a.index.generation {
		return Snapshot{}, ErrNotFound
	}
	return Snapshot{archive: a, Generation: generation}, nil
}

func (a *Archive) readRecord(pos position) (Record, error) {
	part := a.segments[pos.Segment]
	record, bytes, err := readFrame(part.file, pos.Offset, part.size)
	if err != nil {
		return Record{}, err
	}
	if bytes != pos.Size {
		return Record{}, errors.New("frame changed in open archive")
	}
	return record, nil
}

func (a *Archive) readTrace(ref traceRef) (StoredTrace, error) {
	r, err := a.readRecord(ref.pos)
	if err != nil {
		return StoredTrace{}, err
	}
	if ref.ordinal >= len(r.Traces) || r.Generation != ref.generation {
		return StoredTrace{}, errors.New("trace index no longer matches frame")
	}
	return r.Traces[ref.ordinal], nil
}

// originsFor returns the batch provenance of the members visible in a
// revision, in member order. Spans that have not arrived by the revision are
// absent; a late parent appears only from the revision that includes it.
func (a *Archive) originsFor(id string, revision assemble.Revision) []SpanOrigin {
	members := a.index.origins[id]
	result := make([]SpanOrigin, 0, len(revision.Members))
	for _, span := range revision.Members {
		if origin, ok := members[span.ID]; ok {
			result = append(result, origin)
		}
	}
	return result
}

func (s Snapshot) Read(id string) (Trace, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Trace{}, ErrClosed
	}
	ref, ok := at(a.index.traces[id], s.Generation)
	if !ok {
		return Trace{}, ErrNotFound
	}
	stored, err := a.readTrace(ref)
	if err != nil {
		return Trace{}, err
	}
	return Trace{
		StoredTrace: stored, Decision: ref.decision,
		Origins: a.originsFor(id, stored.Revision),
	}, nil
}

func (s Snapshot) IDs(after string) ([]string, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return nil, ErrClosed
	}
	ids := make([]string, 0, len(a.index.traces))
	for id, refs := range a.index.traces {
		if id <= after || refs[0].generation > s.Generation {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

// Scan returns revisions in lexical trace order to the visitor. The budget
// belongs to frame reads. A visitor can end the scan without accessing later
// records. Frames with several traces can be read more than once.
func (s Snapshot) Scan(after string, visit func(Trace) bool) (ReadStats, error) {
	return s.ScanContext(context.Background(), after, visit)
}

// ScanContext checks cancellation before opening a frame and between reads.
// A visitor receives complete records only, even on interrupted scans.
func (s Snapshot) ScanContext(ctx context.Context, after string, visit func(Trace) bool) (ReadStats, error) {
	if err := ctx.Err(); err != nil {
		return ReadStats{}, err
	}
	if visit == nil {
		return ReadStats{}, errors.New("scan requires a visitor")
	}
	ids, err := s.IDs(after)
	if err != nil {
		return ReadStats{}, err
	}
	var stats ReadStats
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		trace, size, err := s.readForScan(id)
		if err != nil {
			return stats, err
		}
		stats.Frames++
		stats.Bytes += size
		if !visit(trace) {
			break
		}
	}
	return stats, nil
}

func (s Snapshot) readForScan(id string) (Trace, int64, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Trace{}, 0, ErrClosed
	}
	ref, ok := at(a.index.traces[id], s.Generation)
	if !ok {
		return Trace{}, 0, ErrNotFound
	}
	trace, err := a.readTrace(ref)
	return Trace{
		StoredTrace: trace, Decision: ref.decision,
		Origins: a.originsFor(id, trace.Revision),
	}, ref.pos.Size, err
}

func (a *Archive) Record(generation uint64) (Record, RecordLocation, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Record{}, RecordLocation{}, ErrClosed
	}
	if generation == 0 || generation > a.index.generation {
		return Record{}, RecordLocation{}, ErrNotFound
	}
	pos := a.index.records[generation-1]
	location := RecordLocation{File: segmentName(pos.Segment + 1), Offset: pos.Offset, Size: pos.Size}
	r, err := a.readRecord(pos)
	if err != nil {
		err = fmt.Errorf("%s at offset %d: %w", location.File, location.Offset, err)
	}
	return r, location, err
}
