package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

type Trace struct {
	StoredTrace
	Decision sampleDecision `json:"decision"`
}

type Snapshot struct {
	archive    *Archive
	Generation uint64
}

type ReadStats struct {
	Frames int   `json:"frames"`
	Bytes  int64 `json:"bytes"`
	// Skipped counts visible traces whose indexed metadata excluded them from
	// the scan. Their frames were not opened.
	Skipped int `json:"skipped"`
}

// ObservedReads reports the number of frame bodies and total bytes decoded by
// any archive read in this process since the last reset, including reopen-time
// verification. Tests use it to confirm ReadStats against real decodes; it is
// a process-wide counter, not per-archive.
type ObservedReads struct {
	Frames int
	Bytes  int64
}

func ObserveReads() ObservedReads {
	return ObservedReads{Frames: int(observedFrames.Load()), Bytes: observedBytes.Load()}
}

func ResetObservedReads() {
	observedFrames.Store(0)
	observedBytes.Store(0)
}

// TraceFilter narrows a scan using metadata captured with each committed
// revision, so excluded frames need not be read. A zero filter matches every
// visible trace. From and Until form the same half-open window over the
// earliest member start that query.Window applies.
type TraceFilter struct {
	From     *int64
	Until    *int64
	KeepOnly bool
}

func (f TraceFilter) match(ref traceRef) bool {
	if f.KeepOnly && !ref.decision.Keep {
		return false
	}
	if f.From != nil && ref.start < *f.From {
		return false
	}
	if f.Until != nil && ref.start >= *f.Until {
		return false
	}
	return true
}

type RecordLocation struct {
	File   string `json:"file"`
	Offset int64  `json:"offset"`
	Size   int64  `json:"bytes"`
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
	return Trace{StoredTrace: stored, Decision: ref.decision}, err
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
// records. A frame shared by several traces can be read more than once.
func (s Snapshot) Scan(after string, visit func(Trace) bool) (ReadStats, error) {
	return s.ScanContext(context.Background(), after, visit)
}

// ScanContext checks cancellation before opening a frame and between reads.
// A visitor receives complete records only, even on interrupted scans.
func (s Snapshot) ScanContext(ctx context.Context, after string, visit func(Trace) bool) (ReadStats, error) {
	return s.ScanFilter(ctx, after, TraceFilter{}, visit)
}

// ScanFilter is ScanContext with an indexed prefilter. It consults metadata
// captured when each revision committed and opens a frame only when the
// visible revision can match, so the frame counter and byte total reflect
// frames actually decoded. Excluded traces are counted in Skipped. Ordering,
// cursor behaviour, and the visible cut are identical to ScanContext.
func (s Snapshot) ScanFilter(ctx context.Context, after string, filter TraceFilter, visit func(Trace) bool) (ReadStats, error) {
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
		ref, ok, err := s.lookupRef(id)
		if err != nil {
			return stats, err
		}
		if !ok {
			return stats, ErrNotFound
		}
		if !filter.match(ref) {
			stats.Skipped++
			continue
		}
		trace, err := s.readRef(ref)
		if err != nil {
			return stats, err
		}
		stats.Frames++
		stats.Bytes += ref.pos.Size
		if !visit(trace) {
			break
		}
	}
	return stats, nil
}

// lookupRef resolves the visible revision's position and metadata without
// opening the frame. readRef then decodes that same revision.
func (s Snapshot) lookupRef(id string) (traceRef, bool, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return traceRef{}, false, ErrClosed
	}
	ref, ok := at(a.index.traces[id], s.Generation)
	return ref, ok, nil
}

func (s Snapshot) readRef(ref traceRef) (Trace, error) {
	a := s.archive
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Trace{}, ErrClosed
	}
	trace, err := a.readTrace(ref)
	return Trace{StoredTrace: trace, Decision: ref.decision}, err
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
