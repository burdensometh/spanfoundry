package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"spanfoundry/assemble"
)

const MaxSegmentNumber = 99999999

var (
	// ErrWatermarkConflict reports that a target already carries a switch to a
	// different segment watermark. A target switches once; later deliveries
	// only advance the position the switch installed.
	ErrWatermarkConflict = errors.New("target already uses a different segment watermark")
	// ErrWatermarkGap reports a delivery that does not continue the installed
	// segment watermark. Deliveries after a switch follow the confirmed prefix
	// without skipping or replaying traces.
	ErrWatermarkGap = errors.New("delivery does not continue the confirmed segment watermark")
	// ErrWatermarkMismatch reports that the caller's original query conditions
	// do not describe the prefix a target already confirmed, or conditions that
	// disagree with the installed switch.
	ErrWatermarkMismatch = errors.New("query conditions do not match the confirmed delivery prefix")
	// ErrWatermarkRequired reports a plain delivery that would bypass an
	// installed segment watermark.
	ErrWatermarkRequired = errors.New("target advances through a segment watermark")
)

// SegmentWatermark is the confirmed delivery position inside one physical
// archive segment. Last is the highest confirmed trace identifier the segment
// holds for the target, and Count is how many confirmed traces the segment
// holds. A v1 cursor that stops in the middle of a segment records that
// confirmed position rather than the segment end.
type SegmentWatermark struct {
	Segment int    `json:"segment"`
	Last    string `json:"lastTraceId"`
	Count   int    `json:"confirmedTraces"`
}

// Watermark replaces v1's single global continuation cursor with one confirmed
// position per archive segment while preserving v1's lexical trace-order
// delivery. Generation pins the read cut the prefix was confirmed at; After,
// Service and the window are the caller's original query conditions; and
// PrefixNext is the global v1 position the switch converted. Next is the
// current continuation position, which always equals the highest confirmed
// trace identifier. Origin identifies the switch itself so a rerun after an
// interruption recognizes its own work.
type Watermark struct {
	Target     string             `json:"target"`
	Generation uint64             `json:"readGeneration"`
	After      string             `json:"after,omitempty"`
	Service    string             `json:"service,omitempty"`
	From       *int64             `json:"from,omitempty"`
	Until      *int64             `json:"until,omitempty"`
	PrefixNext string             `json:"confirmedNext"`
	Next       string             `json:"next"`
	Origin     string             `json:"origin"`
	Segments   []SegmentWatermark `json:"segments"`
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func samePoint(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// Clone detaches the segment list and window bounds from the receiver.
func (w Watermark) Clone() Watermark {
	w.Segments = slices.Clone(w.Segments)
	w.From = cloneInt64(w.From)
	w.Until = cloneInt64(w.Until)
	return w
}

func optionalInt(value *int64) string {
	if value == nil {
		return "-"
	}
	return strconv.FormatInt(*value, 10)
}

// OriginOf derives the deterministic identity of a conversion. Length
// prefixes keep adjacent fields unambiguous.
func OriginOf(w Watermark) string {
	hash := sha256.New()
	write := func(value string) {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write([]byte(value))
	}
	write("spanfoundry-segment-watermark-v1")
	write(w.Target)
	write(strconv.FormatUint(w.Generation, 10))
	write(w.After)
	write(w.Service)
	write(optionalInt(w.From))
	write(optionalInt(w.Until))
	write(w.PrefixNext)
	return hex.EncodeToString(hash.Sum(nil))
}

func (w Watermark) sameOriginFields(other Watermark) bool {
	return w.Target == other.Target && w.Generation == other.Generation && w.After == other.After &&
		w.Service == other.Service && samePoint(w.From, other.From) && samePoint(w.Until, other.Until) &&
		w.PrefixNext == other.PrefixNext
}

func (w Watermark) Validate() error {
	if !assemble.ValidLabel(w.Target) || w.Generation == 0 || !assemble.ValidID(w.Origin, 32) ||
		!assemble.ValidID(w.PrefixNext, 16) || !assemble.ValidID(w.Next, 16) ||
		(w.After != "" && !assemble.ValidID(w.After, 16)) ||
		(w.Service != "" && !assemble.ValidLabel(w.Service)) {
		return errors.New("invalid watermark header")
	}
	if (w.From != nil && *w.From < 0) || (w.Until != nil && *w.Until < 0) ||
		(w.From != nil && w.Until != nil && *w.Until <= *w.From) {
		return errors.New("invalid watermark window")
	}
	if w.Next < w.PrefixNext {
		return errors.New("watermark continuation precedes the confirmed position")
	}
	if len(w.Segments) == 0 {
		return errors.New("watermark requires a confirmed segment position")
	}
	previous := 0
	highest := ""
	for _, entry := range w.Segments {
		if entry.Segment <= previous || entry.Segment > MaxSegmentNumber ||
			entry.Count < 1 || !assemble.ValidID(entry.Last, 16) {
			return errors.New("invalid segment watermark")
		}
		if w.After != "" && entry.Last <= w.After {
			return errors.New("segment watermark precedes the original cursor")
		}
		if entry.Last > highest {
			highest = entry.Last
		}
		previous = entry.Segment
	}
	if w.Next != highest {
		return errors.New("watermark continuation differs from its segment positions")
	}
	if w.Origin != OriginOf(w) {
		return errors.New("watermark origin does not identify its conditions")
	}
	return nil
}

// Add records one confirmed trace at the segment that holds its delivered
// revision. Identifiers advance lexically, so a segment position only moves
// forward.
func (w Watermark) Add(segment int, id string) (Watermark, error) {
	if segment < 1 || segment > MaxSegmentNumber || !assemble.ValidID(id, 16) {
		return Watermark{}, errors.New("invalid confirmed trace position")
	}
	next := w.Clone()
	for i := range next.Segments {
		entry := &next.Segments[i]
		if entry.Segment == segment {
			if id <= entry.Last {
				return Watermark{}, ErrWatermarkGap
			}
			entry.Last = id
			entry.Count++
			return next, nil
		}
		if entry.Segment > segment {
			next.Segments = slices.Insert(next.Segments, i, SegmentWatermark{Segment: segment, Last: id, Count: 1})
			return next, nil
		}
	}
	next.Segments = append(next.Segments, SegmentWatermark{Segment: segment, Last: id, Count: 1})
	return next, nil
}

// Advance computes the watermark after a page is confirmed. segmentOf resolves
// the archive segment that holds the delivered revision of a trace at the
// page's read generation.
func (w Watermark) Advance(segmentOf func(string) (int, bool), page Delivery) (Watermark, error) {
	if page.Target != w.Target || page.Generation != w.Generation {
		return Watermark{}, ErrWatermarkMismatch
	}
	if page.After != w.Next || len(page.TraceIDs) == 0 || page.TraceIDs[len(page.TraceIDs)-1] != page.Next ||
		page.Next <= w.Next {
		return Watermark{}, ErrWatermarkGap
	}
	next := w.Clone()
	for _, id := range page.TraceIDs {
		if id <= next.Next {
			return Watermark{}, ErrWatermarkGap
		}
		segment, ok := segmentOf(id)
		if !ok {
			return Watermark{}, fmt.Errorf("%w: unknown trace %s", ErrWatermarkGap, id)
		}
		advanced, err := next.Add(segment, id)
		if err != nil {
			return Watermark{}, err
		}
		next = advanced
	}
	next.Next = page.Next
	return next, nil
}

// sameWatermark compares every stored field.
func sameWatermark(a, b Watermark) bool {
	if !a.sameOriginFields(b) || a.Next != b.Next || a.Origin != b.Origin ||
		len(a.Segments) != len(b.Segments) {
		return false
	}
	for i := range a.Segments {
		if a.Segments[i] != b.Segments[i] {
			return false
		}
	}
	return true
}

// Window mirrors the query package's half-open bounds on the earliest member
// start without importing it.
type Window struct {
	From  *int64
	Until *int64
}

func (w Window) contains(start int64) bool {
	return (w.From == nil || start >= *w.From) && (w.Until == nil || start < *w.Until)
}

func hasService(revision assemble.Revision, service string) bool {
	if service == "" {
		return true
	}
	for _, member := range revision.Members {
		if member.Service == service {
			return true
		}
	}
	return false
}

// deliverable lists the kept trace identifiers after the cursor that an export
// page could carry at the fixed read, in lexical order. It mirrors the page
// builder's selection so a conversion verifies the confirmed prefix against the
// caller's original conditions rather than trusting the recorded receipts.
func (a *Archive) deliverable(generation uint64, after, service string, window Window) ([]string, error) {
	if generation == 0 || generation > a.index.generation {
		return nil, ErrNotFound
	}
	ids := make([]string, 0, len(a.index.traces))
	for id, refs := range a.index.traces {
		if id <= after || refs[0].generation > generation {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		ref, ok := at(a.index.traces[id], generation)
		if !ok || !ref.decision.Keep {
			continue
		}
		stored, err := a.readTrace(ref)
		if err != nil {
			return nil, err
		}
		if len(stored.Revision.Members) == 0 ||
			!window.contains(stored.Revision.Members[0].Start) ||
			!hasService(stored.Revision, service) {
			continue
		}
		result = append(result, id)
	}
	return result, nil
}

// verifyPrefix checks that the target's confirmed pages are exactly the prefix
// of the deliverable stream the caller's original conditions describe at the
// fixed read. This is what makes the conversion verifiable; a cursor confirmed
// under different filters refuses the switch.
func verifyPrefix(confirmed []string, candidates []string, checkpoint Delivery, generation uint64) error {
	if len(confirmed) == 0 || len(candidates) < len(confirmed) {
		return fmt.Errorf("%w: confirmed prefix is not a deliverable prefix", ErrWatermarkMismatch)
	}
	for i, id := range confirmed {
		if candidates[i] != id {
			return fmt.Errorf("%w: confirmed trace %s is not the %dth deliverable", ErrWatermarkMismatch, id, i+1)
		}
	}
	if checkpoint.Generation != generation || confirmed[len(confirmed)-1] != checkpoint.Next {
		return fmt.Errorf("%w: checkpoint does not end the confirmed prefix", ErrWatermarkMismatch)
	}
	return nil
}

// switchSegments walks confirmed identifiers into per-segment positions using
// the physical segment of each delivered revision.
func switchSegments(ids []string, generation uint64, segmentOf func(string, uint64) (int, bool)) ([]SegmentWatermark, error) {
	watermark := Watermark{Generation: generation}
	for _, id := range ids {
		segment, ok := segmentOf(id, generation)
		if !ok {
			return nil, fmt.Errorf("%w: trace %s is not visible at the fixed read", ErrWatermarkMismatch, id)
		}
		advanced, err := watermark.Add(segment, id)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrWatermarkMismatch, err)
		}
		watermark = advanced
	}
	return watermark.Segments, nil
}

// deriveSwitch reproduces the segment positions of the confirmed v1 prefix.
// The confirmed pages must form the leading slice of the stream the caller's
// original conditions deliver at the fixed read; deliveries are the target's
// confirmed pages in commit order and checkpoint is the latest of them.
func (a *Archive) deriveSwitch(w Watermark, deliveries []Delivery, checkpoint Delivery,
	segmentOf func(id string, generation uint64) (int, bool)) (Watermark, error) {
	if checkpoint.Target != w.Target || checkpoint.Generation != w.Generation ||
		checkpoint.Next != w.PrefixNext || w.Next != w.PrefixNext {
		return Watermark{}, fmt.Errorf("%w: checkpoint does not match the switch", ErrWatermarkMismatch)
	}
	if len(deliveries) == 0 {
		return Watermark{}, fmt.Errorf("%w: target has no confirmed prefix", ErrWatermarkMismatch)
	}
	cursor := w.After
	last := w.After
	confirmed := make([]string, 0)
	for _, page := range deliveries {
		if page.Target != w.Target || page.Generation != w.Generation || page.After != cursor {
			return Watermark{}, fmt.Errorf("%w: confirmed pages do not form one prefix", ErrWatermarkMismatch)
		}
		for _, id := range page.TraceIDs {
			if id <= last {
				return Watermark{}, fmt.Errorf("%w: confirmed traces are not in lexical order", ErrWatermarkMismatch)
			}
			confirmed = append(confirmed, id)
			last = id
		}
		cursor = page.Next
	}
	if cursor != w.PrefixNext {
		return Watermark{}, fmt.Errorf("%w: confirmed prefix ends at %s", ErrWatermarkMismatch, cursor)
	}
	candidates, err := a.deliverable(w.Generation, w.After, w.Service, Window{From: w.From, Until: w.Until})
	if err != nil {
		return Watermark{}, err
	}
	if err := verifyPrefix(confirmed, candidates, checkpoint, w.Generation); err != nil {
		return Watermark{}, err
	}
	segments, err := switchSegments(confirmed, w.Generation, segmentOf)
	if err != nil {
		return Watermark{}, err
	}
	expected := Watermark{
		Target: w.Target, Generation: w.Generation, After: w.After, Service: w.Service,
		From: cloneInt64(w.From), Until: cloneInt64(w.Until), PrefixNext: w.PrefixNext,
		Next: w.PrefixNext, Segments: segments,
	}
	expected.Origin = OriginOf(expected)
	return expected, nil
}

// advanceContinuity requires a page after a switch to carry the leading,
// consecutive traces the fixed read delivers after the current position. This
// keeps the post-switch order identical to v1: a page may be partial, but it
// may not skip a deliverable trace or repeat a confirmed one.
func (a *Archive) advanceContinuity(w Watermark, page Delivery) error {
	candidates, err := a.deliverable(page.Generation, w.Next, w.Service, Window{From: w.From, Until: w.Until})
	if err != nil {
		return err
	}
	if len(page.TraceIDs) == 0 || len(page.TraceIDs) > len(candidates) {
		return ErrWatermarkGap
	}
	for i, id := range page.TraceIDs {
		if candidates[i] != id {
			return ErrWatermarkGap
		}
	}
	return nil
}

// buildSwitch derives the watermark and, when candidate already carries
// positions, requires them to match. A fresh conversion passes no positions,
// while replay and audit must reproduce the stored record exactly.
func (a *Archive) buildSwitch(w Watermark, deliveries []Delivery, checkpoint Delivery,
	segmentOf func(id string, generation uint64) (int, bool)) (Watermark, error) {
	expected, err := a.deriveSwitch(w, deliveries, checkpoint, segmentOf)
	if err != nil {
		return Watermark{}, err
	}
	if len(w.Segments) > 0 && !sameWatermark(expected, w) {
		return Watermark{}, fmt.Errorf("%w: segment positions differ from the confirmed prefix", ErrWatermarkMismatch)
	}
	return expected, nil
}
