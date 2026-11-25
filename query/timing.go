package query

import (
	"cmp"
	"errors"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/store"
)

// Timing exposes the local evidence behind a span's exclusive elapsed time.
// Children on other clocks keep their causal links and local durations.
type Timing struct {
	TraceID       string        `json:"traceId"`
	Generation    uint64        `json:"viewGeneration"`
	Revision      uint64        `json:"revision"`
	SpanID        string        `json:"spanId"`
	Clock         string        `json:"clock"`
	Bounds        Interval      `json:"bounds"`
	Covered       int64         `json:"coveredNanos"`
	Exclusive     int64         `json:"exclusiveNanos"`
	PeakChildren  int           `json:"peakComparableChildren"`
	ParentMissing bool          `json:"parentMissing"`
	Children      []ChildTiming `json:"children"`
	Timeline      []TimingBand  `json:"timeline"`
}

type ChildRelation string

const (
	Overlapping ChildRelation = "overlapping"
	Disjoint    ChildRelation = "disjoint"
	Unaligned   ChildRelation = "unaligned-clock"
)

type ChildTiming struct {
	ID       string        `json:"spanId"`
	Clock    string        `json:"clock"`
	Duration int64         `json:"durationNanos"`
	Relation ChildRelation `json:"relation"`
	Overlap  *Interval     `json:"overlap,omitempty"`
}

type TimingBand struct {
	Interval
	Children int `json:"activeChildren"`
}

type TimingRequest struct {
	TraceID    string
	SpanID     string
	Generation uint64
}

func (s *Service) Timing(request TimingRequest) (Timing, error) {
	if !assemble.ValidID(request.TraceID, 16) || !assemble.ValidID(request.SpanID, 8) {
		return Timing{}, ErrInvalid
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return Timing{}, err
	}
	trace, err := snapshot.Read(request.TraceID)
	if err != nil {
		return Timing{}, err
	}
	graph, err := assemble.Build(trace.Revision)
	if err != nil {
		return Timing{}, err
	}
	span, found := graph.Span(request.SpanID)
	if !found {
		return Timing{}, errors.Join(store.ErrNotFound, errors.New("span is not in trace"))
	}
	view := timeSpan(graph, span)
	view.TraceID = request.TraceID
	view.Generation = snapshot.Generation
	view.Revision = trace.Revision.Generation
	return view, nil
}

type boundaryEvent struct {
	at     int64
	change int
}

func timeSpan(graph *assemble.Graph, span assemble.Span) Timing {
	result := Timing{
		SpanID: span.ID, Clock: span.Clock, Bounds: Interval{Start: span.Start, End: span.End},
		Children: make([]ChildTiming, 0), Timeline: make([]TimingBand, 0),
	}
	if p := span.Parent(); p != "" {
		_, ok := graph.Span(p)
		result.ParentMissing = !ok
	}
	children := graph.Children(span.ID)
	events := make([]boundaryEvent, 0, len(children)*2)
	for _, id := range children {
		child, _ := graph.Span(id)
		relation := ChildTiming{
			ID: id, Clock: child.Clock, Duration: child.Duration(), Relation: Disjoint,
		}
		if child.Clock != span.Clock {
			relation.Relation = Unaligned
		} else if window, ok := overlap(span, child); ok {
			relation.Relation = Overlapping
			relation.Overlap = &window
			events = append(events, boundaryEvent{at: window.Start, change: 1},
				boundaryEvent{at: window.End, change: -1})
		}
		result.Children = append(result.Children, relation)
	}
	result.buildTimeline(events)
	result.Exclusive = span.Duration() - result.Covered
	return result
}

func (result *Timing) buildTimeline(events []boundaryEvent) {
	slices.SortFunc(events, func(a, b boundaryEvent) int {
		return cmp.Compare(a.at, b.at)
	})
	var active int
	cursor := result.Bounds.Start
	for i := 0; i < len(events); {
		next := events[i].at
		result.appendBand(cursor, next, active)
		for i < len(events) && events[i].at == next {
			active += events[i].change
			i++
		}
		cursor = next
	}
	result.appendBand(cursor, result.Bounds.End, active)
}

func (result *Timing) appendBand(start, end int64, children int) {
	if start >= end {
		return
	}
	if children > 0 {
		result.Covered += end - start
		result.PeakChildren = max(result.PeakChildren, children)
	}
	if len(result.Timeline) > 0 {
		last := &result.Timeline[len(result.Timeline)-1]
		if last.End == start && last.Children == children {
			last.End = end
			return
		}
	}
	result.Timeline = append(result.Timeline, TimingBand{
		Interval: Interval{Start: start, End: end}, Children: children,
	})
}
