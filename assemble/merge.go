package assemble

import (
	"errors"
	"fmt"
	"slices"
)

var ErrSealed = errors.New("trace is sealed")

type Change struct {
	Revision Revision
	Graph    *Graph
	Added    int
	Repeated int
	// NewSpans holds the spans first seen in this revision, in SpanOrder,
	// which is exactly the payload of a delta frame.
	NewSpans []Span
}

func Merge(previous Revision, traceID string, arrivals []Span, generation uint64) (Change, error) {
	if generation <= previous.Generation || len(arrivals) == 0 {
		return Change{}, errors.New("expected a later generation and nonempty trace input")
	}
	if previous.TraceID != "" && previous.TraceID != traceID {
		return Change{}, errors.New("previous revision belongs to another trace")
	}
	union := make(map[string]Span, len(previous.Members)+len(arrivals))
	previousMembers := make(map[string]struct{}, len(previous.Members))
	for _, span := range previous.Members {
		union[span.ID] = span
		previousMembers[span.ID] = struct{}{}
	}
	added, repeated := 0, 0
	for _, span := range arrivals {
		if span.TraceID != traceID {
			return Change{}, errors.New("arrival belongs to another trace")
		}
		if old, exists := union[span.ID]; exists {
			if !old.Equal(span) {
				return Change{}, fmt.Errorf("%w: %s", ErrConflict, span.ID)
			}
			repeated++
			continue
		}
		if previous.State == Sealed {
			return Change{}, ErrSealed
		}
		union[span.ID] = span
		added++
	}
	if added == 0 {
		return Change{Revision: previous, Repeated: repeated}, nil
	}

	next := Revision{TraceID: traceID, Generation: generation}
	next.Members = make([]Span, 0, len(union))
	newSpans := make([]Span, 0, added)
	for _, span := range union {
		next.Members = append(next.Members, span.Clone())
		if _, existed := previousMembers[span.ID]; !existed {
			newSpans = append(newSpans, span.Clone())
		}
	}
	slices.SortFunc(next.Members, SpanOrder)
	slices.SortFunc(newSpans, SpanOrder)
	graph, err := Build(next)
	if err != nil {
		return Change{}, err
	}
	next.State = graph.State()
	return Change{
		Revision: next, Graph: graph, Added: added, Repeated: repeated, NewSpans: newSpans,
	}, nil
}

func Seal(previous Revision, generation uint64) (Revision, error) {
	if previous.TraceID == "" || previous.State == Sealed || generation <= previous.Generation {
		return Revision{}, errors.New("trace cannot be sealed at the requested generation")
	}
	next := previous.Clone()
	next.Generation = generation
	next.State = Sealed
	return next, nil
}
