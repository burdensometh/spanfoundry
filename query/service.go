package query

import (
	"context"
	"errors"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/sample"
	"spanfoundry/store"
)

const MaxList = 1000

type Service struct {
	archive *store.Archive
}

func New(archive *store.Archive) *Service {
	return &Service{archive: archive}
}

type TraceView struct {
	TraceID    string             `json:"traceId"`
	Revision   uint64             `json:"revision"`
	Generation uint64             `json:"viewGeneration"`
	State      assemble.State     `json:"state"`
	Decision   sample.Decision    `json:"decision"`
	Summary    assemble.Summary   `json:"summary"`
	Projection Projection         `json:"graph"`
	Path       Path               `json:"criticalPath"`
	Ancestry   *Chain             `json:"ancestry,omitempty"`
	Origins    []store.SpanOrigin `json:"origins"`
}

type TraceRequest struct {
	ID           string
	Generation   uint64
	Service      string
	AncestrySpan string
}

func (s *Service) Trace(request TraceRequest) (TraceView, error) {
	if !assemble.ValidID(request.ID, 16) ||
		(request.Service != "" && !assemble.ValidLabel(request.Service)) ||
		(request.AncestrySpan != "" && !assemble.ValidID(request.AncestrySpan, 8)) {
		return TraceView{}, ErrInvalid
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return TraceView{}, err
	}
	trace, err := snapshot.Read(request.ID)
	if err != nil {
		return TraceView{}, err
	}
	graph, err := assemble.Build(trace.Revision)
	if err != nil {
		return TraceView{}, err
	}
	projection := Project(trace.Revision, graph, request.Service)
	result := TraceView{
		TraceID: request.ID, Revision: trace.Revision.Generation, Generation: snapshot.Generation,
		State: trace.Revision.State, Decision: trace.Decision, Summary: graph.Summary(),
		Projection: projection, Path: Critical(graph),
		Origins: visibleOrigins(trace.Origins, projection),
	}
	if request.AncestrySpan != "" {
		ancestors, err := Ancestors(graph, request.AncestrySpan)
		if err != nil {
			return TraceView{}, errors.Join(store.ErrNotFound, err)
		}
		result.Ancestry = &ancestors
	}
	return result, nil
}

var ErrInvalid = errors.New("invalid query")

// visibleOrigins keeps provenance only for the members a projection shows.
// An unfiltered projection already contains every visible member.
func visibleOrigins(origins []store.SpanOrigin, projection Projection) []store.SpanOrigin {
	result := make([]store.SpanOrigin, 0, len(projection.Members))
	if len(origins) == len(projection.Members) {
		return append(result, origins...)
	}
	visible := make(map[string]bool, len(projection.Members))
	for _, member := range projection.Members {
		visible[member.ID] = true
	}
	for _, origin := range origins {
		if visible[origin.SpanID] {
			result = append(result, origin)
		}
	}
	return result
}

type Window struct {
	From  *int64 `json:"from,omitempty"`
	Until *int64 `json:"until,omitempty"`
}

func (w Window) Validate() error {
	if (w.From != nil && *w.From < 0) || (w.Until != nil && *w.Until < 0) ||
		(w.From != nil && w.Until != nil && *w.Until <= *w.From) {
		return ErrInvalid
	}
	return nil
}

// Contains applies to the earliest member start of a trace.
func (w Window) Contains(start int64) bool {
	return (w.From == nil || start >= *w.From) && (w.Until == nil || start < *w.Until)
}

type ListRequest struct {
	Generation uint64
	Window     Window
	After      string
	Service    string
	Limit      int
	KeptOnly   bool
}

type TraceSummary struct {
	ID       string           `json:"traceId"`
	Revision uint64           `json:"revision"`
	State    assemble.State   `json:"state"`
	Keep     bool             `json:"keep"`
	Summary  assemble.Summary `json:"summary"`
}

type ListView struct {
	Generation uint64          `json:"viewGeneration"`
	Items      []TraceSummary  `json:"items"`
	Next       string          `json:"next,omitempty"`
	Read       store.ReadStats `json:"read"`
}

func (s *Service) List(request ListRequest) (ListView, error) {
	return s.ListContext(context.Background(), request)
}

func (s *Service) ListContext(ctx context.Context, request ListRequest) (ListView, error) {
	if request.Limit < 1 || request.Limit > MaxList ||
		(request.After != "" && !assemble.ValidID(request.After, 16)) ||
		(request.Service != "" && !assemble.ValidLabel(request.Service)) {
		return ListView{}, ErrInvalid
	}
	if err := request.Window.Validate(); err != nil {
		return ListView{}, err
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return ListView{}, err
	}
	result := ListView{Generation: snapshot.Generation, Items: make([]TraceSummary, 0, request.Limit)}
	var invalid error
	stats, err := snapshot.ScanContext(ctx, request.After, func(trace store.Trace) bool {
		if (request.KeptOnly && !trace.Keep) || !request.Window.Contains(trace.Revision.Members[0].Start) {
			return true
		}
		graph, err := assemble.Build(trace.Revision)
		if err != nil {
			invalid = err
			return false
		}
		info := graph.Summary()
		if request.Service != "" && !slices.Contains(info.Services, request.Service) {
			return true
		}
		if len(result.Items) == request.Limit {
			result.Next = result.Items[len(result.Items)-1].ID
			return false
		}
		result.Items = append(result.Items, TraceSummary{
			ID: trace.Revision.TraceID, Revision: trace.Revision.Generation,
			State: trace.Revision.State, Keep: trace.Keep, Summary: info,
		})
		return true
	})
	result.Read = stats
	return result, errors.Join(err, invalid)
}
