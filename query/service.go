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
	TraceID    string           `json:"traceId"`
	Revision   uint64           `json:"revision"`
	Generation uint64           `json:"viewGeneration"`
	State      assemble.State   `json:"state"`
	Decision   sample.Decision  `json:"decision"`
	Summary    assemble.Summary `json:"summary"`
	Projection Projection       `json:"graph"`
	Path       Path             `json:"criticalPath"`
	Ancestry   *Chain           `json:"ancestry,omitempty"`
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
	result := TraceView{
		TraceID: request.ID, Revision: trace.Revision.Generation, Generation: snapshot.Generation,
		State: trace.Revision.State, Decision: trace.Decision, Summary: graph.Summary(),
		Projection: Project(trace.Revision, graph, request.Service), Path: Critical(graph),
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

// Contains applies to the earliest member start of a trace. List and the
// exporter apply the same bounds through store.TraceFilter, which prefilters
// on the earliest-start index before a frame is read.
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

// Scanned reports how many visible traces the cursor visited after the
// window, keep, and service prefilters. It is informational; Items and Next
// come from the same half-open window as an unfiltered scan.
func (v ListView) Scanned() int {
	return v.Read.Frames + v.Read.Skipped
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
	filter := store.TraceFilter{From: request.Window.From, Until: request.Window.Until, KeepOnly: request.KeptOnly}
	stats, err := snapshot.ScanFilter(ctx, request.After, filter, func(trace store.Trace) bool {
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
