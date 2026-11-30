package query

import (
	"context"
	"errors"
	"slices"
	"sync"

	"spanfoundry/assemble"
	"spanfoundry/sample"
	"spanfoundry/store"
)

const MaxList = 1000

// maxMemoTraces bounds how many traces keep a reusable selection. Each entry is
// proportional to the trace size, so an unbounded cache would grow with every
// distinct trace a collector ever serves. When the bound is reached the least
// recently used trace is dropped; the next query for it simply recomputes from
// scratch, which is always correct.
const maxMemoTraces = 256

type Service struct {
	archive *store.Archive

	// memo caches the critical-path selection for each trace's newest
	// revision. A high-fan-out trace that receives a few late spans can seed
	// the next computation from the previous selection: every unaffected
	// branch still matches its recorded facts and is reused, so only the path
	// the late span actually touches is recomputed.
	//
	// Seeding is safe regardless of the earlier revision because a mismatch in
	// any recorded fact forces recomputation and a reused suffix can only be
	// accepted when its own facts still hold. A pinned historical generation
	// never consults this cache, so old-cut answers stay independent of newer
	// revisions and of query order.
	memoMu sync.Mutex
	memo   map[string]memoEntry
	clock  uint64
}

type memoEntry struct {
	memo *PathMemo
	used uint64
}

func New(archive *store.Archive) *Service {
	return &Service{archive: archive, memo: make(map[string]memoEntry)}
}

// pathFor returns the critical path for graph when the request targets the
// latest view generation. It seeds from the memo built for that trace,
// recomputing only the suffixes a merge disturbed. A pinned historical
// generation is computed from scratch, which keeps old-cut answers independent
// of newer revisions and of the order in which they are queried.
func (s *Service) pathFor(traceID string, latest bool, graph *assemble.Graph) Path {
	if !latest {
		path, _ := CriticalPathWith(graph, nil)
		return path
	}
	s.memoMu.Lock()
	entry := s.memo[traceID]
	path, memo := CriticalPathWith(graph, entry.memo)
	s.clock++
	s.memo[traceID] = memoEntry{memo: memo, used: s.clock}
	if len(s.memo) > maxMemoTraces {
		s.evictOldest()
	}
	s.memoMu.Unlock()
	return path
}

// evictOldest drops the least recently used trace so the cache stays bounded.
// Callers must hold memoMu.
func (s *Service) evictOldest() {
	oldestID := ""
	var oldest uint64
	for id, entry := range s.memo {
		if oldestID == "" || entry.used < oldest {
			oldestID, oldest = id, entry.used
		}
	}
	if oldestID != "" {
		delete(s.memo, oldestID)
	}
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
	newest, err := s.archive.Generation()
	if err != nil {
		return TraceView{}, err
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
	// Only a request that resolves to the archive's newest cut may consult
	// the mutable memo. An explicit pin of an older generation is treated as
	// historical even when no later data touches this trace, so its answer
	// cannot depend on newer revisions or on the order queries arrived in.
	latest := request.Generation == 0 || request.Generation == newest
	result := TraceView{
		TraceID: request.ID, Revision: trace.Revision.Generation, Generation: snapshot.Generation,
		State: trace.Revision.State, Decision: trace.Decision, Summary: graph.Summary(),
		Projection: Project(trace.Revision, graph, request.Service),
		Path:       s.pathFor(request.ID, latest, graph),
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
