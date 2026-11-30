package query

import (
	"spanfoundry/assemble"
	"spanfoundry/store"
)

// OriginRequest selects the provenance of one trace at a fixed cut.
type OriginRequest struct {
	ID         string
	Generation uint64
}

// OriginView is the provenance page for one trace revision.
type OriginView struct {
	TraceID    string             `json:"traceId"`
	Generation uint64             `json:"viewGeneration"`
	Origins    []store.SpanOrigin `json:"origins"`
}

// Origins returns the first intake batch that contributed each member
// visible at the requested generation. Members arrive with their own
// provenance; a late parent is credited only once its revision includes it.
func (s *Service) Origins(request OriginRequest) (OriginView, error) {
	if !assemble.ValidID(request.ID, 16) {
		return OriginView{}, ErrInvalid
	}
	snapshot, err := s.archive.Snapshot(request.Generation)
	if err != nil {
		return OriginView{}, err
	}
	trace, err := snapshot.Read(request.ID)
	if err != nil {
		return OriginView{}, err
	}
	return OriginView{
		TraceID: request.ID, Generation: snapshot.Generation, Origins: trace.Origins,
	}, nil
}
