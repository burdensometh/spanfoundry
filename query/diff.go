package query

import (
	"errors"
	"slices"

	"spanfoundry/assemble"
	"spanfoundry/store"
)

type DiffRequest struct {
	ID      string
	From    uint64
	Through uint64
}

type EdgeChange struct {
	Child           string `json:"child"`
	Parent          string `json:"parent"`
	PreviousPresent bool   `json:"previousPresent"`
	Present         bool   `json:"present"`
}

type Difference struct {
	TraceID          string         `json:"traceId"`
	FromView         uint64         `json:"fromView"`
	ThroughView      uint64         `json:"throughView"`
	PreviousRevision uint64         `json:"previousRevision,omitempty"`
	Revision         uint64         `json:"revision"`
	PreviousState    assemble.State `json:"previousState,omitempty"`
	State            assemble.State `json:"state"`
	Added            []string       `json:"added"`
	Removed          []string       `json:"removed"`
	Changed          []string       `json:"changed"`
	Resolved         []EdgeChange   `json:"resolvedEdges"`
	PreviousKeep     *bool          `json:"previousKeep,omitempty"`
	Keep             bool           `json:"keep"`
}

func (s *Service) Diff(request DiffRequest) (Difference, error) {
	if !assemble.ValidID(request.ID, 16) || (request.Through != 0 && request.From > request.Through) {
		return Difference{}, ErrInvalid
	}
	latest, err := s.archive.Snapshot(request.Through)
	if err != nil {
		return Difference{}, err
	}
	if request.From > latest.Generation {
		return Difference{}, ErrInvalid
	}
	earlier, err := s.archive.SnapshotAt(request.From)
	if err != nil {
		return Difference{}, err
	}
	current, err := latest.Read(request.ID)
	if err != nil {
		return Difference{}, err
	}
	previous, err := earlier.Read(request.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return Difference{}, err
	}
	return diffTrace(request.ID, earlier.Generation, latest.Generation, previous, current), nil
}

func diffTrace(id string, from, through uint64, previous, current store.Trace) Difference {
	result := Difference{
		TraceID: id, FromView: from, ThroughView: through, PreviousRevision: previous.Revision.Generation,
		Revision: current.Revision.Generation, PreviousState: previous.Revision.State,
		State: current.Revision.State, Keep: current.Keep,
		Added: []string{}, Removed: []string{}, Changed: []string{}, Resolved: []EdgeChange{},
	}
	if previous.Revision.TraceID != "" {
		result.PreviousKeep = &previous.Keep
	}
	if previous.Revision.Generation == current.Revision.Generation {
		return result
	}
	old := spanMap(previous.Revision.Members)
	next := spanMap(current.Revision.Members)
	for _, member := range current.Revision.Members {
		before, existed := old[member.ID]
		if !existed {
			result.Added = append(result.Added, member.ID)
			continue
		}
		if !before.Equal(member) {
			result.Changed = append(result.Changed, member.ID)
		}
		if parent := member.Parent(); parent != "" && before.Parent() == parent {
			_, wasPresent := old[parent]
			_, isPresent := next[parent]
			if wasPresent != isPresent {
				result.Resolved = append(result.Resolved, EdgeChange{
					Child: member.ID, Parent: parent, PreviousPresent: wasPresent, Present: isPresent,
				})
			}
		}
	}
	for id := range old {
		if _, ok := next[id]; !ok {
			result.Removed = append(result.Removed, id)
		}
	}
	slices.Sort(result.Added)
	slices.Sort(result.Changed)
	slices.Sort(result.Removed)
	return result
}

func spanMap(members []assemble.Span) map[string]assemble.Span {
	index := make(map[string]assemble.Span, len(members))
	for _, span := range members {
		index[span.ID] = span
	}
	return index
}
