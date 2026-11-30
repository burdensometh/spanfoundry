package store

import (
	"errors"
	"fmt"

	"spanfoundry/assemble"
)

// readStoredTrace returns the raw stored revision at ref, which may itself be
// a delta frame.
func (a *Archive) readStoredTrace(ref traceRef) (StoredTrace, error) {
	r, err := a.readRecord(ref.pos)
	if err != nil {
		return StoredTrace{}, err
	}
	if ref.ordinal >= len(r.Traces) || r.Generation != ref.generation {
		return StoredTrace{}, errors.New("trace index no longer matches frame")
	}
	return r.Traces[ref.ordinal], nil
}

// revisionChain walks the base links of a trace revision back to its nearest
// full snapshot, returning revisions oldest first. The traceRef slice is
// ordered by generation.
func (a *Archive) revisionChain(id string, head traceRef) ([]assemble.Revision, error) {
	refs := a.index.traces[id]
	cursor, ok := at(refs, head.generation)
	if !ok {
		return nil, ErrNotFound
	}
	chain := make([]assemble.Revision, 0, 4)
	for {
		stored, err := a.readStoredTrace(cursor)
		if err != nil {
			return nil, err
		}
		chain = append(chain, stored.Revision)
		if !stored.Revision.IsDelta() {
			break
		}
		base, found := at(refs, stored.Revision.BaseGeneration)
		if !found || base.generation != stored.Revision.BaseGeneration ||
			base.generation >= cursor.generation {
			return nil, fmt.Errorf("trace %s: missing base revision %d", id, stored.Revision.BaseGeneration)
		}
		cursor = base
	}
	slicesReverse(chain)
	return chain, nil
}

// slicesReverse reverses a revision slice without depending on a newer
// slices helper than the module's Go 1.23 baseline.
func slicesReverse(chain []assemble.Revision) {
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
}

// materializeRevision reads every frame in a revision's base chain and
// rebuilds the complete member set that the v1 query layer expects.
func (a *Archive) materializeRevision(id string, head traceRef) (assemble.Revision, error) {
	chain, err := a.revisionChain(id, head)
	if err != nil {
		return assemble.Revision{}, err
	}
	return assemble.Materialize(chain...)
}

// readTrace returns the fully materialized trace revision at ref.
func (a *Archive) readTrace(ref traceRef) (StoredTrace, error) {
	stored, err := a.readStoredTrace(ref)
	if err != nil {
		return StoredTrace{}, err
	}
	if !stored.Revision.IsDelta() {
		return stored, nil
	}
	full, err := a.materializeRevision(stored.Revision.TraceID, ref)
	if err != nil {
		return StoredTrace{}, err
	}
	stored.Revision = full
	return stored, nil
}
