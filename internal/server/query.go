package server

import (
	"errors"
	"net/http"

	"spanfoundry/assemble"
	"spanfoundry/query"
	"spanfoundry/store"
)

func (a *API) trace(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "generation", "service", "ancestors")
	if err != nil {
		bad(w, err)
		return
	}
	generation, err := args.uint("generation", 0)
	if err != nil {
		bad(w, err)
		return
	}
	view, err := a.query.Trace(query.TraceRequest{
		ID: r.PathValue("id"), Generation: generation, Service: args.value("service"),
		AncestrySpan: args.value("ancestors"),
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, view)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "generation", "from", "until", "after", "service", "limit", "kept")
	if err != nil {
		bad(w, err)
		return
	}
	generation, generationErr := args.uint("generation", 0)
	limit, limitErr := args.uint("limit", 100)
	from, fromErr := args.integer("from")
	until, untilErr := args.integer("until")
	kept, keptErr := args.bool("kept")
	if err := errors.Join(generationErr, limitErr, fromErr, untilErr, keptErr); err != nil {
		bad(w, err)
		return
	}
	if limit > query.MaxList {
		bad(w, errors.New("limit exceeds maximum trace page size"))
		return
	}
	view, err := a.query.ListContext(r.Context(), query.ListRequest{
		Generation: generation, Window: query.Window{From: from, Until: until},
		After: args.value("after"), Service: args.value("service"), Limit: int(limit), KeptOnly: kept,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, view)
}

type historyResult struct {
	ID         string   `json:"traceId"`
	Generation uint64   `json:"viewGeneration"`
	Revisions  []uint64 `json:"revisions"`
}

func (a *API) history(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !assemble.ValidID(id, 16) {
		bad(w, errors.New("invalid trace identifier"))
		return
	}
	snapshot, err := a.snapshot(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	history, err := snapshot.History(id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, historyResult{ID: id, Generation: snapshot.Generation, Revisions: history})
}

func (a *API) snapshot(r *http.Request) (store.Snapshot, error) {
	args, err := parseArgs(r, "generation")
	if err != nil {
		return store.Snapshot{}, errors.Join(query.ErrInvalid, err)
	}
	generation, err := args.uint("generation", 0)
	if err != nil {
		return store.Snapshot{}, errors.Join(query.ErrInvalid, err)
	}
	return a.archive.Snapshot(generation)
}

func (a *API) seal(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !assemble.ValidID(id, 16) {
		bad(w, errors.New("invalid trace identifier"))
		return
	}
	requirements, err := decodeSeal(w, r)
	if err != nil {
		bad(w, err)
		return
	}
	outcome, err := a.archive.Seal(id, requirements)
	if errors.Is(err, store.ErrAlreadyCommitted) {
		a.responseInterrupted(w, outcome.Generation)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	// A pending seal keeps the trace writable and reports the outstanding
	// watermarks so an upstream can decide when to retry.
	status := http.StatusOK
	if outcome.Pending {
		status = http.StatusAccepted
	}
	send(w, status, outcome)
}

type sealRequest struct {
	Sources []store.SealWatermark `json:"sources"`
}

// decodeSeal accepts {"sources":[{"source":...,"sequence":...}]} or an empty
// body. An empty body binds nothing, which the archive rejects because a
// trace always has at least one participating source.
func decodeSeal(w http.ResponseWriter, r *http.Request) (store.SealRequirements, error) {
	var request sealRequest
	if err := decode(w, r, &request); err != nil {
		return nil, err
	}
	requirements := make(store.SealRequirements, len(request.Sources))
	for _, watermark := range request.Sources {
		if !assemble.ValidLabel(watermark.Source) || watermark.Sequence == 0 {
			return nil, errors.New("seal sources require a name and positive sequence")
		}
		if _, exists := requirements[watermark.Source]; exists {
			return nil, errors.New("duplicate seal source")
		}
		requirements[watermark.Source] = watermark.Sequence
	}
	return requirements, nil
}
