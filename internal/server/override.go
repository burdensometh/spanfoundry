package server

import (
	"errors"
	"net/http"

	"spanfoundry/sample"
	"spanfoundry/store"
)

type overrideResponse struct {
	Generation uint64            `json:"viewGeneration"`
	Overrides  []sample.Override `json:"overrides"`
}

func (a *API) overrides(w http.ResponseWriter, r *http.Request) {
	snapshot, err := a.snapshot(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	overrides, err := snapshot.Overrides()
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, overrideResponse{Generation: snapshot.Generation, Overrides: overrides})
}

func (a *API) activateOverride(w http.ResponseWriter, r *http.Request) {
	var override sample.Override
	if err := decode(w, r, &override); err != nil {
		bad(w, err)
		return
	}
	if err := override.Validate(); err != nil {
		bad(w, err)
		return
	}
	generation, err := a.archive.ActivateOverride(override)
	if errors.Is(err, store.ErrAlreadyCommitted) {
		a.responseInterrupted(w, generation)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusCreated, generationResponse{Generation: generation})
}
