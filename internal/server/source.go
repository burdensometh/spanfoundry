package server

import (
	"errors"
	"net/http"

	"spanfoundry/assemble"
	"spanfoundry/store"
)

func (a *API) source(w http.ResponseWriter, r *http.Request) {
	source := r.PathValue("source")
	if !assemble.ValidLabel(source) {
		bad(w, errors.New("invalid source identity"))
		return
	}
	args, err := parseArgs(r, "generation", "after", "limit")
	if err != nil {
		bad(w, err)
		return
	}
	generation, genErr := args.uint("generation", 0)
	limit, pageErr := args.uint("limit", 100)
	after, cursorErr := args.uint("after", 0)
	if err := errors.Join(genErr, pageErr, cursorErr); err != nil {
		bad(w, err)
		return
	}
	if limit > store.MaxSourcePage {
		bad(w, errors.New("limit exceeds maximum source page size"))
		return
	}
	snapshot, err := a.archive.Snapshot(generation)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if after > snapshot.Generation {
		bad(w, errors.New("cursor exceeds view generation"))
		return
	}
	view, err := snapshot.SourceHistory(store.SourceRequest{Source: source, After: after, Limit: int(limit)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, view)
}

func (a *API) pending(w http.ResponseWriter, r *http.Request) {
	source := r.PathValue("source")
	if !assemble.ValidLabel(source) {
		bad(w, errors.New("invalid source identity"))
		return
	}
	if _, err := parseArgs(r); err != nil {
		bad(w, err)
		return
	}
	view, err := a.archive.Pending(source)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, view)
}
