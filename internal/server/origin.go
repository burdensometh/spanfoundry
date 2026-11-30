package server

import (
	"net/http"

	"spanfoundry/query"
)

func (a *API) origins(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "generation")
	if err != nil {
		bad(w, err)
		return
	}
	generation, err := args.uint("generation", 0)
	if err != nil {
		bad(w, err)
		return
	}
	result, err := a.query.Origins(query.OriginRequest{ID: r.PathValue("id"), Generation: generation})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, result)
}
