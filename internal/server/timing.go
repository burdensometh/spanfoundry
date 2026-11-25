package server

import (
	"net/http"

	"spanfoundry/query"
)

func (a *API) timing(w http.ResponseWriter, r *http.Request) {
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
	result, err := a.query.Timing(query.TimingRequest{
		TraceID: r.PathValue("id"), SpanID: r.PathValue("span"), Generation: generation,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, result)
}
