package server

import "net/http"

func (a *API) topology(w http.ResponseWriter, r *http.Request) {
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
	result, err := a.query.Topology(r.PathValue("id"), generation)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, result)
}
