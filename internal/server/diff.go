package server

import (
	"errors"
	"net/http"
	"strconv"

	"spanfoundry/query"
)

func (a *API) diff(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "from", "through")
	if err != nil {
		bad(w, err)
		return
	}
	if args.value("from") == "" {
		bad(w, errors.New("from is required"))
		return
	}
	from, fromErr := strconv.ParseUint(args.value("from"), 10, 64)
	through, throughErr := args.uint("through", 0)
	if err := errors.Join(fromErr, throughErr); err != nil {
		bad(w, err)
		return
	}
	result, err := a.query.Diff(query.DiffRequest{
		ID: r.PathValue("id"), From: from, Through: through,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, result)
}
