package server

import (
	"errors"
	"net/http"

	"spanfoundry/exporter"
)

func (a *API) reconcile(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "after", "limit")
	if err != nil {
		bad(w, err)
		return
	}
	limit, err := args.uint("limit", 10)
	if err != nil {
		bad(w, err)
		return
	}
	if limit > exporter.MaxAuditPages {
		bad(w, errors.New("limit exceeds maximum delivery audit page size"))
		return
	}
	report, err := a.sender.Reconcile(r.Context(), exporter.ReconcileRequest{
		Target: r.PathValue("target"), After: args.value("after"), Limit: int(limit),
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, report)
}
