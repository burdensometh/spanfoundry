package server

import (
	"errors"
	"log/slog"
	"net/http"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/query"
	"spanfoundry/sample"
	"spanfoundry/store"
)

type API struct {
	archive *store.Archive
	query   *query.Service
	sender  *exporter.Sender
	log     *slog.Logger
}

func New(archive *store.Archive, sender *exporter.Sender, logger *slog.Logger) http.Handler {
	api := &API{archive: archive, query: query.New(archive), sender: sender, log: logger}
	routes := http.NewServeMux()
	routes.HandleFunc("GET /healthz", api.health)
	routes.HandleFunc("GET /v1/status", api.status)
	routes.HandleFunc("GET /v1/sources/{source}", api.source)
	routes.HandleFunc("POST /v1/batches", api.acceptNative)
	routes.HandleFunc("POST /v1/traces", api.acceptOTLP)
	routes.HandleFunc("GET /v1/traces", api.list)
	routes.HandleFunc("GET /v1/traces/{id}", api.trace)
	routes.HandleFunc("GET /v1/traces/{id}/history", api.history)
	routes.HandleFunc("GET /v1/traces/{id}/diff", api.diff)
	routes.HandleFunc("GET /v1/traces/{id}/topology", api.topology)
	routes.HandleFunc("GET /v1/traces/{id}/spans/{span}/timing", api.timing)
	routes.HandleFunc("POST /v1/traces/{id}/seal", api.seal)
	routes.HandleFunc("GET /v1/policies", api.policies)
	routes.HandleFunc("POST /v1/policies", api.activate)
	routes.HandleFunc("GET /v1/policies/active", api.active)
	routes.HandleFunc("POST /v1/export", api.export)
	routes.HandleFunc("GET /v1/deliveries", api.deliveries)
	routes.HandleFunc("GET /v1/deliveries/{target}/checkpoint", api.checkpoint)
	routes.HandleFunc("GET /v1/deliveries/{target}/watermark", api.watermark)
	routes.HandleFunc("POST /v1/deliveries/{target}/watermark", api.switchWatermark)
	routes.HandleFunc("GET /v1/deliveries/{target}/reconcile", api.reconcile)
	routes.HandleFunc("GET /v1/archive/{generation}", api.record)
	return routes
}

type problem struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Generation uint64 `json:"committedGeneration,omitempty"`
}

func (a *API) health(w http.ResponseWriter, r *http.Request) {
	if _, err := a.archive.Status(); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) status(w http.ResponseWriter, r *http.Request) {
	status, err := a.archive.Status()
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, status)
}

func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	status, code, message := classify(err)
	if status >= 500 && a.log != nil {
		a.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	send(w, status, problem{Code: code, Message: message})
}

func classify(err error) (int, string, string) {
	switch {
	case errors.Is(err, query.ErrInvalid), errors.Is(err, exporter.ErrInvalid):
		return http.StatusBadRequest, "invalid_request", err.Error()
	case errors.Is(err, store.ErrNotFound), errors.Is(err, exporter.ErrTarget):
		return http.StatusNotFound, "not_found", err.Error()
	case errors.Is(err, assemble.ErrConflict), errors.Is(err, assemble.ErrSealed),
		errors.Is(err, store.ErrSourceConflict), errors.Is(err, sample.ErrPolicyVersion),
		errors.Is(err, store.ErrDeliveryConflict), errors.Is(err, store.ErrWatermarkConflict),
		errors.Is(err, store.ErrWatermarkGap), errors.Is(err, store.ErrWatermarkRequired):
		return http.StatusConflict, "conflict", err.Error()
	case errors.Is(err, store.ErrWatermarkMismatch):
		return http.StatusConflict, "watermark_mismatch", err.Error()
	case errors.Is(err, assemble.ErrInvalidGraph):
		return http.StatusUnprocessableEntity, "invalid_graph", err.Error()
	case errors.Is(err, exporter.ErrPayloadTooLarge):
		return http.StatusRequestEntityTooLarge, "page_too_large", err.Error()
	case errors.Is(err, exporter.ErrDestination):
		return http.StatusBadGateway, "unconfirmed_delivery", "destination did not confirm the page"
	case errors.Is(err, store.ErrClosed), errors.Is(err, store.ErrReadOnly), errors.Is(err, store.ErrIndeterminate):
		return http.StatusServiceUnavailable, "archive_unavailable", "archive cannot complete the request"
	default:
		return http.StatusInternalServerError, "request_failed", "processing failed"
	}
}

func bad(w http.ResponseWriter, err error) {
	status := http.StatusBadRequest
	code := "invalid_request"
	var oversized *http.MaxBytesError
	if errors.As(err, &oversized) {
		status = http.StatusRequestEntityTooLarge
		code = "request_too_large"
	}
	send(w, status, problem{Code: code, Message: err.Error()})
}

func (a *API) responseInterrupted(w http.ResponseWriter, generation uint64) {
	send(w, http.StatusServiceUnavailable, problem{
		Code:       "response_interrupted",
		Message:    "operation committed before the response was interrupted",
		Generation: generation,
	})
}
