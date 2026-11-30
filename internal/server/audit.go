package server

import (
	"errors"
	"net/http"
	"strconv"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/query"
	"spanfoundry/sample"
	"spanfoundry/store"
)

type generationResponse struct {
	Generation uint64 `json:"generation"`
}

type policyResponse struct {
	Generation uint64          `json:"viewGeneration"`
	Policies   []sample.Policy `json:"policies"`
}

func (a *API) policies(w http.ResponseWriter, r *http.Request) {
	snapshot, err := a.snapshot(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	policies, err := snapshot.Policies()
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, policyResponse{Generation: snapshot.Generation, Policies: policies})
}

func (a *API) activate(w http.ResponseWriter, r *http.Request) {
	var policy sample.Policy
	if err := decode(w, r, &policy); err != nil {
		bad(w, err)
		return
	}
	if err := policy.Validate(); err != nil {
		bad(w, err)
		return
	}
	generation, err := a.archive.Activate(policy)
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

type activeResponse struct {
	Generation uint64        `json:"viewGeneration"`
	Policy     sample.Policy `json:"policy"`
}

func (a *API) active(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "generation", "at")
	if err != nil {
		bad(w, err)
		return
	}
	generation, generationErr := args.uint("generation", 0)
	timestamp, timeErr := args.integer("at")
	if err := errors.Join(generationErr, timeErr); err != nil {
		bad(w, err)
		return
	}
	if timestamp == nil {
		bad(w, errors.New("at is required"))
		return
	}
	snapshot, err := a.archive.Snapshot(generation)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	policy, err := snapshot.AuditPolicy(*timestamp)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, activeResponse{Generation: snapshot.Generation, Policy: policy})
}

func (a *API) export(w http.ResponseWriter, r *http.Request) {
	var request exporter.Request
	if err := decode(w, r, &request); err != nil {
		bad(w, err)
		return
	}
	result, err := a.sender.Deliver(r.Context(), request)
	if errors.Is(err, store.ErrAlreadyCommitted) {
		a.responseInterrupted(w, result.CommitGeneration)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, result)
}

func (a *API) deliveries(w http.ResponseWriter, r *http.Request) {
	args, err := parseArgs(r, "target")
	if err != nil {
		bad(w, err)
		return
	}
	target := args.value("target")
	if target != "" && !assemble.ValidLabel(target) {
		bad(w, errors.New("invalid delivery target"))
		return
	}
	deliveries, err := a.archive.Deliveries(target)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, deliveries)
}

func (a *API) checkpoint(w http.ResponseWriter, r *http.Request) {
	target := r.PathValue("target")
	if !assemble.ValidLabel(target) {
		bad(w, errors.New("invalid delivery target"))
		return
	}
	checkpoint, err := a.archive.Checkpoint(target)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, checkpoint)
}

type watermarkResponse struct {
	Target    string           `json:"target"`
	Installed bool             `json:"installed"`
	Watermark *store.Watermark `json:"watermark,omitempty"`
}

func (a *API) watermark(w http.ResponseWriter, r *http.Request) {
	target := r.PathValue("target")
	if !assemble.ValidLabel(target) {
		bad(w, errors.New("invalid delivery target"))
		return
	}
	watermark, ok, err := a.archive.Watermark(target)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	response := watermarkResponse{Target: target, Installed: ok}
	if ok {
		response.Watermark = &watermark
	}
	send(w, http.StatusOK, response)
}

func (a *API) switchWatermark(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Target     string       `json:"target"`
		Generation uint64       `json:"generation,omitempty"`
		After      string       `json:"after,omitempty"`
		Service    string       `json:"service,omitempty"`
		Window     query.Window `json:"window"`
	}
	if err := decode(w, r, &request); err != nil {
		bad(w, err)
		return
	}
	result, err := a.sender.Switch(exporter.SwitchRequest{
		Target: request.Target, Generation: request.Generation, After: request.After,
		Service: request.Service, Window: request.Window,
	})
	if errors.Is(err, store.ErrWatermarkMismatch) || errors.Is(err, store.ErrWatermarkConflict) {
		a.fail(w, r, err)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	status := http.StatusCreated
	if !result.Switched {
		status = http.StatusOK
	}
	send(w, status, result)
}

type archiveResponse struct {
	Location store.RecordLocation `json:"location"`
	Record   store.Record         `json:"record"`
}

func (a *API) record(w http.ResponseWriter, r *http.Request) {
	number, err := strconv.ParseUint(r.PathValue("generation"), 10, 64)
	if err != nil || number == 0 {
		bad(w, errors.New("generation must be a positive integer"))
		return
	}
	record, location, err := a.archive.Record(number)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, archiveResponse{Location: location, Record: record})
}
