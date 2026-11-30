package server

import (
	"errors"
	"net/http"
	"strconv"

	"spanfoundry/intake"
	"spanfoundry/store"
)

func (a *API) acceptNative(w http.ResponseWriter, r *http.Request) {
	if err := intake.JSONContent(r); err != nil {
		bad(w, err)
		return
	}
	batch, err := intake.DecodeNative(http.MaxBytesReader(w, r.Body, intake.MaxBodyBytes))
	if err != nil {
		bad(w, err)
		return
	}
	a.accept(w, r, batch, false)
}

func (a *API) acceptOTLP(w http.ResponseWriter, r *http.Request) {
	if err := intake.JSONContent(r); err != nil {
		bad(w, err)
		return
	}
	sequences := r.Header.Values("X-SpanFoundry-Sequence")
	sources := r.Header.Values("X-SpanFoundry-Source")
	if len(sequences) != 1 || len(sources) != 1 {
		bad(w, errors.New("X-SpanFoundry-Source and X-SpanFoundry-Sequence are required"))
		return
	}
	seq, err := strconv.ParseUint(sequences[0], 10, 64)
	if err != nil || seq == 0 {
		bad(w, errors.New("X-SpanFoundry-Sequence must be a positive integer"))
		return
	}
	batch, err := intake.DecodeOTLP(http.MaxBytesReader(w, r.Body, intake.MaxBodyBytes), sources[0], seq)
	if err != nil {
		bad(w, err)
		return
	}
	a.accept(w, r, batch, true)
}

func (a *API) accept(w http.ResponseWriter, r *http.Request, batch intake.Batch, otlp bool) {
	receipt, err := a.archive.Accept(batch)
	if errors.Is(err, store.ErrAlreadyCommitted) {
		a.responseInterrupted(w, receipt.Generation)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("X-SpanFoundry-Generation", strconv.FormatUint(receipt.Generation, 10))
	w.Header().Set("X-SpanFoundry-Accepted", strconv.Itoa(receipt.Accepted))
	w.Header().Set("X-SpanFoundry-Repeated", strconv.Itoa(receipt.Repeated))
	w.Header().Set("X-SpanFoundry-Held", strconv.FormatBool(receipt.Held))
	if otlp {
		send(w, http.StatusOK, struct{}{})
		return
	}
	// A held batch is durably buffered but not published yet.
	status := http.StatusCreated
	if receipt.Held {
		status = http.StatusAccepted
	}
	send(w, status, receipt)
}
