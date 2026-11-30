package server

import (
	"errors"
	"net/http"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/store"
)

type exportTasksResponse struct {
	Tasks []store.ExportTask `json:"tasks"`
}

func (a *API) exportTask(w http.ResponseWriter, r *http.Request) {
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

func (a *API) exportTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := a.archive.ExportTasks()
	if err != nil {
		a.fail(w, r, err)
		return
	}
	send(w, http.StatusOK, exportTasksResponse{Tasks: tasks})
}

func (a *API) exportTaskState(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !assemble.ValidLabel(id) {
		bad(w, errors.New("invalid export task identifier"))
		return
	}
	task, ok, err := a.archive.ExportTask(id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !ok {
		a.fail(w, r, store.ErrNotFound)
		return
	}
	send(w, http.StatusOK, task)
}

type resumeResponse struct {
	Task   store.ExportTask `json:"task"`
	Result exporter.Result  `json:"result"`
}

func (a *API) resumeExportTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !assemble.ValidLabel(id) {
		bad(w, errors.New("invalid export task identifier"))
		return
	}
	result, err := a.sender.ResumeTask(r.Context(), id)
	if errors.Is(err, store.ErrAlreadyCommitted) {
		a.responseInterrupted(w, result.CommitGeneration)
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	task, ok, err := a.archive.ExportTask(id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !ok {
		a.fail(w, r, store.ErrNotFound)
		return
	}
	send(w, http.StatusOK, resumeResponse{Task: task, Result: result})
}
