package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func seedTrace(t *testing.T, archive *store.Archive, n uint64) uint64 {
	t.Helper()
	batch := intake.Batch{Source: "edge", Sequence: n, Spans: []assemble.Span{{
		TraceID: fmt.Sprintf("%032x", n), ID: "0000000000000001", Service: "edge", Source: "edge",
		Clock: "edge", Name: "request", Start: 10, End: 11, Status: assemble.OK,
	}}}
	receipt, err := archive.Accept(batch)
	if err != nil {
		t.Fatal(err)
	}
	return receipt.Generation
}

func TestExportTaskEndpoints(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	receiver, err := exporter.OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	destination := httptest.NewServer(receiver.Handler())
	defer destination.Close()

	sender, err := exporter.NewSender(archive, []exporter.Target{
		{Name: "local", URL: destination.URL + "/v1/pages"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := New(archive, sender, nil)
	collector := httptest.NewServer(handler)
	defer collector.Close()

	for n := uint64(1); n <= 2; n++ {
		seedTrace(t, archive, n)
	}
	post := func(path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		data, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	get := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	rec := post("/v1/exports", exporter.Request{TaskID: "alpha", Target: "local", Limit: 1})
	if rec.Code != http.StatusOK {
		t.Fatalf("export: %d %s", rec.Code, rec.Body)
	}
	var first exporter.Result
	if err := json.Unmarshal(rec.Body.Bytes(), &first); err != nil || first.Ack == nil || first.TaskID != "alpha" {
		t.Fatalf("first: %+v %v", first, err)
	}

	// A restart is modelled by a second handler over the same archive.
	handler = New(archive, sender, nil)
	rec = get("/v1/export-tasks/alpha")
	if rec.Code != http.StatusOK {
		t.Fatalf("task state: %d %s", rec.Code, rec.Body)
	}
	var task store.ExportTask
	if err := json.Unmarshal(rec.Body.Bytes(), &task); err != nil || task.Cursor != first.Page.Next {
		t.Fatalf("task: %+v %v", task, err)
	}

	rec = post("/v1/export-tasks/alpha/resume", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("resume: %d %s", rec.Code, rec.Body)
	}
	var resumed resumeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resumed); err != nil || !resumed.Result.Complete || !resumed.Result.Resumed {
		t.Fatalf("resumed: %+v %v", resumed, err)
	}

	// A changed request for the same identity is a conflict, not a new task.
	rec = post("/v1/exports", exporter.Request{TaskID: "alpha", Target: "local", Limit: 2})
	if rec.Code != http.StatusConflict {
		t.Fatalf("conflict: %d %s", rec.Code, rec.Body)
	}

	rec = get("/v1/export-tasks")
	var list exportTasksResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || len(list.Tasks) != 1 ||
		list.Tasks[0].ID != "alpha" || !list.Tasks[0].Complete {
		t.Fatalf("list: %+v %v", list, err)
	}
}
