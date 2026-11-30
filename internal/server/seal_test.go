package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/intake"
	"spanfoundry/internal/server"
	"spanfoundry/store"
)

func span(source string, trace, id uint64, parent *string) assemble.Span {
	return assemble.Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", id), ParentID: parent,
		Name: "request", Source: source, Clock: source, Service: source,
		Start: int64(id), End: int64(id + 20), Status: assemble.OK,
	}
}

func submit(t *testing.T, handler http.Handler, seq uint64, spans ...assemble.Span) {
	t.Helper()
	body, _ := json.Marshal(intake.Batch{Source: spans[0].Source, Sequence: seq, Spans: spans})
	request := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("submit %d: %d %s", seq, recorder.Code, recorder.Body)
	}
}

func sealRequest(t *testing.T, handler http.Handler, id string, sources map[string]uint64) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	type watermark struct {
		Source   string `json:"source"`
		Sequence uint64 `json:"sequence"`
	}
	request := map[string][]watermark{"sources": {}}
	for source, sequence := range sources {
		request["sources"] = append(request["sources"], watermark{Source: source, Sequence: sequence})
	}
	body, _ := json.Marshal(request)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/traces/"+id+"/seal", bytes.NewReader(body)))
	var decoded map[string]any
	_ = json.Unmarshal(recorder.Body.Bytes(), &decoded)
	return recorder, decoded
}

func TestSealEndpointReportsShortfallAndCommitsOnce(t *testing.T) {
	archive, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return time.Unix(0, 5) }})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	sender, err := exporter.NewSender(archive, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.New(archive, sender, nil)
	root := span("edge", 7, 1, nil)
	child := span("worker", 7, 2, &root.ID)
	submit(t, handler, 1, root)
	submit(t, handler, 1, child)

	// Both sources are confirmed at sequence 1, so a bound of 2 on worker is
	// unmet and the trace stays writable.
	recorder, decoded := sealRequest(t, handler, root.TraceID, map[string]uint64{"edge": 1, "worker": 2})
	if recorder.Code != http.StatusAccepted || decoded["pending"] != true {
		t.Fatalf("pending: %d %s", recorder.Code, recorder.Body)
	}
	missing, _ := decoded["missing"].([]any)
	if len(missing) != 1 {
		t.Fatalf("missing: %s", recorder.Body)
	}
	entry := missing[0].(map[string]any)
	if entry["source"] != "worker" || entry["requiredSequence"] != float64(2) || entry["confirmedSequence"] != float64(1) {
		t.Fatalf("missing entry: %v", entry)
	}

	// A missing participating source is a bad request, not a wait.
	recorder, _ = sealRequest(t, handler, root.TraceID, map[string]uint64{"edge": 1})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("omitted source: %d %s", recorder.Code, recorder.Body)
	}

	submit(t, handler, 2, span("worker", 9, 1, nil))
	recorder, decoded = sealRequest(t, handler, root.TraceID, map[string]uint64{"edge": 1, "worker": 2})
	if recorder.Code != http.StatusOK || decoded["sealed"] != true || decoded["state"] != "sealed" {
		t.Fatalf("sealed: %d %s", recorder.Code, recorder.Body)
	}
	watermarks, _ := decoded["watermarks"].([]any)
	if len(watermarks) != 2 {
		t.Fatalf("watermarks: %s", recorder.Body)
	}

	// A retry returns the same terminal revision rather than sealing again.
	revision := decoded["revision"]
	recorder, decoded = sealRequest(t, handler, root.TraceID, map[string]uint64{"edge": 1, "worker": 2})
	if recorder.Code != http.StatusOK || decoded["sealed"] != true || decoded["revision"] != revision {
		t.Fatalf("retry: %d %s", recorder.Code, recorder.Body)
	}

	// The trace read carries the committed watermarks.
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/traces/"+root.TraceID, nil))
	var view struct {
		State string `json:"state"`
		Seal  struct {
			Sources []struct {
				Source   string `json:"source"`
				Sequence uint64 `json:"sequence"`
			} `json:"sources"`
		} `json:"seal"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if view.State != "sealed" || len(view.Seal.Sources) != 2 || view.Seal.Sources[0].Source != "edge" {
		t.Fatalf("view: %s", recorder.Body)
	}
}
