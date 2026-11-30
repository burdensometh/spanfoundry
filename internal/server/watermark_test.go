package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/internal/server"
	"spanfoundry/store"
)

type harness struct {
	archive  *store.Archive
	sender   *exporter.Sender
	receiver *exporter.Receiver
	server   *httptest.Server
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	archive, err := store.Open(t.TempDir(), store.Options{SegmentBytes: 1500})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := exporter.OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	receiverServer := httptest.NewServer(receiver.Handler())
	sender, err := exporter.NewSender(archive, []exporter.Target{{Name: "local", URL: receiverServer.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{archive: archive, sender: sender, receiver: receiver, server: httptest.NewServer(server.New(archive, sender, nil))}
	t.Cleanup(func() {
		h.server.Close()
		receiverServer.Close()
		_ = receiver.Close()
		_ = archive.Close()
	})
	return h
}

func (h *harness) accept(t *testing.T, sequence uint64) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"source": "edge", "sequence": sequence,
		"spans": []assemble.Span{{
			TraceID: fmt.Sprintf("%032x", sequence), ID: "0000000000000001",
			Service: "edge", Name: "request", Clock: "edge", Source: "edge",
			Start: 10, End: 20, Status: assemble.OK,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := http.Post(h.server.URL+"/v1/batches", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusCreated {
		message, _ := io.ReadAll(reply.Body)
		t.Fatalf("accept: %d %s", reply.StatusCode, message)
	}
}

func (h *harness) post(t *testing.T, path string, body any) (int, []byte) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := http.Post(h.server.URL+path, "application/json", bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	payload, err := io.ReadAll(reply.Body)
	if err != nil {
		t.Fatal(err)
	}
	return reply.StatusCode, payload
}

func (h *harness) get(t *testing.T, path string) (int, []byte) {
	t.Helper()
	reply, err := http.Get(h.server.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	payload, err := io.ReadAll(reply.Body)
	if err != nil {
		t.Fatal(err)
	}
	return reply.StatusCode, payload
}

type watermarkBody struct {
	Target    string           `json:"target"`
	Installed bool             `json:"installed"`
	Watermark *store.Watermark `json:"watermark"`
}

type switchBody struct {
	Watermark        store.Watermark `json:"watermark"`
	CommitGeneration uint64          `json:"commitGeneration"`
	Switched         bool            `json:"switched"`
}

func TestWatermarkSwitchOverHTTP(t *testing.T) {
	h := newHarness(t)
	for sequence := uint64(1); sequence <= 4; sequence++ {
		h.accept(t, sequence)
	}
	status, payload := h.post(t, "/v1/export", map[string]any{"target": "local", "generation": 4, "limit": 2})
	if status != http.StatusOK {
		t.Fatalf("export: %d %s", status, payload)
	}
	var export struct {
		Page exporter.Page `json:"page"`
	}
	if err := json.Unmarshal(payload, &export); err != nil {
		t.Fatal(err)
	}
	if export.Page.Next != fmt.Sprintf("%032x", 2) {
		t.Fatalf("legacy cursor: %+v", export.Page)
	}

	// A mismatched original condition refuses the switch without installing it.
	status, payload = h.post(t, "/v1/deliveries/local/watermark", map[string]any{"target": "local", "generation": 4, "after": fmt.Sprintf("%032x", 1)})
	if status != http.StatusConflict {
		t.Fatalf("mismatched switch: %d %s", status, payload)
	}
	if code := errorCode(t, payload); code != "watermark_mismatch" {
		t.Fatalf("mismatch code %q", code)
	}
	if _, payload = h.get(t, "/v1/deliveries/local/watermark"); errorCode(t, payload) != "" {
		t.Fatalf("watermark read: %s", payload)
	}

	status, payload = h.post(t, "/v1/deliveries/local/watermark", map[string]any{"target": "local", "generation": 4})
	if status != http.StatusCreated {
		t.Fatalf("switch: %d %s", status, payload)
	}
	var switched switchBody
	if err := json.Unmarshal(payload, &switched); err != nil {
		t.Fatal(err)
	}
	if !switched.Switched || switched.Watermark.Next != fmt.Sprintf("%032x", 2) {
		t.Fatalf("switch body: %+v", switched)
	}

	status, payload = h.get(t, "/v1/deliveries/local/watermark")
	if status != http.StatusOK {
		t.Fatalf("watermark get: %d %s", status, payload)
	}
	var read watermarkBody
	if err := json.Unmarshal(payload, &read); err != nil {
		t.Fatal(err)
	}
	if !read.Installed || read.Watermark == nil || len(read.Watermark.Segments) == 0 {
		t.Fatalf("watermark body: %+v", read)
	}

	// A repeat switch is a read.
	status, payload = h.post(t, "/v1/deliveries/local/watermark", map[string]any{"target": "local", "generation": 4})
	if status != http.StatusOK {
		t.Fatalf("repeat switch: %d %s", status, payload)
	}
	var repeated switchBody
	_ = json.Unmarshal(payload, &repeated)
	if repeated.Switched {
		t.Fatalf("repeat reported a new switch: %+v", repeated)
	}

	// Continuation advances the segment watermark.
	status, payload = h.post(t, "/v1/export", map[string]any{
		"target": "local", "generation": 4, "after": fmt.Sprintf("%032x", 2), "limit": 128,
	})
	if status != http.StatusOK {
		t.Fatalf("continuation: %d %s", status, payload)
	}
	var continued struct {
		Watermark *store.Watermark `json:"watermark"`
	}
	if err := json.Unmarshal(payload, &continued); err != nil {
		t.Fatal(err)
	}
	total := 0
	if continued.Watermark == nil {
		t.Fatal("continuation returned no watermark")
	}
	for _, entry := range continued.Watermark.Segments {
		total += entry.Count
	}
	if continued.Watermark.Next != fmt.Sprintf("%032x", 4) || total != 4 {
		t.Fatalf("advanced watermark: %+v", continued.Watermark)
	}
}

func TestWatermarkUnknownTarget(t *testing.T) {
	h := newHarness(t)
	status, payload := h.post(t, "/v1/deliveries/missing/watermark", map[string]any{"target": "missing", "generation": 1})
	if status != http.StatusNotFound {
		t.Fatalf("unknown target: %d %s", status, payload)
	}
	status, payload = h.get(t, "/v1/deliveries/missing/watermark")
	if status != http.StatusOK {
		t.Fatalf("unknown target read: %d %s", status, payload)
	}
	var read watermarkBody
	if err := json.Unmarshal(payload, &read); err != nil || read.Installed || read.Watermark != nil {
		t.Fatalf("unknown target body: %+v %v", read, err)
	}
}

func errorCode(t *testing.T, payload []byte) string {
	t.Helper()
	var problem struct {
		Code string `json:"code"`
	}
	if len(payload) == 0 {
		return ""
	}
	if err := json.Unmarshal(payload, &problem); err != nil {
		return ""
	}
	return problem.Code
}
