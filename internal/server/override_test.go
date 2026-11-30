package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"spanfoundry/exporter"
	"spanfoundry/internal/server"
	"spanfoundry/sample"
	"spanfoundry/store"
)

func openServer(t *testing.T) (*store.Archive, http.Handler) {
	t.Helper()
	archive, err := store.Open(t.TempDir(), store.Options{
		Now: func() time.Time { return time.Unix(0, 10) },
	})
	if err != nil {
		t.Fatal(err)
	}
	sender, err := exporter.NewSender(archive, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return archive, server.New(archive, sender, nil)
}

func call(t *testing.T, handler http.Handler, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	request := httptest.NewRequest(method, target, reader)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func TestOverrideEndpoints(t *testing.T) {
	archive, handler := openServer(t)
	defer archive.Close()
	trace := "00000000000000000000000000000001"

	// Invalid override (bad trace id) is rejected.
	if got := call(t, handler, http.MethodPost, "/v1/overrides", `{"version":1,"traceId":"nope","fromUnixNano":0}`); got.Code != http.StatusBadRequest {
		t.Fatalf("invalid override: %d %s", got.Code, got.Body)
	}

	body := `{"version":2,"traceId":"` + trace + `","fromUnixNano":0,"untilUnixNano":100,"reason":"incident"}`
	if got := call(t, handler, http.MethodPost, "/v1/overrides", body); got.Code != http.StatusCreated {
		t.Fatalf("activate: %d %s", got.Code, got.Body)
	}
	// Reusing a version conflicts.
	if got := call(t, handler, http.MethodPost, "/v1/overrides", body); got.Code != http.StatusConflict {
		t.Fatalf("duplicate: %d %s", got.Code, got.Body)
	}

	list := call(t, handler, http.MethodGet, "/v1/overrides", "")
	if list.Code != http.StatusOK {
		t.Fatalf("list: %d %s", list.Code, list.Body)
	}
	var response struct {
		Generation uint64            `json:"viewGeneration"`
		Overrides  []sample.Override `json:"overrides"`
	}
	if err := json.Unmarshal(list.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Generation == 0 || len(response.Overrides) != 1 ||
		response.Overrides[0].Version != 2 || response.Overrides[0].Reason != "incident" {
		t.Fatalf("list body: %+v", response)
	}
}
