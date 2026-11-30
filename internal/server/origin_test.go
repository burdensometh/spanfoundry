package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/query"
	"spanfoundry/store"
)

func TestOriginsEndpointMatchesOfflineRead(t *testing.T) {
	const trace = "00000000000000000000000000000021"
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	root := assemble.Span{
		TraceID: trace, ID: "0000000000000001", Service: "main", Source: "edge", Clock: "main",
		Name: "root", Start: 0, End: 100, Status: assemble.OK,
	}
	child := assemble.Span{
		TraceID: trace, ID: "0000000000000002", ParentID: &root.ID, Service: "edge", Source: "worker",
		Clock: "worker", Name: "child", Start: 10, End: 20, Status: assemble.OK,
	}
	if _, err := archive.Accept(intake.Batch{Source: "worker", Sequence: 3, Spans: []assemble.Span{child}}); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Accept(intake.Batch{Source: "edge", Sequence: 8, Spans: []assemble.Span{root}}); err != nil {
		t.Fatal(err)
	}
	handler := New(archive, nil, nil)
	server := httptest.NewServer(handler)
	defer server.Close()
	response, err := http.Get(server.URL + "/v1/traces/" + trace + "/origins")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d", response.StatusCode)
	}
	var online query.OriginView
	if err := json.NewDecoder(response.Body).Decode(&online); err != nil {
		t.Fatal(err)
	}
	offline, err := query.New(archive).Origins(query.OriginRequest{ID: trace})
	if err != nil {
		t.Fatal(err)
	}
	if len(online.Origins) != 2 || len(offline.Origins) != 2 {
		t.Fatalf("online %+v offline %+v", online, offline)
	}
	have, _ := json.Marshal(online.Origins)
	want, _ := json.Marshal(offline.Origins)
	if string(have) != string(want) {
		t.Fatalf("online %s offline %s", have, want)
	}
	if online.Generation != offline.Generation {
		t.Fatalf("generation mismatch: %d %d", online.Generation, offline.Generation)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
}
