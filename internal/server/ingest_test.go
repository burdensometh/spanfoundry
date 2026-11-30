package server_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/exporter"
	"spanfoundry/intake"
	"spanfoundry/internal/server"
	"spanfoundry/store"
)

func testSpan(source string, trace, id uint64) assemble.Span {
	return assemble.Span{
		TraceID: traceID(trace), ID: spanID(id),
		Name: "request", Service: source, Source: source, Clock: source,
		Start: int64(id), End: int64(id) + 20, Status: assemble.OK,
	}
}

func traceID(n uint64) string {
	digits := "0123456789abcdef"
	out := make([]byte, 32)
	for i := range out {
		out[len(out)-1-i] = digits[n&15]
		n >>= 4
	}
	return string(out)
}

func spanID(n uint64) string {
	return traceID(n)[16:]
}

func newCollector(t *testing.T) (*intake.Client, *store.Archive) {
	t.Helper()
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	sender, err := exporter.NewSender(archive, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(server.New(archive, sender, nil))
	t.Cleanup(func() {
		srv.Close()
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
	})
	client, err := intake.NewClient(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	return client, archive
}

func TestResubmissionRecoversFirstReceipt(t *testing.T) {
	client, archive := newCollector(t)
	ctx := context.Background()
	batch := intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{testSpan("edge", 10, 1)}}

	first, err := client.Submit(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != 1 || first.Accepted != 1 || first.Repeated != 0 {
		t.Fatalf("first receipt: %+v", first)
	}
	again, err := client.Submit(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Fatalf("native resubmission: %+v differs from first %+v", again, first)
	}
	// The narrow OTLP entry point recovers the same first receipt for the
	// same normalized batch.
	viaOTLP, err := client.SubmitOTLP(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if viaOTLP != first {
		t.Fatalf("OTLP resubmission: %+v differs from first %+v", viaOTLP, first)
	}
	status, err := archive.Status()
	if err != nil || status.Generation != 1 || status.Traces != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
}

func TestOTLPResubmissionConflictAndIndependentSource(t *testing.T) {
	client, archive := newCollector(t)
	ctx := context.Background()
	batch := intake.Batch{Source: "edge", Sequence: 4, Spans: []assemble.Span{testSpan("edge", 1, 1)}}
	first, err := client.SubmitOTLP(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	again, err := client.SubmitOTLP(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Fatalf("resubmission: %+v differs from first %+v", again, first)
	}
	// The same source and sequence with altered content is rejected.
	altered := intake.Batch{Source: "edge", Sequence: 4, Spans: []assemble.Span{testSpan("edge", 1, 1)}}
	altered.Spans[0].Name = "changed"
	_, err = client.SubmitOTLP(ctx, altered)
	var rejection *intake.Rejection
	if !errors.As(err, &rejection) || rejection.Status != http.StatusConflict {
		t.Fatalf("changed payload: %v", err)
	}
	// Another source reuses the sequence independently.
	independent := intake.Batch{Source: "worker", Sequence: 4, Spans: []assemble.Span{testSpan("worker", 2, 2)}}
	second, err := client.SubmitOTLP(ctx, independent)
	if err != nil {
		t.Fatal(err)
	}
	if second.Generation != first.Generation+1 {
		t.Fatalf("independent source: %+v after %+v", second, first)
	}
	status, err := archive.Status()
	if err != nil || status.Generation != second.Generation || status.Traces != 2 {
		t.Fatalf("status: %+v %v", status, err)
	}
}
