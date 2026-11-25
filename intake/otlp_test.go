package intake

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"spanfoundry/assemble"
)

func TestNarrowOTLP(t *testing.T) {
	const valid = `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}}]},"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000000001","spanId":"0000000000000001","name":"a","startTimeUnixNano":"10","endTimeUnixNano":"30","attributes":[{"key":"retries","value":{"intValue":"4"}}],"status":{"code":"STATUS_CODE_ERROR"}}]}]}]}`
	batch, err := DecodeOTLP(strings.NewReader(valid), "origin", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := batch.Spans[0]; got.Clock != "origin" || got.Attributes["retries"] != "4" || got.Status != assemble.Error {
		t.Fatal(got)
	}
	for name, malformed := range map[string]string{
		"numeric time":       strings.Replace(valid, `"10"`, "10", 1),
		"reversed time":      strings.Replace(valid, `"30"`, `"8"`, 1),
		"bad id":             strings.Replace(valid, `"0000000000000001"`, `"0000000000000000"`, 1),
		"unknown root field": strings.Replace(valid, `{"resourceSpans"`, `{"extra":1,"resourceSpans"`, 1),
		"mixed value":        strings.Replace(valid, `"intValue":"4"`, `"intValue":"4","boolValue":true`, 1),
		"second json value":  valid + " {}",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeOTLP(strings.NewReader(malformed), "origin", 1); err == nil {
				t.Fatal("accepted malformed OTLP")
			}
		})
	}
}

func TestOTLPReencodingPreservesInterleavedResources(t *testing.T) {
	batch := Batch{Source: "origin", Sequence: 2}
	for idx, service := range []string{"alpha", "beta", "alpha"} {
		parent := ""
		batch.Spans = append(batch.Spans, assemble.Span{
			TraceID: "00000000000000000000000000000001", ID: fmt.Sprintf("%016x", idx+1),
			ParentID: &parent, Service: service, Name: "request", Source: batch.Source,
			Clock: "shared", Start: 1, End: 2, Status: assemble.OK,
			Attributes: map[string]string{"key": "value"},
		})
	}
	data, err := encodeOTLP(batch)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeOTLP(bytes.NewReader(data), batch.Source, batch.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	have, err := decoded.Fingerprint()
	want, origErr := batch.Fingerprint()
	if err != nil || origErr != nil || have != want {
		t.Fatalf("changed batch identities: %s %s", have, want)
	}
}

func TestHTTPTracePropagatesRemoteParent(t *testing.T) {
	const header = "00-00000000000000000000000000000001-0000000000000002-01"
	got := make(chan assemble.Span, 1)
	handler, err := WithHTTPTrace(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out, _ := http.NewRequest("GET", "http://example.invalid", nil)
		if !Propagate(out, r.Context()) || out.Header.Get(Traceparent) != w.Header().Get(Traceparent) {
			t.Error("did not propagate current span")
		}
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusBadGateway)
	}), HTTPTraceConfig{Service: "api", Source: "collector", Clock: "local", Observe: func(s assemble.Span) { got <- s }})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	req, _ := http.NewRequest("GET", server.URL, nil)
	req.Header.Set(Traceparent, header)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	span := <-got
	if span.TraceID != "00000000000000000000000000000001" || span.Parent() != "0000000000000002" ||
		span.Status != assemble.Error || span.Attributes["http.response.status_code"] != "502" {
		t.Fatal(span)
	}
}
