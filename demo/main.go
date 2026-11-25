package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
)

type operations struct {
	mu        sync.Mutex
	spans     map[string]assemble.Span
	completed chan struct{}
}

func (o *operations) observe(span assemble.Span) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.spans[span.Service] = span
	o.completed <- struct{}{}
}

func (o *operations) take() map[string]assemble.Span {
	o.mu.Lock()
	defer o.mu.Unlock()
	old := o.spans
	o.spans = make(map[string]assemble.Span)
	return old
}

func hop(label, downstream string, observed *operations) (*httptest.Server, error) {
	httpClient := &http.Client{Timeout: 3 * time.Second}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if downstream == "" {
			if r.URL.Query().Get("fail") == "1" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		out, err := http.NewRequestWithContext(r.Context(), http.MethodGet, downstream+r.URL.RequestURI(), nil)
		if err != nil || !intake.Propagate(out, r.Context()) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		reply, err := httpClient.Do(out)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer reply.Body.Close()
		_, _ = io.Copy(io.Discard, reply.Body)
		// The synthetic service records its completed downstream status
		// while returning a successful response to its own caller.
		w.Header().Set("X-Downstream-Status", fmt.Sprint(reply.StatusCode))
		w.WriteHeader(http.StatusNoContent)
	})
	traced, err := intake.WithHTTPTrace(handler, intake.HTTPTraceConfig{
		Service: label, Source: label, Clock: label + "-clock", Observe: observed.observe,
		Operation: func(r *http.Request) string { return r.URL.Path },
	})
	if err != nil {
		return nil, err
	}
	return httptest.NewServer(traced), nil
}

type Scenario struct {
	Kind    string `json:"kind"`
	TraceID string `json:"traceId"`
	First   uint64 `json:"firstGeneration"`
	Last    uint64 `json:"lastGeneration"`
	Root    string `json:"rootSpanId"`
	Leaf    string `json:"leafSpanId"`
}

func generate(ctx context.Context, client *intake.Client) ([]Scenario, error) {
	observed := &operations{spans: make(map[string]assemble.Span), completed: make(chan struct{}, 3)}
	leaf, err := hop("inventory", "", observed)
	if err != nil {
		return nil, err
	}
	defer leaf.Close()
	middle, err := hop("checkout", leaf.URL, observed)
	if err != nil {
		return nil, err
	}
	defer middle.Close()
	top, err := hop("gateway", middle.URL, observed)
	if err != nil {
		return nil, err
	}
	defer top.Close()
	sequence := make(map[string]uint64)
	requester := &http.Client{Timeout: 5 * time.Second}
	var outputs []Scenario
	for _, kind := range []string{"complete", "missing-parent", "late-parent"} {
		path := "/" + kind
		if kind == "late-parent" {
			path += "?fail=1"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, top.URL+path, nil)
		if err != nil {
			return nil, err
		}
		reply, err := requester.Do(req)
		if err != nil {
			return nil, err
		}
		_ = reply.Body.Close()
		for range 3 {
			select {
			case <-observed.completed:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		spans := observed.take()
		if reply.StatusCode != http.StatusNoContent || len(spans) != 3 ||
			spans["checkout"].Parent() != spans["gateway"].ID ||
			spans["inventory"].Parent() != spans["checkout"].ID {
			return nil, errors.New("incomplete three-hop fixture")
		}
		ordered := []string{"gateway", "checkout", "inventory"}
		switch kind {
		case "missing-parent":
			ordered = []string{"checkout", "inventory"}
		case "late-parent":
			ordered = []string{"inventory", "checkout", "gateway"}
		}
		result := Scenario{Kind: kind, TraceID: spans["gateway"].TraceID,
			Root: spans["gateway"].ID, Leaf: spans["inventory"].ID}
		for _, label := range ordered {
			sequence[label]++
			batch := intake.Batch{Source: label, Sequence: sequence[label], Spans: []assemble.Span{spans[label]}}
			receipt, err := client.SubmitOTLP(ctx, batch)
			if err != nil {
				return nil, err
			}
			if result.First == 0 {
				result.First = receipt.Generation
			}
			result.Last = receipt.Generation
		}
		outputs = append(outputs, result)
	}
	return outputs, nil
}

func main() {
	collector := flag.String("collector", "http://127.0.0.1:8080", "collector origin")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := intake.NewClient(*collector, nil)
	if err == nil {
		var result []Scenario
		result, err = generate(ctx, client)
		if err == nil {
			encoder := json.NewEncoder(os.Stdout)
			encoder.SetIndent("", "  ")
			err = encoder.Encode(result)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
