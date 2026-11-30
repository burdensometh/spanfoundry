package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/internal/server"
	"spanfoundry/store"
)

func httpSpan(source string, seq, trace uint64) assemble.Span {
	return assemble.Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", seq),
		Name: "request", Source: source, Clock: source, Service: source,
		Start: int64(seq), End: int64(seq + 20), Status: assemble.OK,
	}
}

func newAPI(t *testing.T, pendingLimit int) (http.Handler, *store.Archive) {
	t.Helper()
	archive, err := store.Open(t.TempDir(), store.Options{PendingLimit: pendingLimit})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { archive.Close() })
	return server.New(archive, nil, nil), archive
}

func postBatch(t *testing.T, handler http.Handler, batch intake.Batch) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeReceipt(t *testing.T, rec *httptest.ResponseRecorder) intake.Receipt {
	t.Helper()
	var receipt intake.Receipt
	if err := json.Unmarshal(rec.Body.Bytes(), &receipt); err != nil {
		t.Fatalf("decode receipt %q: %v", rec.Body.String(), err)
	}
	return receipt
}

func TestHoldResponsesAndPendingEndpoint(t *testing.T) {
	handler, _ := newAPI(t, 2)
	held := postBatch(t, handler, intake.Batch{
		Source: "edge", Sequence: 2, Spans: []assemble.Span{httpSpan("edge", 2, 9)},
	})
	if held.Code != http.StatusAccepted || held.Header().Get("X-SpanFoundry-Held") != "true" {
		t.Fatalf("hold response: code=%d headers=%v body=%s", held.Code, held.Header(), held.Body.String())
	}
	receipt := decodeReceipt(t, held)
	if !receipt.Held || receipt.NextSequence != 1 {
		t.Fatalf("held receipt: %+v", receipt)
	}

	// Held spans are invisible to trace queries.
	listReq := httptest.NewRequest(http.MethodGet, "/v1/traces", nil)
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK || !bytes.Contains(listRec.Body.Bytes(), []byte(`"items":[]`)) {
		t.Fatalf("held batch visible in traces: %s", listRec.Body.String())
	}

	// The pending endpoint exposes positions and acceptance after reopen-style reads.
	pendingReq := httptest.NewRequest(http.MethodGet, "/v1/sources/edge/pending", nil)
	pendingRec := httptest.NewRecorder()
	handler.ServeHTTP(pendingRec, pendingReq)
	if pendingRec.Code != http.StatusOK {
		t.Fatalf("pending status %d: %s", pendingRec.Code, pendingRec.Body.String())
	}
	var view intake.PendingView
	if err := json.Unmarshal(pendingRec.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if view.Limit != 2 || view.Held != 1 || view.NextSequence != 1 ||
		len(view.Positions) != 2 || view.Positions[0].Accepted || view.Positions[1].Sequence != 2 ||
		!view.Positions[1].Accepted {
		t.Fatalf("pending view: %+v", view)
	}

	// Filling the hole publishes and drains; the API returns 201.
	closed := postBatch(t, handler, intake.Batch{
		Source: "edge", Sequence: 1, Spans: []assemble.Span{httpSpan("edge", 1, 9)},
	})
	if closed.Code != http.StatusCreated || closed.Header().Get("X-SpanFoundry-Held") != "false" {
		t.Fatalf("publish response: %d %s", closed.Code, closed.Body.String())
	}
	published := decodeReceipt(t, closed)
	if published.Held || published.NextSequence != 3 || published.Generation <= receipt.Generation {
		t.Fatalf("publish receipt: %+v", published)
	}
}

func TestOverflowReturns429AndOtherSourcesStillPublish(t *testing.T) {
	handler, _ := newAPI(t, 1)
	for _, seq := range []uint64{2} {
		rec := postBatch(t, handler, intake.Batch{
			Source: "edge", Sequence: seq, Spans: []assemble.Span{httpSpan("edge", seq, seq)},
		})
		if rec.Code != http.StatusAccepted {
			t.Fatalf("setup hold: %s", rec.Body.String())
		}
	}
	overflow := postBatch(t, handler, intake.Batch{
		Source: "edge", Sequence: 3, Spans: []assemble.Span{httpSpan("edge", 3, 3)},
	})
	if overflow.Code != http.StatusTooManyRequests ||
		!bytes.Contains(overflow.Body.Bytes(), []byte("pending_overflow")) {
		t.Fatalf("overflow: %d %s", overflow.Code, overflow.Body.String())
	}
	// A distinct source is not bounded by the full source and publishes 201.
	peer := postBatch(t, handler, intake.Batch{
		Source: "peer", Sequence: 1, Spans: []assemble.Span{httpSpan("peer", 1, 50)},
	})
	if peer.Code != http.StatusCreated {
		t.Fatalf("peer blocked: %d %s", peer.Code, peer.Body.String())
	}
}

func TestConflictingPayloadStaysAConflict(t *testing.T) {
	handler, _ := newAPI(t, 4)
	first := httpSpan("edge", 1, 5)
	if rec := postBatch(t, handler, intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{first}}); rec.Code != http.StatusCreated {
		t.Fatalf("first: %s", rec.Body.String())
	}
	altered := first
	altered.Name = "different"
	conflict := postBatch(t, handler, intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{altered}})
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict code: %d %s", conflict.Code, conflict.Body.String())
	}
	// Identical resend is idempotent and stays 201.
	resend := postBatch(t, handler, intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{first}})
	if resend.Code != http.StatusCreated {
		t.Fatalf("resend: %d %s", resend.Code, resend.Body.String())
	}
	firstReceipt := decodeReceipt(t, postBatch(t, handler, intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{first}}))
	resendReceipt := decodeReceipt(t, resend)
	if firstReceipt.Generation != resendReceipt.Generation {
		t.Fatalf("idempotent resend changed generation: %d vs %d", firstReceipt.Generation, resendReceipt.Generation)
	}
}
