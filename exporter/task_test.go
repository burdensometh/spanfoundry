package exporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"spanfoundry/store"
)

// flakyReceiver wraps the durable receiver with a switchable failure point so
// the tests can simulate a sender crash between the receiver's durable accept
// and the sender's local confirmation.
type flakyReceiver struct {
	*Receiver
	mu   sync.Mutex
	drop bool
}

func (f *flakyReceiver) handler() http.Handler {
	base := f.Receiver.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/pages" {
			base.ServeHTTP(w, r)
			return
		}
		f.mu.Lock()
		drop := f.drop
		f.mu.Unlock()
		if !drop {
			base.ServeHTTP(w, r)
			return
		}
		// The receiver durably accepts the page, then the response is lost, so
		// the sender cannot observe the acknowledgment.
		probe := httptest.NewRecorder()
		base.ServeHTTP(probe, r)
		if probe.Code >= 300 {
			w.WriteHeader(probe.Code)
			_, _ = w.Write(probe.Body.Bytes())
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})
}

func (f *flakyReceiver) setDrop(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drop = v
}

func newResumeFixture(t *testing.T) (*store.Archive, string, string, *flakyReceiver, func()) {
	t.Helper()
	archiveDir := t.TempDir()
	archive, err := store.Open(archiveDir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := OpenReceiver(t.TempDir())
	if err != nil {
		_ = archive.Close()
		t.Fatal(err)
	}
	flaky := &flakyReceiver{Receiver: receiver}
	server := httptest.NewServer(flaky.handler())
	cleanup := func() {
		server.Close()
		_ = receiver.Close()
		_ = archive.Close()
	}
	return archive, server.URL + "/v1/pages", archiveDir, flaky, cleanup
}

func reopen(t *testing.T, archive *store.Archive, dir string) *store.Archive {
	t.Helper()
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func TestExportTaskResumesWithOriginalRequestAfterRestart(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	server := httptest.NewServer(receiver.Handler())
	defer server.Close()
	targetURL := server.URL + "/v1/pages"

	for n := uint64(1); n <= 3; n++ {
		writeTrace(t, archive, n)
	}
	cut := uint64(3)
	request := Request{TaskID: "nightly", Target: "local", Limit: 1}
	sender, err := NewSender(archive, []Target{{Name: "local", URL: targetURL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, err := sender.Deliver(context.Background(), request)
	if err != nil || first.Ack == nil || first.Complete || first.TaskID != "nightly" {
		t.Fatalf("first: %+v %v", first, err)
	}
	if first.Page.Generation != cut {
		t.Fatalf("task pinned generation %d, want %d", first.Page.Generation, cut)
	}

	// A new trace arrives after the task began. It must not be folded into the
	// resumed task; only a fresh task may observe it.
	writeTrace(t, archive, 4)

	// Restart: close and reopen the archive, then replay the same request with
	// the original target, filters and pinned generation.
	archive = reopen(t, archive, dir)
	defer archive.Close()
	sender, err = NewSender(archive, []Target{{Name: "local", URL: targetURL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := sender.Deliver(context.Background(), request)
	if err != nil || second.Ack == nil || !second.Resumed {
		t.Fatalf("second: %+v %v", second, err)
	}
	if second.Page.Generation != cut {
		t.Fatalf("resumed generation %d, want %d", second.Page.Generation, cut)
	}
	if second.Page.After != first.Page.Next {
		t.Fatalf("resume cursor %s, want %s", second.Page.After, first.Page.Next)
	}
	third, err := sender.Deliver(context.Background(), request)
	if err != nil || third.Ack == nil || !third.Complete {
		t.Fatalf("third: %+v %v", third, err)
	}

	task, ok, err := archive.ExportTask("nightly")
	if err != nil || !ok || !task.Complete || task.Pages != 3 || task.Pending != nil {
		t.Fatalf("task: %+v %v %v", task, ok, err)
	}
	// The late trace belongs only to a task started after it committed.
	fresh, err := sender.Deliver(context.Background(), Request{TaskID: "later", Target: "local", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(fresh.Page.Traces) != 4 || fresh.Page.Traces[3].ID != fmt.Sprintf("%032x", 4) {
		t.Fatalf("fresh task must see the late trace: %+v", fresh.Page)
	}
	if fresh.Page.Generation <= cut {
		t.Fatalf("fresh task pinned %d, want a cut after %d", fresh.Page.Generation, cut)
	}
}

func TestExportTaskBackfillsDurablePageLostFromLocalConfirmation(t *testing.T) {
	archive, targetURL, dir, flaky, cleanup := newResumeFixture(t)
	defer cleanup()

	for n := uint64(1); n <= 2; n++ {
		writeTrace(t, archive, n)
	}
	sender, err := NewSender(archive, []Target{{Name: "local", URL: targetURL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := Request{TaskID: "backfill", Target: "local", Limit: 1}

	flaky.setDrop(true)
	if _, err := sender.Deliver(context.Background(), request); !errors.Is(err, ErrDestination) {
		t.Fatalf("expected a lost acknowledgment, got %v", err)
	}
	flaky.setDrop(false)

	// The page is durable at the destination but unconfirmed locally, and an
	// in-flight marker records the exact page for recovery.
	task, ok, err := archive.ExportTask("backfill")
	if err != nil || !ok || task.Pending == nil || task.Cursor != task.After {
		t.Fatalf("pending state: %+v %v %v", task, ok, err)
	}
	pendingID := task.Pending.PageID
	if _, confirmed, err := archive.HasDelivery("local", pendingID); err != nil || confirmed {
		t.Fatalf("page must not be locally confirmed yet: %v %v", confirmed, err)
	}

	// Restart the sender without changing anything, then resume.
	archive = reopen(t, archive, dir)
	defer archive.Close()
	sender, err = NewSender(archive, []Target{{Name: "local", URL: targetURL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := sender.ResumeTask(context.Background(), "backfill")
	if err != nil || !resumed.Backfilled {
		t.Fatalf("backfill: %+v %v", resumed, err)
	}
	// The original verifiable receipt is recorded byte for byte.
	recorded, ok, err := archive.HasDelivery("local", pendingID)
	if err != nil || !ok || recorded.Receipt != acknowledgment(pendingID).Receipt {
		t.Fatalf("backfilled receipt: %+v %v %v", recorded, ok, err)
	}
	// Exactly one page was durably transmitted: the backfill did not resend it.
	deliveries, err := archive.Deliveries("local")
	if err != nil || len(deliveries) != 1 || deliveries[0].PageID != pendingID {
		t.Fatalf("deliveries after backfill: %+v %v", deliveries, err)
	}

	// The task continues with only the remaining unconfirmed page.
	final, err := sender.ResumeTask(context.Background(), "backfill")
	if err != nil || !final.Complete || final.Backfilled {
		t.Fatalf("final: %+v %v", final, err)
	}
	task, _, _ = archive.ExportTask("backfill")
	if !task.Complete || task.Pages != 2 {
		t.Fatalf("completed task: %+v", task)
	}
}

func TestExportTaskBackfillIsIdempotent(t *testing.T) {
	archive, targetURL, _, flaky, cleanup := newResumeFixture(t)
	defer cleanup()

	writeTrace(t, archive, 1)
	sender, err := NewSender(archive, []Target{{Name: "local", URL: targetURL}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := Request{TaskID: "repeat", Target: "local", Limit: 1}

	flaky.setDrop(true)
	if _, err := sender.Deliver(context.Background(), request); !errors.Is(err, ErrDestination) {
		t.Fatalf("expected a lost acknowledgment, got %v", err)
	}
	flaky.setDrop(false)

	task, _, _ := archive.ExportTask("repeat")
	pendingID := task.Pending.PageID
	// The destination remains durable: a readback verifies the original page
	// and backfills from its receipt, never a resend.
	backfilled, err := sender.ResumeTask(context.Background(), "repeat")
	if err != nil || !backfilled.Backfilled || !backfilled.Complete {
		t.Fatalf("durable page: %+v %v", backfilled, err)
	}
	if recorded, ok, err := archive.HasDelivery("local", pendingID); err != nil || !ok ||
		recorded.Receipt != acknowledgment(pendingID).Receipt {
		t.Fatalf("receipt: %+v %v %v", recorded, ok, err)
	}
	if again, err := sender.ResumeTask(context.Background(), "repeat"); err != nil ||
		again.Backfilled || !again.Complete {
		t.Fatalf("second resume: %+v %v", again, err)
	}
}

// scriptedReceiver lets a test choose exactly what a readback returns while
// still durably storing posted pages through the real receiver.
type scriptedReceiver struct {
	*Receiver
	mu    sync.Mutex
	mode  string
	drop  bool
	posts []string
}

func (s *scriptedReceiver) configure(mode string, drop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode, s.drop = mode, drop
}

func (s *scriptedReceiver) posted() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.posts...)
}

func (s *scriptedReceiver) handler() http.Handler {
	base := s.Receiver.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		mode, drop := s.mode, s.drop
		s.mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/v1/pages" {
			probe := httptest.NewRecorder()
			body, _ := io.ReadAll(r.Body)
			post := r.Clone(r.Context())
			post.Body = io.NopCloser(bytes.NewReader(body))
			base.ServeHTTP(probe, post)
			s.mu.Lock()
			var stored Page
			_ = json.Unmarshal(body, &stored)
			s.posts = append(s.posts, stored.ID)
			s.mu.Unlock()
			if !drop || probe.Code >= 300 {
				for key, values := range probe.Header() {
					w.Header()[key] = values
				}
				w.WriteHeader(probe.Code)
				_, _ = w.Write(probe.Body.Bytes())
				return
			}
			// The page is durable, but the sender never observes the receipt.
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/v1/pages/") ||
			mode == "" || mode == "durable" {
			base.ServeHTTP(w, r)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/v1/pages/")
		original, err := s.Receiver.read(id)
		switch mode {
		case "wrong-receipt":
			writeResponse(w, http.StatusOK, Received{
				Page: original.Page, Ack: Acknowledgment{PageID: id, Receipt: "not-the-original"},
			})
		case "absent":
			writeResponse(w, http.StatusOK, Received{
				Page: Page{ID: id}, Ack: Acknowledgment{PageID: id}, Status: StatusAbsent,
			})
		case "unavailable":
			writeResponse(w, http.StatusServiceUnavailable, map[string]string{"error": "unavailable"})
		default:
			_ = err
			writeResponse(w, http.StatusInternalServerError, map[string]string{"error": "bad mode"})
		}
	})
}

func newScriptedFixture(t *testing.T) (*store.Archive, *Sender, *scriptedReceiver, func()) {
	t.Helper()
	archive, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := OpenReceiver(t.TempDir())
	if err != nil {
		_ = archive.Close()
		t.Fatal(err)
	}
	scripted := &scriptedReceiver{Receiver: receiver}
	server := httptest.NewServer(scripted.handler())
	sender, err := NewSender(archive, []Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		server.Close()
		_ = receiver.Close()
		_ = archive.Close()
		t.Fatal(err)
	}
	writeTrace(t, archive, 1)
	return archive, sender, scripted, func() {
		server.Close()
		_ = receiver.Close()
		_ = archive.Close()
	}
}

// deliverThenLoseAck leaves the task with a durably accepted page whose local
// confirmation was never recorded.
func deliverThenLoseAck(t *testing.T, archive *store.Archive, sender *Sender, scripted *scriptedReceiver) store.ExportTask {
	t.Helper()
	scripted.configure("", true)
	request := Request{TaskID: "hold", Target: "local", Limit: 1}
	if _, err := sender.Deliver(context.Background(), request); !errors.Is(err, ErrDestination) {
		t.Fatalf("expected a lost acknowledgment, got %v", err)
	}
	scripted.configure("", false)
	task, ok, err := archive.ExportTask("hold")
	if err != nil || !ok || task.Pending == nil {
		t.Fatalf("in-flight task: %+v %v %v", task, ok, err)
	}
	return task
}

func TestExportTaskHoldsPositionWhenReceiptIsUnverifiable(t *testing.T) {
	for _, mode := range []string{"wrong-receipt", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			archive, sender, scripted, cleanup := newScriptedFixture(t)
			defer cleanup()
			before := deliverThenLoseAck(t, archive, sender, scripted)
			scripted.configure(mode, false)
			if _, err := sender.ResumeTask(context.Background(), "hold"); err == nil {
				t.Fatalf("%s: resume must not advance an unverifiable page", mode)
			}
			after, _, _ := archive.ExportTask("hold")
			if after.Cursor != before.Cursor || after.Pages != before.Pages ||
				after.Pending == nil || after.Pending.PageID != before.Pending.PageID {
				t.Fatalf("%s: task moved: before=%+v after=%+v", mode, before, after)
			}
			if deliveries, err := archive.Deliveries("local"); err != nil || len(deliveries) != 0 {
				t.Fatalf("%s: a page was confirmed from an unverifiable receipt: %+v %v", mode, deliveries, err)
			}
		})
	}
}

func TestExportTaskResendsOnlyExplicitAbsence(t *testing.T) {
	archive, sender, scripted, cleanup := newScriptedFixture(t)
	defer cleanup()
	before := deliverThenLoseAck(t, archive, sender, scripted)
	scripted.configure("absent", false)

	resumed, err := sender.ResumeTask(context.Background(), "hold")
	if err != nil || resumed.Backfilled || resumed.Ack == nil || !resumed.Complete {
		t.Fatalf("resend: %+v %v", resumed, err)
	}
	if resumed.Page.ID != before.Pending.PageID {
		t.Fatalf("resent page %s, want %s", resumed.Page.ID, before.Pending.PageID)
	}
	// The page was posted twice: once with the lost acknowledgment, once for
	// the explicit-absence resend. The receiver's idempotency collapsed them
	// into one durable copy.
	posts := scripted.posted()
	if len(posts) != 2 || posts[0] != before.Pending.PageID || posts[1] != before.Pending.PageID {
		t.Fatalf("posts: %v", posts)
	}
	after, _, _ := archive.ExportTask("hold")
	if !after.Complete || after.Pages != 1 || after.Pending != nil {
		t.Fatalf("complete task: %+v", after)
	}
	// The final receipt is the destination's original, verifiable one.
	recorded, ok, err := archive.HasDelivery("local", before.Pending.PageID)
	if err != nil || !ok || recorded.Receipt != acknowledgment(before.Pending.PageID).Receipt {
		t.Fatalf("receipt: %+v %v %v", recorded, ok, err)
	}
}

func TestExportTaskRecoversAfterCrashBetweenAcceptAndConfirmation(t *testing.T) {
	dir := t.TempDir()
	var archive *store.Archive
	// The confirmation transaction fails before it is appended, so the
	// receiver durably holds the page while the collector does not.
	triggered := false
	fault := func(event store.Event) error {
		if !triggered && event.Stage == store.BeforeAppend && event.Kind == store.DeliveryRecord {
			triggered = true
			return errors.New("controlled crash")
		}
		return nil
	}
	archive, err := store.Open(dir, store.Options{Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(receiver.Handler())
	defer server.Close()
	sender, err := NewSender(archive, []Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for n := uint64(1); n <= 2; n++ {
		writeTrace(t, archive, n)
	}
	request := Request{TaskID: "crash", Target: "local", Limit: 1}
	if _, err := sender.Deliver(context.Background(), request); err == nil {
		t.Fatal("expected the confirmation transaction to fail")
	}
	task, ok, err := archive.ExportTask("crash")
	if err != nil || !ok || task.Pending == nil || task.Cursor != task.After {
		t.Fatalf("in-flight marker: %+v %v %v", task, ok, err)
	}
	pendingID := task.Pending.PageID
	if _, confirmed, err := archive.HasDelivery("local", pendingID); err != nil || confirmed {
		t.Fatalf("page must not be locally confirmed: %v %v", confirmed, err)
	}

	// Restart cleanly and resume.
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	sender, err = NewSender(archive, []Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := sender.ResumeTask(context.Background(), "crash")
	if err != nil || !resumed.Backfilled || resumed.Page.ID != pendingID {
		t.Fatalf("resume: %+v %v", resumed, err)
	}
	if recorded, ok, err := archive.HasDelivery("local", pendingID); err != nil || !ok ||
		recorded.Receipt != acknowledgment(pendingID).Receipt {
		t.Fatalf("backfilled receipt: %+v %v %v", recorded, ok, err)
	}
	// The remaining page is delivered normally and completes the task.
	final, err := sender.ResumeTask(context.Background(), "crash")
	if err != nil || !final.Complete || final.Backfilled {
		t.Fatalf("final: %+v %v", final, err)
	}
	recorded, ok, err := archive.HasDelivery("local", pendingID)
	if err != nil || !ok || recorded.Receipt != acknowledgment(pendingID).Receipt {
		t.Fatalf("backfilled receipt: %+v %v %v", recorded, ok, err)
	}
	if saved, err := receiver.read(pendingID); err != nil || saved.Ack.Receipt != acknowledgment(pendingID).Receipt {
		t.Fatalf("receiver copy: %+v %v", saved, err)
	}
}
