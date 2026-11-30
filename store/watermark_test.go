package store_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	"spanfoundry/exporter"
	"spanfoundry/query"
	"spanfoundry/store"
)

type watermarkHarness struct {
	archive     *store.Archive
	sender      *exporter.Sender
	receiver    *exporter.Receiver
	server      *httptest.Server
	archiveDir  string
	receiverDir string
	segmentSize int64
}

func newWatermarkHarness(t *testing.T, segmentBytes int64) *watermarkHarness {
	t.Helper()
	h := &watermarkHarness{archiveDir: t.TempDir(), receiverDir: t.TempDir(), segmentSize: segmentBytes}
	if err := h.open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	return h
}

func (h *watermarkHarness) open() error {
	archive, err := store.Open(h.archiveDir, store.Options{SegmentBytes: h.segmentSize})
	if err != nil {
		return err
	}
	receiver, err := exporter.OpenReceiver(h.receiverDir)
	if err != nil {
		_ = archive.Close()
		return err
	}
	server := httptest.NewServer(receiver.Handler())
	sender, err := exporter.NewSender(archive, []exporter.Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		server.Close()
		_ = receiver.Close()
		_ = archive.Close()
		return err
	}
	h.archive, h.receiver, h.server, h.sender = archive, receiver, server, sender
	return nil
}

func (h *watermarkHarness) close() {
	if h.server != nil {
		h.server.Close()
		h.server = nil
	}
	if h.receiver != nil {
		_ = h.receiver.Close()
		h.receiver = nil
	}
	if h.archive != nil {
		_ = h.archive.Close()
		h.archive = nil
	}
}

func addTrace(t *testing.T, archive *store.Archive, n uint64) uint64 {
	t.Helper()
	receipt, err := archive.Accept(incoming(n, span("edge", n, 1, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return receipt.Generation
}

func traceID(n uint64) string {
	return fmt.Sprintf("%032x", n)
}

// traceSegment resolves the physical segment holding a trace's revision at a
// cut, reading the archived location rather than trusting the watermark.
func traceSegment(t *testing.T, archive *store.Archive, n uint64, cut uint64) int {
	t.Helper()
	view, err := archive.Snapshot(cut)
	if err != nil {
		t.Fatal(err)
	}
	history, err := view.History(traceID(n))
	if err != nil {
		t.Fatal(err)
	}
	revision := history[len(history)-1]
	_, location, err := archive.Record(revision)
	if err != nil {
		t.Fatal(err)
	}
	var segment int
	if _, err := fmt.Sscanf(location.File, "segment-%08d.v1", &segment); err != nil {
		t.Fatalf("segment name %q: %v", location.File, err)
	}
	return segment
}

func segmentLayout(t *testing.T, archive *store.Archive, traces int, cut uint64) []int {
	t.Helper()
	layout := make([]int, traces+1)
	for n := 1; n <= traces; n++ {
		layout[n] = traceSegment(t, archive, uint64(n), cut)
	}
	return layout
}

func TestSwitchConvertsConfirmedPrefixToSegmentWatermarks(t *testing.T) {
	h := newWatermarkHarness(t, 1500)
	var cut uint64
	for n := uint64(1); n <= 8; n++ {
		cut = addTrace(t, h.archive, n)
	}
	layout := segmentLayout(t, h.archive, 8, cut)
	segments := map[int]bool{}
	for n := 1; n <= 8; n++ {
		segments[layout[n]] = true
	}
	if len(segments) < 3 {
		t.Fatalf("fixture needs several segments, got %v", layout)
	}
	// Pick a prefix that stops in the middle of a segment: the last confirmed
	// trace shares its segment with the first unconfirmed trace.
	prefix := 0
	for n := 1; n < 8; n++ {
		if layout[n] == layout[n+1] {
			prefix = n
			break
		}
	}
	if prefix == 0 {
		t.Fatalf("fixture has no shared segment, got %v", layout)
	}

	first, err := h.sender.Deliver(context.Background(), exporter.Request{Target: "local", Generation: cut, Limit: prefix})
	if err != nil || first.Ack == nil {
		t.Fatalf("legacy prefix: %+v %v", first, err)
	}
	if first.Page.Next != traceID(uint64(prefix)) || first.Page.More != (prefix < 8) {
		t.Fatalf("legacy prefix page: %+v", first.Page)
	}
	firstPageID, firstReceipt := first.Page.ID, first.Ack.Receipt

	result, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: cut})
	if err != nil || !result.Switched || result.Watermark.Generation != cut {
		t.Fatalf("switch: %+v %v", result, err)
	}
	watermark := result.Watermark
	if watermark.Next != traceID(uint64(prefix)) || watermark.PrefixNext != watermark.Next {
		t.Fatalf("converted cursor: %+v", watermark)
	}

	// The segment positions must describe exactly the confirmed prefix.
	expected := make(map[int]store.SegmentWatermark)
	for n := 1; n <= prefix; n++ {
		entry := expected[layout[n]]
		entry.Segment = layout[n]
		entry.Last = traceID(uint64(n))
		entry.Count++
		expected[layout[n]] = entry
	}
	if len(watermark.Segments) != len(expected) {
		t.Fatalf("segment count %d, want %d: %+v", len(watermark.Segments), len(expected), watermark.Segments)
	}
	for _, entry := range watermark.Segments {
		if want := expected[entry.Segment]; entry != want {
			t.Fatalf("segment %d = %+v, want %+v", entry.Segment, entry, want)
		}
	}
	// The old cursor stopped inside a segment; only the confirmed position is
	// marked, not the end of that segment.
	shared := layout[prefix]
	if last := expected[shared]; last.Last != traceID(uint64(prefix)) {
		t.Fatalf("mid-segment entry %+v", last)
	}

	// Continuation after the switch resumes in v1 lexical trace order.
	final, err := h.sender.Deliver(context.Background(), exporter.Request{
		Target: "local", Generation: cut, After: watermark.Next, Limit: exporter.MaxPageSize,
	})
	if err != nil || final.Ack == nil {
		t.Fatalf("continuation: %+v %v", final, err)
	}
	want := make([]string, 0, 8-prefix)
	for n := prefix + 1; n <= 8; n++ {
		want = append(want, traceID(uint64(n)))
	}
	got := make([]string, 0, len(final.Page.Traces))
	for _, trace := range final.Page.Traces {
		got = append(got, trace.ID)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("continuation order %v, want %v", got, want)
	}
	if final.Watermark == nil || final.Watermark.Next != traceID(8) {
		t.Fatalf("advanced watermark: %+v", final.Watermark)
	}
	total := 0
	for _, entry := range final.Watermark.Segments {
		total += entry.Count
	}
	if total != 8 {
		t.Fatalf("confirmed traces %d, want 8", total)
	}
	if final.Watermark.PrefixNext != watermark.PrefixNext {
		t.Fatalf("switch position changed: %+v", final.Watermark)
	}

	// Repeated delivery of the same page stays idempotent.
	again, err := h.sender.Deliver(context.Background(), exporter.Request{
		Target: "local", Generation: cut, After: watermark.Next, Limit: exporter.MaxPageSize,
	})
	if err != nil || !again.AlreadyConfirmed || again.Ack == nil || again.Ack.PageID != final.Page.ID {
		t.Fatalf("repeat continuation: %+v %v", again, err)
	}

	// The conversion and its receipts survive reopening the archive.
	h.close()
	if err := h.open(); err != nil {
		t.Fatal(err)
	}
	reopened := h.archive

	stored, installed, err := reopened.Watermark("local")
	if err != nil || !installed || stored.Next != traceID(8) || !sameSegments(stored, *final.Watermark) {
		t.Fatalf("reopened watermark: %+v %v", stored, err)
	}
	deliveries, err := reopened.Deliveries("local")
	if err != nil || len(deliveries) != 2 {
		t.Fatalf("reopened deliveries: %+v %v", deliveries, err)
	}
	if deliveries[0].PageID != firstPageID || deliveries[0].Receipt != firstReceipt {
		t.Fatalf("original receipt changed: %+v", deliveries[0])
	}
	checkpoint, err := reopened.Checkpoint("local")
	if err != nil || checkpoint.PageID != final.Page.ID || checkpoint.Next != traceID(8) {
		t.Fatalf("reopened checkpoint: %+v %v", checkpoint, err)
	}
	report, err := reopened.Verify(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.WatermarkTargets) != 1 || report.WatermarkTargets[0] != "local" {
		t.Fatalf("audit watermark targets: %+v", report.WatermarkTargets)
	}
}

func sameSegments(a, b store.Watermark) bool {
	if len(a.Segments) != len(b.Segments) {
		return false
	}
	for i := range a.Segments {
		if a.Segments[i] != b.Segments[i] {
			return false
		}
	}
	return true
}

func TestSwitchRefusesConditionsThatDoNotMatchThePrefix(t *testing.T) {
	h := newWatermarkHarness(t, 1500)
	var cut uint64
	for n := uint64(1); n <= 4; n++ {
		cut = addTrace(t, h.archive, n)
	}
	page, err := h.sender.Deliver(context.Background(), exporter.Request{Target: "local", Generation: cut, Limit: 2})
	if err != nil || page.Ack == nil {
		t.Fatal(err)
	}
	from := int64(20)

	cases := []struct {
		name    string
		request exporter.SwitchRequest
	}{
		{"cursor before the confirmed start", exporter.SwitchRequest{Target: "local", Generation: cut, After: traceID(1)}},
		{"cursor after the confirmed start", exporter.SwitchRequest{Target: "local", Generation: cut, After: page.Page.Next}},
		{"service the prefix never carried", exporter.SwitchRequest{Target: "local", Generation: cut, Service: "elsewhere"}},
		{"window excluding the confirmed first trace", exporter.SwitchRequest{Target: "local", Generation: cut, Window: query.Window{From: &from}}},
		{"read cut ahead of the confirmed pages", exporter.SwitchRequest{Target: "local", Generation: cut + 1}},
		{"unknown target", exporter.SwitchRequest{Target: "other", Generation: cut}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, err := h.sender.Switch(test.request); !errors.Is(err, store.ErrWatermarkMismatch) && !errors.Is(err, exporter.ErrTarget) {
				t.Fatalf("switch accepted a mismatched condition: %v", err)
			}
			if _, installed, err := h.archive.Watermark("local"); err != nil || installed {
				t.Fatalf("mismatched switch installed a watermark: %v %v", installed, err)
			}
		})
	}

	// The exact original conditions convert.
	ok, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: cut})
	if err != nil || !ok.Switched {
		t.Fatalf("valid switch: %+v %v", ok, err)
	}
	// Repeating the same conversion is a read, not a write.
	again, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: cut})
	if err != nil || again.Switched || again.CommitGeneration != ok.CommitGeneration {
		t.Fatalf("repeat switch: %+v %v", again, err)
	}
	stored, _, err := h.archive.Watermark("local")
	if err != nil || !sameSegments(stored, again.Watermark) || stored.Next != stored.PrefixNext {
		t.Fatalf("repeat switch changed the watermark: %+v %v", stored, err)
	}
	// A different original cursor conflicts with the installed switch.
	if _, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: cut, After: traceID(1)}); !errors.Is(err, store.ErrWatermarkConflict) {
		t.Fatalf("conflicting switch: %v", err)
	}
}

func TestSwitchRequiresTargetConfirmation(t *testing.T) {
	h := newWatermarkHarness(t, 0)
	addTrace(t, h.archive, 1)
	if _, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: 1}); !errors.Is(err, store.ErrWatermarkMismatch) {
		t.Fatalf("switch without a confirmed prefix: %v", err)
	}
}

func TestInterruptedSwitchResumesAndKeepsReceipts(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{SegmentBytes: 1500})
	if err != nil {
		t.Fatal(err)
	}
	h := &watermarkHarness{archive: archive}
	t.Cleanup(h.close)
	receiver, err := exporter.OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(receiver.Handler())
	sender, err := exporter.NewSender(archive, []exporter.Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var cut uint64
	for n := uint64(1); n <= 4; n++ {
		cut = addTrace(t, archive, n)
	}
	page, err := sender.Deliver(context.Background(), exporter.Request{Target: "local", Generation: cut, Limit: 2})
	if err != nil || page.Ack == nil {
		t.Fatal(err)
	}
	pageID, receipt := page.Page.ID, page.Ack.Receipt
	status, err := archive.Status()
	if err != nil {
		t.Fatal(err)
	}
	switchGeneration := status.Generation + 1
	server.Close()
	if err := receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}

	injected := errors.New("controlled interruption")
	fired := false
	fault := func(event store.Event) error {
		if !fired && event.Kind == store.WatermarkRecord && event.Stage == store.BeforeSync && event.Generation == switchGeneration {
			fired = true
			return injected
		}
		return nil
	}
	archive, err = store.Open(dir, store.Options{SegmentBytes: 1500, Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	h.archive = archive
	if _, _, _, err := archive.Switch(store.SwitchRequest{Target: "local", Generation: cut}); !errors.Is(err, injected) {
		t.Fatalf("interrupted switch: %v", err)
	}
	if _, installed, err := archive.Watermark("local"); err != nil || installed {
		t.Fatalf("interrupted switch left a watermark: %v %v", installed, err)
	}
	deliveries, err := archive.Deliveries("local")
	if err != nil || len(deliveries) != 1 || deliveries[0].PageID != pageID || deliveries[0].Receipt != receipt {
		t.Fatalf("receipts unreadable after interruption: %+v %v", deliveries, err)
	}

	watermark, generation, switched, err := archive.Switch(store.SwitchRequest{Target: "local", Generation: cut})
	if err != nil || !switched || generation != switchGeneration || watermark.Next != traceID(2) {
		t.Fatalf("rerun switch: %+v %d %v %v", watermark, generation, switched, err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	stored, installed, err := archive.Watermark("local")
	if err != nil || !installed || !sameSegments(stored, watermark) {
		t.Fatalf("watermark after reopen: %+v %v", stored, err)
	}
	deliveries, err = archive.Deliveries("local")
	if err != nil || len(deliveries) != 1 || deliveries[0].PageID != pageID || deliveries[0].Receipt != receipt {
		t.Fatalf("receipts after reopen: %+v %v", deliveries, err)
	}
	if _, err := archive.Verify(0); err != nil {
		t.Fatal(err)
	}
}

func TestSwitchCommittedBeforeResponseIsRecognized(t *testing.T) {
	dir := t.TempDir()
	archive, err := store.Open(dir, store.Options{SegmentBytes: 1500})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := exporter.OpenReceiver(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(receiver.Handler())
	defer server.Close()
	defer receiver.Close()
	sender, err := exporter.NewSender(archive, []exporter.Target{{Name: "local", URL: server.URL + "/v1/pages"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var cut uint64
	for n := uint64(1); n <= 3; n++ {
		cut = addTrace(t, archive, n)
	}
	if _, err := sender.Deliver(context.Background(), exporter.Request{Target: "local", Generation: cut, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	status, _ := archive.Status()
	switchGeneration := status.Generation + 1
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	fault := func(event store.Event) error {
		if event.Kind == store.WatermarkRecord && event.Stage == store.AfterSync && event.Generation == switchGeneration {
			return errors.New("controlled post-sync interruption")
		}
		return nil
	}
	archive, err = store.Open(dir, store.Options{SegmentBytes: 1500, Fault: fault})
	if err != nil {
		t.Fatal(err)
	}
	watermark, _, _, err := archive.Switch(store.SwitchRequest{Target: "local", Generation: cut})
	if !errors.Is(err, store.ErrAlreadyCommitted) {
		t.Fatalf("committed switch: %v", err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err = store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	stored, installed, err := archive.Watermark("local")
	if err != nil || !installed || !sameSegments(stored, watermark) || stored.Next != traceID(1) {
		t.Fatalf("reopened committed switch: %+v %v", stored, err)
	}
	if _, err := archive.Verify(0); err != nil {
		t.Fatal(err)
	}
}

func TestAdvanceRequiresContinuationAndNoBypass(t *testing.T) {
	h := newWatermarkHarness(t, 1500)
	var cut uint64
	for n := uint64(1); n <= 4; n++ {
		cut = addTrace(t, h.archive, n)
	}
	page, err := h.sender.Deliver(context.Background(), exporter.Request{Target: "local", Generation: cut, Limit: 1})
	if err != nil || page.Ack == nil {
		t.Fatal(err)
	}
	result, err := h.sender.Switch(exporter.SwitchRequest{Target: "local", Generation: cut})
	if err != nil {
		t.Fatal(err)
	}
	watermark := result.Watermark

	// A plain delivery confirmation cannot bypass the installed watermark.
	if _, err := h.archive.Confirm(store.Delivery{
		Target: "local", PageID: "later-page", Receipt: "receipt",
		After: watermark.Next, Next: traceID(2), Generation: cut, TraceIDs: []string{traceID(2)},
	}); !errors.Is(err, store.ErrWatermarkRequired) {
		t.Fatalf("bypassing confirm: %v", err)
	}

	// An advance must start exactly at the continuation position.
	if _, _, err := h.archive.Advance(store.Delivery{
		Target: "local", PageID: "skip-page", Receipt: "receipt",
		After: traceID(1), Next: traceID(3), Generation: cut, TraceIDs: []string{traceID(3)},
	}); !errors.Is(err, store.ErrWatermarkGap) {
		t.Fatalf("advance from the wrong cursor: %v", err)
	}
	// A page that replays a confirmed trace is refused.
	if _, _, err := h.archive.Advance(store.Delivery{
		Target: "local", PageID: "replay-page", Receipt: "receipt",
		After: watermark.Next, Next: traceID(2), Generation: cut, TraceIDs: []string{traceID(1), traceID(2)},
	}); !errors.Is(err, store.ErrWatermarkGap) {
		t.Fatalf("advance replaying a confirmed trace: %v", err)
	}
	// A valid advance moves the watermark and is idempotent afterwards.
	position, advanced, err := h.archive.Advance(store.Delivery{
		Target: "local", PageID: "valid-page", Receipt: "receipt",
		After: watermark.Next, Next: traceID(2), Generation: cut, TraceIDs: []string{traceID(2)},
	})
	if err != nil || position == 0 || advanced.Next != traceID(2) {
		t.Fatalf("valid advance: %+v %d %v", advanced, position, err)
	}
	again, repeated, err := h.archive.Advance(store.Delivery{
		Target: "local", PageID: "valid-page", Receipt: "receipt",
		After: watermark.Next, Next: traceID(2), Generation: cut, TraceIDs: []string{traceID(2)},
	})
	if err != nil || again != position || repeated.Next != traceID(2) {
		t.Fatalf("repeated advance: %+v %d %v", repeated, again, err)
	}
}
