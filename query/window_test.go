package query

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

// historyService alternates two services so a service filter is observable.
func historyService(i int) string {
	if i%2 == 0 {
		return "main"
	}
	return "other"
}

func addHistory(t *testing.T, writer *store.Archive, first, last int) {
	t.Helper()
	for i := first; i <= last; i++ {
		s := querySpan(1, historyService(i), int64(i)*100, int64(i)*100+25, nil)
		s.Source = "edge"
		s.TraceID = fmt.Sprintf("%032x", i)
		if _, err := writer.Accept(intake.Batch{Source: "edge", Sequence: uint64(i), Spans: []assemble.Span{s}}); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
}

// referenceList reproduces the list contract by reading every visible frame,
// i.e. the pre-index scan. It is the behaviour the prefiltered scan must
// match exactly for pages, cursor, and order.
func referenceList(t *testing.T, archive *store.Archive, request ListRequest) ([]string, string) {
	t.Helper()
	snapshot, err := archive.Snapshot(request.Generation)
	if err != nil {
		t.Fatal(err)
	}
	var (
		ids  []string
		next string
	)
	_, err = snapshot.ScanContext(context.Background(), request.After, func(trace store.Trace) bool {
		if (request.KeptOnly && !trace.Keep) || !request.Window.Contains(trace.Revision.Members[0].Start) {
			return true
		}
		graph, err := assemble.Build(trace.Revision)
		if err != nil {
			t.Fatalf("reference build: %v", err)
		}
		info := graph.Summary()
		if request.Service != "" && !slices.Contains(info.Services, request.Service) {
			return true
		}
		if len(ids) == request.Limit {
			next = ids[len(ids)-1]
			return false
		}
		ids = append(ids, trace.Revision.TraceID)
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return ids, next
}

type pageProof struct {
	frames int
	bytes  int64
	pages  int
}

// paginate drives List to completion and checks every page against the
// full-scan reference. keepBound enforces the read budget per request.
func paginate(t *testing.T, reader *Service, archive *store.Archive, request ListRequest, keepBound int) pageProof {
	t.Helper()
	var proof pageProof
	after := request.After
	for {
		page := request
		page.After = after
		view, err := reader.List(page)
		if err != nil {
			t.Fatal(err)
		}
		wantIDs, wantNext := referenceList(t, archive, page)
		gotIDs := make([]string, 0, len(view.Items))
		for _, item := range view.Items {
			gotIDs = append(gotIDs, item.ID)
		}
		if !slices.Equal(gotIDs, wantIDs) || view.Next != wantNext {
			t.Fatalf("page after %q: got %v next %q, want %v next %q", after, gotIDs, view.Next, wantIDs, wantNext)
		}
		// Every listed trace must fall inside the same window and service
		// filter that the reference used.
		for _, item := range view.Items {
			if !request.Window.Contains(item.Summary.Start) {
				t.Fatalf("item %s outside window: %+v", item.ID, item.Summary)
			}
		}
		proof.frames += view.Read.Frames
		proof.bytes += view.Read.Bytes
		proof.pages++
		if view.Read.Frames > keepBound {
			t.Fatalf("page after %q read %d frames, budget %d", after, view.Read.Frames, keepBound)
		}
		if view.Next == "" {
			return proof
		}
		after = view.Next
	}
}

func TestLongHistoryWindowReadsOnlyCandidates(t *testing.T) {
	const total = 512
	dir := t.TempDir()
	writer, err := store.Open(dir, store.Options{SegmentBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	addHistory(t, writer, 1, total)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	status, err := reader.Status()
	if err != nil {
		t.Fatal(err)
	}
	service := New(reader)

	from, until := int64(49000), int64(49700)
	window := Window{From: &from, Until: &until}

	// Adjacent hits 490..496 (seven traces) inside a 512-frame history.
	store.ResetObservedReads()
	view, err := service.List(ListRequest{Generation: total, Window: window, Limit: 16})
	if err != nil {
		t.Fatal(err)
	}
	observed := store.ObserveReads()
	if observed.Frames != view.Read.Frames || observed.Bytes != view.Read.Bytes {
		t.Fatalf("reported read %d frames/%d bytes but decoded %d/%d",
			view.Read.Frames, view.Read.Bytes, observed.Frames, observed.Bytes)
	}
	if len(view.Items) != 7 || view.Items[0].ID != fmt.Sprintf("%032x", 490) ||
		view.Items[6].ID != fmt.Sprintf("%032x", 496) {
		t.Fatalf("window hits: %+v", view.Items)
	}
	budget := total / 8
	if view.Read.Frames > budget {
		t.Fatalf("read %d frames, budget %d of %d candidates", view.Read.Frames, budget, total)
	}
	if view.Read.Bytes*8 > status.Bytes {
		t.Fatalf("read %d bytes of %d archive bytes", view.Read.Bytes, status.Bytes)
	}
	t.Logf("latest-window generation=%d candidates=%d hits=%d frames=%d bytes=%d archiveBytes=%d",
		view.Generation, total, len(view.Items), view.Read.Frames, view.Read.Bytes, status.Bytes)

	// Paged reads, a fixed older generation, and a service filter must match
	// the full scan page for page while staying under the frame budget.
	for _, request := range []ListRequest{
		{Generation: total, Window: window, Limit: 3},
		{Generation: total, Window: window, Limit: 2, Service: "main"},
		{Generation: total, Window: window, Limit: 4, KeptOnly: true},
	} {
		proof := paginate(t, service, reader, request, budget)
		t.Logf("paged limit=%d service=%q pages=%d frames=%d bytes=%d",
			request.Limit, request.Service, proof.pages, proof.frames, proof.bytes)
	}

	// Generation 300 exposes only traces 1..300. Its own adjacent window is
	// checked against the full scan as well.
	oldFrom, oldUntil := int64(29000), int64(29700)
	oldProof := paginate(t, service, reader,
		ListRequest{Generation: 300, Window: Window{From: &oldFrom, Until: &oldUntil}, Limit: 16}, budget)
	if oldProof.frames == 0 || oldProof.frames > budget {
		t.Fatalf("old generation frames %d", oldProof.frames)
	}
	t.Logf("old generation=300 frames=%d bytes=%d", oldProof.frames, oldProof.bytes)
}

func TestLateEarlierSpanChangesOnlyNewGeneration(t *testing.T) {
	const total = 512
	dir := t.TempDir()
	writer, err := store.Open(dir, store.Options{SegmentBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	addHistory(t, writer, 1, total)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	from, until := int64(49000), int64(49700)
	window := Window{From: &from, Until: &until}

	before, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	beforeView, err := New(before).List(ListRequest{Generation: total, Window: window, Limit: 16})
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeView.Items) != 7 {
		t.Fatalf("hits before late span: %d", len(beforeView.Items))
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen writable and land a span on trace 512 (start 51200) whose start
	// (49550) lies inside the window. Its new revision must enter only the new
	// generation's window.
	writer, err = store.Open(dir, store.Options{SegmentBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	late := querySpan(2, "main", 49550, 49575, nil)
	late.Source = "edge"
	late.TraceID = fmt.Sprintf("%032x", total)
	if _, err := writer.Accept(intake.Batch{Source: "edge", Sequence: uint64(total + 1), Spans: []assemble.Span{late}}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen read-only and query both generations separately.
	reader, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	service := New(reader)

	oldGen, err := service.List(ListRequest{Generation: total, Window: window, Limit: 16})
	if err != nil {
		t.Fatal(err)
	}
	if len(oldGen.Items) != 7 {
		t.Fatalf("old generation changed by late span: %d", len(oldGen.Items))
	}
	for _, item := range oldGen.Items {
		if item.ID == fmt.Sprintf("%032x", total) {
			t.Fatal("late trace leaked into the old generation window")
		}
	}

	newGen, err := service.List(ListRequest{Window: window, Limit: 16})
	if err != nil {
		t.Fatal(err)
	}
	if newGen.Generation != total+1 || len(newGen.Items) != 8 ||
		newGen.Items[7].ID != fmt.Sprintf("%032x", total) {
		t.Fatalf("new generation window: %+v", newGen)
	}
	if newGen.Read.Frames > total/8 {
		t.Fatalf("new generation read %d frames", newGen.Read.Frames)
	}
	t.Logf("old generation=%d hits=%d frames=%d bytes=%d", oldGen.Generation, len(oldGen.Items), oldGen.Read.Frames, oldGen.Read.Bytes)
	t.Logf("new generation=%d hits=%d frames=%d bytes=%d", newGen.Generation, len(newGen.Items), newGen.Read.Frames, newGen.Read.Bytes)

	// The newest revision is the late-span view; the older cut still reads
	// the original single-span revision.
	latest, err := service.Trace(TraceRequest{ID: fmt.Sprintf("%032x", total)})
	if err != nil || len(latest.Summary.Services) != 1 || latest.Summary.Count != 2 {
		t.Fatalf("latest trace: %+v %v", latest.Summary, err)
	}
	historical, err := service.Trace(TraceRequest{ID: fmt.Sprintf("%032x", total), Generation: total})
	if err != nil || historical.Summary.Count != 1 {
		t.Fatalf("historical trace: %+v %v", historical.Summary, err)
	}
}
