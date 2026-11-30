package query

import (
	"fmt"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

func BenchmarkHighFanoutPath(b *testing.B) {
	root := querySpan(1, "main", 0, 200000, nil)
	spans := []assemble.Span{root}
	for i := 2; i <= 4096; i++ {
		start := int64(i) * 20
		spans = append(spans, querySpan(i, "main", start, start+40, &root.ID))
	}
	graph, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: spans})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got := Critical(graph)
		if got.Visited != len(spans) || len(got.Steps) != 2 {
			b.Fatal(got)
		}
	}
	b.ReportMetric(float64(len(spans)), "spans/op")
}

func BenchmarkLateParentMerge(b *testing.B) {
	root := querySpan(1, "main", 0, 200000, nil)
	spans := make([]assemble.Span, 0, 2048)
	for i := 2; i <= 2049; i++ {
		start := int64(i) * 20
		spans = append(spans, querySpan(i, "remote", start, start+25, &root.ID))
	}
	first, err := assemble.Merge(assemble.Revision{}, root.TraceID, spans, 1)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := assemble.Merge(first.Revision, root.TraceID, []assemble.Span{root}, 2)
		if err != nil || got.Graph.State() != assemble.Complete {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(spans)+1), "spans/op")
}

func BenchmarkLongHistoryWindow(b *testing.B) {
	dir := b.TempDir()
	writer, err := store.Open(dir, store.Options{SegmentBytes: 16 << 10})
	if err != nil {
		b.Fatal(err)
	}
	for i := int64(1); i <= 512; i++ {
		span := querySpan(1, "main", i*100, i*100+25, nil)
		span.TraceID = fmt.Sprintf("%032x", i)
		_, err := writer.Accept(intake.Batch{Source: span.Source, Sequence: uint64(i), Spans: []assemble.Span{span}})
		if err != nil {
			b.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		b.Fatal(err)
	}
	reader, err := store.Open(dir, store.Options{ReadOnly: true})
	if err != nil {
		b.Fatal(err)
	}
	defer reader.Close()
	service := New(reader)
	from, until := int64(49000), int64(49700)
	request := ListRequest{Window: Window{From: &from, Until: &until}, Limit: 16}
	b.ReportAllocs()
	b.ResetTimer()
	read := 0
	for i := 0; i < b.N; i++ {
		got, err := service.List(request)
		if err != nil || len(got.Items) != 7 {
			b.Fatalf("items: %d, err: %v", len(got.Items), err)
		}
		read += got.Read.Frames
	}
	b.ReportMetric(float64(read)/float64(b.N), "frames/op")
}

// BenchmarkIncrementalLateLeaf measures the warm path after a single leaf
// arrival on an already-queried 4096-span high-fan-out trace. It reports the
// recomputed node count so the reviewable processing budget is visible
// alongside the latency.
func BenchmarkIncrementalLateLeaf(b *testing.B) {
	root := querySpan(1, "main", 0, 200000, nil)
	spans := []assemble.Span{root}
	for i := 2; i <= 4096; i++ {
		start := int64(i) * 20
		spans = append(spans, querySpan(i, "main", start, start+40, &root.ID))
	}
	base, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: spans})
	if err != nil {
		b.Fatal(err)
	}
	_, seed := CriticalPathWith(base, nil)

	leaf := querySpan(9999, "main", 0, 200000, &root.ID)
	grown := append(append([]assemble.Span{}, spans...), leaf)
	next, err := assemble.Build(assemble.Revision{TraceID: root.TraceID, Members: grown})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	recomputed := 0
	for i := 0; i < b.N; i++ {
		got, _ := CriticalPathWith(next, seed)
		recomputed += got.Visited
	}
	b.ReportMetric(float64(recomputed)/float64(b.N), "recomputed/op")
	b.ReportMetric(float64(len(grown)), "spans/op")
}
