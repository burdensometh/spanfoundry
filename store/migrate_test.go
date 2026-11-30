package store_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/query"
	"spanfoundry/store"
)

const (
	traceA = "0000000000000000000000000000000a"
	traceB = "0000000000000000000000000000000b"
	traceC = "0000000000000000000000000000000c"
	traceD = "0000000000000000000000000000000d"
	rootA  = "00000000000000a1"
	childA = "00000000000000a2"
	onlyB  = "00000000000000b1"
	rootC  = "00000000000000c1"
	childC = "00000000000000c2"
	oneD   = "00000000000000d1"
	twoD   = "00000000000000d2"
)

// The v1 fixtures are written as literal frame JSON so the migration is
// tested against the real on-disk representations: an explicit empty parent
// ("parentSpanId":""), an absent parent field, and a declared parent.
var v1Spans = map[string]string{
	rootA:  `{"traceId":"` + traceA + `","spanId":"` + rootA + `","parentSpanId":"","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":10,"endUnixNano":30,"status":"ok"}`,
	childA: `{"traceId":"` + traceA + `","spanId":"` + childA + `","parentSpanId":"` + rootA + `","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":20,"endUnixNano":25,"status":"ok"}`,
	onlyB:  `{"traceId":"` + traceB + `","spanId":"` + onlyB + `","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":30,"endUnixNano":35,"status":"ok"}`,
	childC: `{"traceId":"` + traceC + `","spanId":"` + childC + `","parentSpanId":"` + rootC + `","service":"worker","name":"request","clock":"worker","source":"worker","startUnixNano":40,"endUnixNano":45,"status":"ok"}`,
	rootC:  `{"traceId":"` + traceC + `","spanId":"` + rootC + `","parentSpanId":"","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":5,"endUnixNano":15,"status":"ok"}`,
	oneD:   `{"traceId":"` + traceD + `","spanId":"` + oneD + `","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":50,"endUnixNano":55,"status":"ok"}`,
	twoD:   `{"traceId":"` + traceD + `","spanId":"` + twoD + `","parentSpanId":"` + oneD + `","service":"edge","name":"request","clock":"edge","source":"edge","startUnixNano":60,"endUnixNano":65,"status":"ok"}`,
}

func v1Records() []string {
	spans := v1Spans
	return []string{
		`{"kind":"policy","generation":1,"committedUnixNano":10,"policy":{"version":1,"effectiveUnixNano":0,"defaultKeepBasisPoints":10000}}`,
		`{"kind":"batch","generation":2,"committedUnixNano":20,"batch":{"source":"edge","sequence":1,"spans":[` + spans[rootA] + `,` + spans[childA] + `,` + spans[onlyB] + `]},"traces":[` +
			`{"revision":{"traceId":"` + traceA + `","generation":2,"state":"complete","members":[` + spans[rootA] + `,` + spans[childA] + `]},"keep":true},` +
			`{"revision":{"traceId":"` + traceB + `","generation":2,"state":"complete","members":[` + spans[onlyB] + `]},"keep":true}]}`,
		`{"kind":"batch","generation":3,"committedUnixNano":30,"batch":{"source":"worker","sequence":1,"spans":[` + spans[childC] + `]},"traces":[` +
			`{"revision":{"traceId":"` + traceC + `","generation":3,"state":"incomplete","members":[` + spans[childC] + `]},"keep":true}]}`,
		`{"kind":"batch","generation":4,"committedUnixNano":40,"batch":{"source":"edge","sequence":2,"spans":[` + spans[rootC] + `,` + spans[oneD] + `,` + spans[twoD] + `]},"traces":[` +
			`{"revision":{"traceId":"` + traceC + `","generation":4,"state":"complete","members":[` + spans[rootC] + `,` + spans[childC] + `]},"keep":true},` +
			`{"revision":{"traceId":"` + traceD + `","generation":4,"state":"complete","members":[` + spans[oneD] + `,` + spans[twoD] + `]},"keep":true}]}`,
		`{"kind":"seal","generation":5,"committedUnixNano":50,"traces":[` +
			`{"revision":{"traceId":"` + traceA + `","generation":5,"state":"sealed","members":[` + spans[rootA] + `,` + spans[childA] + `]},"keep":true}]}`,
		// A batch of already-known spans publishes no revisions, so the v1
		// frame carries no traces key at all.
		`{"kind":"batch","generation":6,"committedUnixNano":60,"batch":{"source":"edge","sequence":3,"spans":[` + spans[rootA] + `]}}`,
		`{"kind":"delivery","generation":7,"committedUnixNano":70,"delivery":{"target":"local","pageId":"page-1","receipt":"receipt-1","viewGeneration":4,"traceIds":["` + traceA + `","` + traceC + `"],"next":"` + traceC + `"}}`,
	}
}

// writeV1Archive lays down a real v1 segment, frame by frame, the way the v1
// writer did: magic, then big-endian length, CRC32C and the JSON transaction.
func writeV1Archive(t *testing.T, dir string, records []string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.WriteString("SPNFV1\r\n")
	for _, record := range records {
		var header [8]byte
		binary.BigEndian.PutUint32(header[:4], uint32(len(record)))
		binary.BigEndian.PutUint32(header[4:], crc32.Checksum([]byte(record), crc32.MakeTable(crc32.Castagnoli)))
		buf.Write(header[:])
		buf.WriteString(record)
	}
	if err := os.WriteFile(filepath.Join(dir, "segment-00000001.v1"), buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	// A real v1 directory also carries the lock file from its writable open.
	if err := os.WriteFile(filepath.Join(dir, ".lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func segmentBytes(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][]byte)
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "segment-") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		result[entry.Name()] = data
	}
	return result
}

func TestMigrateV1ArchiveToV2(t *testing.T) {
	source := filepath.Join(t.TempDir(), "v1")
	writeV1Archive(t, source, v1Records())
	before := segmentBytes(t, source)
	target := filepath.Join(t.TempDir(), "v2")

	report, err := store.Migrate(source, target, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if report.SourceFormat != 1 || report.Source != 7 || report.Appended != 7 || report.Generation != 7 {
		t.Fatalf("report: %+v", report)
	}

	migrated, err := store.Open(target, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer migrated.Close()
	status, err := migrated.Status()
	if err != nil || status.Format != 2 || status.Generation != 7 || status.Traces != 4 ||
		status.Policies != 1 || status.Deliveries != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}

	// Every generation keeps its record, and revisions now carry explicit
	// root evidence. States are re-derived: a graph whose only root candidate
	// omitted the parent field is no longer confirmed complete.
	second, _, err := migrated.Record(2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Traces) != 2 {
		t.Fatalf("generation 2 traces: %+v", second.Traces)
	}
	revA, revB := second.Traces[0].Revision, second.Traces[1].Revision
	if revA.State != assemble.Complete ||
		revA.Evidence[rootA] != assemble.ExplicitRoot || revA.Evidence[childA] != assemble.DeclaredParent {
		t.Fatalf("trace A revision: %+v", revA)
	}
	if revB.State != assemble.Incomplete || revB.Evidence[onlyB] != assemble.UnknownRoot {
		t.Fatalf("trace B revision: %+v", revB)
	}
	// The original spans and their arrival order are preserved exactly.
	if len(second.Batch.Spans) != 3 ||
		second.Batch.Spans[0].ID != rootA || second.Batch.Spans[1].ID != childA || second.Batch.Spans[2].ID != onlyB {
		t.Fatalf("batch spans: %+v", second.Batch.Spans)
	}
	if second.Batch.Spans[0].ParentID == nil || *second.Batch.Spans[0].ParentID != "" {
		t.Fatalf("explicit empty parent not preserved: %+v", second.Batch.Spans[0])
	}
	if second.Batch.Spans[2].ParentID != nil {
		t.Fatalf("absent parent field not preserved: %+v", second.Batch.Spans[2])
	}

	fourth, _, err := migrated.Record(4)
	if err != nil {
		t.Fatal(err)
	}
	revC, revD := fourth.Traces[0].Revision, fourth.Traces[1].Revision
	if revC.State != assemble.Complete ||
		revC.Evidence[rootC] != assemble.ExplicitRoot || revC.Evidence[childC] != assemble.DeclaredParent {
		t.Fatalf("trace C revision: %+v", revC)
	}
	if revD.State != assemble.Incomplete ||
		revD.Evidence[oneD] != assemble.UnknownRoot || revD.Evidence[twoD] != assemble.DeclaredParent {
		t.Fatalf("trace D revision: %+v", revD)
	}

	fifth, _, err := migrated.Record(5)
	if err != nil {
		t.Fatal(err)
	}
	if fifth.Traces[0].Revision.State != assemble.Sealed || len(fifth.Traces[0].Revision.Evidence) != 2 {
		t.Fatalf("seal revision: %+v", fifth.Traces[0].Revision)
	}
	sixth, _, err := migrated.Record(6)
	if err != nil || len(sixth.Traces) != 0 || len(sixth.Batch.Spans) != 1 {
		t.Fatalf("repeat batch: %+v %v", sixth, err)
	}
	seventh, _, err := migrated.Record(7)
	if err != nil || seventh.Delivery == nil || seventh.Delivery.PageID != "page-1" {
		t.Fatalf("delivery: %+v %v", seventh, err)
	}

	// Any old generation remains reviewable in the migrated archive.
	for _, through := range []uint64{0, 2, 3, 5} {
		if _, err := migrated.Verify(through); err != nil {
			t.Fatalf("verify through %d: %v", through, err)
		}
	}
	reader := query.New(migrated)
	viewB, err := reader.Trace(query.TraceRequest{ID: traceB})
	if err != nil || viewB.State != assemble.Incomplete ||
		viewB.Summary.UnknownRoots != 1 || len(viewB.Projection.Roots) != 0 ||
		len(viewB.Projection.UnknownRoots) != 1 || viewB.Projection.UnknownRoots[0] != onlyB {
		t.Fatalf("trace B view: %+v %v", viewB, err)
	}
	viewD, err := reader.Trace(query.TraceRequest{ID: traceD})
	if err != nil || len(viewD.Projection.UnknownRoots) != 1 || viewD.Projection.UnknownRoots[0] != oneD {
		t.Fatalf("trace D view: %+v %v", viewD, err)
	}
	viewC, err := reader.Trace(query.TraceRequest{ID: traceC})
	if err != nil || viewC.State != assemble.Complete ||
		len(viewC.Projection.Roots) != 1 || viewC.Projection.Roots[0] != rootC {
		t.Fatalf("trace C view: %+v %v", viewC, err)
	}
	// A declared parent that had not arrived keeps its concrete identifier.
	early, err := migrated.Snapshot(3)
	if err != nil {
		t.Fatal(err)
	}
	earlyC, err := early.Read(traceC)
	if err != nil {
		t.Fatal(err)
	}
	graph, err := assemble.Build(earlyC.Revision)
	if err != nil {
		t.Fatal(err)
	}
	projection := query.Project(earlyC.Revision, graph, "")
	if len(projection.References) != 1 || projection.References[0].Parent != rootC ||
		projection.References[0].Boundary != query.MissingParent {
		t.Fatalf("early references: %+v", projection.References)
	}
	history, err := early.History(traceC)
	if err != nil || !slices.Equal(history, []uint64{3}) {
		t.Fatalf("history at 3: %v %v", history, err)
	}

	// The source archive is untouched, still opens read-only across versions,
	// and reveals that its "complete" graphs rest on unknown root evidence.
	if after := segmentBytes(t, source); !equalSegments(before, after) {
		t.Fatal("migration modified the source archive")
	}
	legacy, err := store.Open(source, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	legacyStatus, err := legacy.Status()
	if err != nil || legacyStatus.Format != 1 || legacyStatus.Generation != 7 {
		t.Fatalf("legacy status: %+v %v", legacyStatus, err)
	}
	legacyB, err := query.New(legacy).Trace(query.TraceRequest{ID: traceB})
	if err != nil || legacyB.State != assemble.Complete || legacyB.Summary.UnknownRoots != 1 {
		t.Fatalf("legacy trace B: %+v %v", legacyB, err)
	}
	if _, err := store.Open(source, store.Options{}); !errors.Is(err, store.ErrMigrationRequired) {
		t.Fatalf("writable v1 open: %v", err)
	}
}

func equalSegments(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for name, data := range a {
		other, ok := b[name]
		if !ok || !bytes.Equal(data, other) {
			return false
		}
	}
	return true
}

func TestMigrateResumesAfterInterruption(t *testing.T) {
	source := filepath.Join(t.TempDir(), "v1")
	writeV1Archive(t, source, v1Records())
	base := t.TempDir()

	// The reference result: one uninterrupted migration.
	oneShot := filepath.Join(base, "oneshot")
	if _, err := store.Migrate(source, oneShot, store.Options{SegmentBytes: 512}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		stage     store.Stage
		committed uint64
	}{
		// Committed before the interruption: generation 4 is durable, the
		// restart continues at 5.
		{name: "after-sync", stage: store.AfterSync, committed: 4},
		// Rolled back before the interruption: generation 4 never landed, the
		// restart rewrites it identically.
		{name: "before-sync", stage: store.BeforeSync, committed: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := filepath.Join(base, tc.name)
			injected := errors.New("controlled migration stop")
			fired := false
			fault := func(event store.Event) error {
				if !fired && event.Stage == tc.stage && event.Generation == 4 {
					fired = true
					return injected
				}
				return nil
			}
			if _, err := store.Migrate(source, target, store.Options{SegmentBytes: 512, Fault: fault}); err == nil {
				t.Fatal("interrupted migration reported success")
			}
			partial, err := store.Open(target, store.Options{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			status, _ := partial.Status()
			if status.Generation != tc.committed {
				t.Fatalf("partial generation: %d, want %d", status.Generation, tc.committed)
			}
			_ = partial.Close()

			report, err := store.Migrate(source, target, store.Options{SegmentBytes: 512})
			if err != nil {
				t.Fatal(err)
			}
			if want := 7 - tc.committed; report.Appended != want || report.Generation != 7 {
				t.Fatalf("resumed report: %+v, want %d appended", report, want)
			}
			// A further run is a no-op.
			again, err := store.Migrate(source, target, store.Options{SegmentBytes: 512})
			if err != nil || again.Appended != 0 || again.Generation != 7 {
				t.Fatalf("repeated run: %+v %v", again, err)
			}
			// Stopping and restarting reaches the one-shot result, byte for byte.
			if got, want := segmentBytes(t, target), segmentBytes(t, oneShot); !equalSegments(got, want) {
				t.Fatal("resumed migration differs from the one-shot result")
			}
		})
	}
}

func TestMigrateRejectsMismatchedTarget(t *testing.T) {
	source := filepath.Join(t.TempDir(), "v1")
	writeV1Archive(t, source, v1Records())
	target := filepath.Join(t.TempDir(), "v2")
	if _, err := store.Migrate(source, target, store.Options{}); err != nil {
		t.Fatal(err)
	}

	// A source whose records diverge from the ones already migrated.
	altered := v1Records()
	altered[6] = strings.Replace(altered[6], "receipt-1", "receipt-2", 1)
	other := filepath.Join(t.TempDir(), "other-v1")
	writeV1Archive(t, other, altered)
	if _, err := store.Migrate(other, target, store.Options{}); err == nil {
		t.Fatal("migration continued behind foreign records")
	}

	// The completed target is not a v1 source.
	if _, err := store.Migrate(target, filepath.Join(t.TempDir(), "copy"), store.Options{}); err == nil {
		t.Fatal("accepted a v2 archive as migration source")
	}
	// Source and target must differ.
	if _, err := store.Migrate(source, source, store.Options{}); err == nil {
		t.Fatal("accepted identical source and target")
	}
}

func TestMigrateToleratesTornSourceTail(t *testing.T) {
	source := filepath.Join(t.TempDir(), "v1")
	writeV1Archive(t, source, v1Records())
	// A crashed v1 writer leaves an incomplete frame behind the committed
	// records. Read-only inspection reports it; migration ignores it.
	segment := filepath.Join(source, "segment-00000001.v1")
	file, err := os.OpenFile(segment, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0, 0, 0, 100, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if archive, err := store.Open(source, store.Options{ReadOnly: true}); err == nil {
		_ = archive.Close()
		t.Fatal("strict read-only open ignored the torn tail")
	}
	target := filepath.Join(t.TempDir(), "v2")
	report, err := store.Migrate(source, target, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Generation != 7 || report.Appended != 7 {
		t.Fatalf("report: %+v", report)
	}
	migrated, err := store.Open(target, store.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer migrated.Close()
	if _, err := migrated.Verify(0); err != nil {
		t.Fatal(err)
	}
}
