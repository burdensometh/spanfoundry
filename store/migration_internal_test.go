package store

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

func legacySpan(source string, trace, id uint64) assemble.Span {
	return assemble.Span{
		TraceID: fmt.Sprintf("%032x", trace), ID: fmt.Sprintf("%016x", id),
		Name: "request", Source: source, Clock: source, Service: source,
		Start: 10, End: 20, Status: assemble.OK,
	}
}

// writeLegacyArchive lays down a pre-migration archive frame by frame, without
// opening it, so no writable open can migrate it first. Generations: a policy
// that keeps, a kept trace, a seal of that trace, a policy that drops, and a
// dropped trace. Every trace frame uses the original keep-only shape, so the
// seal republishes the kept bit without any explanation.
func writeLegacyArchive(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	kept := legacySpan("edge", 1, 1)
	sealed, err := assemble.Seal(completeRevision(t, kept, 2), 3)
	if err != nil {
		t.Fatal(err)
	}
	records := []Record{
		{Kind: PolicyRecord, Generation: 1, CommittedAt: 0,
			Policy: &sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: sample.BasisPoints}},
		{Kind: BatchRecord, Generation: 2, CommittedAt: 0,
			Batch:  &intake.Batch{Source: "edge", Sequence: 1, Spans: []assemble.Span{kept}},
			Traces: []StoredTrace{{Revision: completeRevision(t, kept, 2), Keep: true}}},
		{Kind: SealRecord, Generation: 3, CommittedAt: 0,
			Traces: []StoredTrace{{Revision: sealed, Keep: true}}},
		{Kind: PolicyRecord, Generation: 4, CommittedAt: 0,
			Policy: &sample.Policy{Version: 2, EffectiveAt: 0, DefaultRate: 0}},
		{Kind: BatchRecord, Generation: 5, CommittedAt: 0,
			Batch:  &intake.Batch{Source: "edge", Sequence: 2, Spans: []assemble.Span{legacySpan("edge", 2, 1)}},
			Traces: []StoredTrace{{Revision: completeRevision(t, legacySpan("edge", 2, 1), 5), Keep: false}}},
	}
	body := append([]byte(nil), archiveMagic...)
	for _, record := range records {
		if err := record.validate(record.Generation - 1); err != nil {
			t.Fatalf("legacy record %d: %v", record.Generation, err)
		}
		framed, err := frame(record)
		if err != nil {
			t.Fatal(err)
		}
		body = append(body, framed...)
	}
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), body, 0600); err != nil {
		t.Fatal(err)
	}
	// A normal writable open would have created the lock file; read-only open
	// expects it to exist.
	if err := os.WriteFile(filepath.Join(dir, ".lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func completeRevision(t *testing.T, s assemble.Span, generation uint64) assemble.Revision {
	t.Helper()
	graph, err := assemble.Build(assemble.Revision{TraceID: s.TraceID, Members: []assemble.Span{s}})
	if err != nil {
		t.Fatal(err)
	}
	return assemble.Revision{TraceID: s.TraceID, Generation: generation, State: graph.State(), Members: []assemble.Span{s}}
}

// readableCuts renders the decisions and export eligibility visible at a cut.
func readableCuts(t *testing.T, a *Archive, generation uint64) string {
	t.Helper()
	view, err := a.SnapshotAt(generation)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := view.IDs("")
	if err != nil {
		t.Fatal(err)
	}
	out := ""
	for _, id := range ids {
		trace, err := view.Read(id)
		if err != nil {
			t.Fatalf("read %s: %v", id, err)
		}
		out += fmt.Sprintf("%s=%t/%s/%d;", id, trace.Keep, trace.Decision.Rationale, trace.Decision.PolicyVersion)
	}
	return out
}

// allCuts renders every readable generation's decisions and eligibility.
func allCuts(t *testing.T, a *Archive) []string {
	t.Helper()
	cuts := make([]string, 0, a.index.generation+1)
	for generation := uint64(0); generation <= a.index.generation; generation++ {
		cuts = append(cuts, readableCuts(t, a, generation))
	}
	return cuts
}

func TestLegacyArchiveReadsAsUnknownBeforeMigration(t *testing.T) {
	dir := writeLegacyArchive(t)
	ro, err := Open(dir, Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	view, _ := ro.Snapshot(0)
	for _, want := range []struct {
		id   string
		keep bool
	}{{fmt.Sprintf("%032x", 1), true}, {fmt.Sprintf("%032x", 2), false}} {
		trace, err := view.Read(want.id)
		if err != nil || trace.Keep != want.keep || trace.Decision.Keep != want.keep ||
			trace.Decision.Rationale != sample.UnknownRationale || trace.Decision.PolicyVersion != 0 {
			t.Fatalf("legacy read %s: %+v %v", want.id, trace, err)
		}
	}
	// A read-only open must not write a migration frame.
	if ro.index.generation != 5 {
		t.Fatalf("read-only open advanced to %d", ro.index.generation)
	}
}

func TestWritableOpenMigratesLegacyDecisionsOnce(t *testing.T) {
	dir := writeLegacyArchive(t)
	a, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	status, _ := a.Status()
	if status.Generation != 6 {
		t.Fatalf("generation after migration: %d", status.Generation)
	}
	record, _, err := a.Record(6)
	if err != nil || record.Kind != MigrationRecord || record.Migration.Format != DecisionFormat ||
		record.Migration.Through != 5 || len(record.Migration.Decisions) != 3 {
		t.Fatalf("migration frame: %+v %v", record, err)
	}
	// The keep bits survive and the explanation is explicit.
	view, _ := a.Snapshot(0)
	for _, want := range []struct {
		id   string
		keep bool
	}{{fmt.Sprintf("%032x", 1), true}, {fmt.Sprintf("%032x", 2), false}} {
		trace, err := view.Read(want.id)
		if err != nil || trace.Keep != want.keep || trace.Decision.Rationale != sample.UnknownRationale {
			t.Fatalf("migrated read %s: %+v %v", want.id, trace, err)
		}
	}
	report, err := a.Verify(0)
	if err != nil || report.Retained != 1 || report.Dropped != 1 {
		t.Fatalf("verify: %+v %v", report, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening writable finds nothing pending and appends no second frame.
	a, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	status, _ = a.Status()
	if status.Generation != 6 {
		t.Fatalf("reopen appended a second migration: %d", status.Generation)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationCrashEquivalence(t *testing.T) {
	baselineDir := writeLegacyArchive(t)
	baseline, err := Open(baselineDir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	wantCuts := allCuts(t, baseline)
	wantGeneration := baseline.index.generation
	if err := baseline.Close(); err != nil {
		t.Fatal(err)
	}

	for _, stage := range []Stage{BeforeAppend, BeforeSync, AfterSync} {
		t.Run(string(stage), func(t *testing.T) {
			dir := writeLegacyArchive(t)
			injected := errors.New("controlled migration fault")
			fault := func(event Event) error {
				if event.Kind == MigrationRecord && event.Stage == stage {
					return injected
				}
				return nil
			}
			// Interrupt the migrating open. A pre-sync fault fails the open; an
			// after-sync fault is a committed frame, so the open completes with
			// the migration applied.
			interrupted, err := Open(dir, Options{Fault: fault})
			switch stage {
			case AfterSync:
				if err != nil {
					t.Fatalf("after-sync open error = %v, want a completed open", err)
				}
			default:
				if !errors.Is(err, injected) {
					t.Fatalf("interrupted open error = %v", err)
				}
			}
			if interrupted != nil {
				_ = interrupted.Close()
			}

			// Regardless of where it stopped, an unhindered reopen converges on
			// the decisions, eligibility and final generation a clean run left.
			reopened, err := Open(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			gotCuts := allCuts(t, reopened)
			if len(gotCuts) != len(wantCuts) {
				t.Fatalf("%d readable cuts, want %d", len(gotCuts), len(wantCuts))
			}
			for generation := range wantCuts {
				if gotCuts[generation] != wantCuts[generation] {
					t.Fatalf("cut %d differs:\n got %s\nwant %s",
						generation, gotCuts[generation], wantCuts[generation])
				}
			}
			if reopened.index.generation != wantGeneration {
				t.Fatalf("generation %d, want %d", reopened.index.generation, wantGeneration)
			}
			if _, err := reopened.Verify(0); err != nil {
				t.Fatalf("verify after reopen: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestMigrationCrashBeforeSyncReopenIsEquallyReadable covers the deterministic
// process-exit points too: exiting before the migration frame is durable and
// exiting after it is durable must both reopen to the same readable archive.
func TestMigrationCrashBeforeSyncReopenIsEquallyReadable(t *testing.T) {
	for _, stage := range []Stage{BeforeAppend, BeforeSync, AfterSync} {
		t.Run(string(stage), func(t *testing.T) {
			dir := writeLegacyArchive(t)
			exit := errors.New("process exit")
			fault := func(event Event) error {
				if event.Kind == MigrationRecord && event.Stage == stage {
					return exit
				}
				return nil
			}
			if a, _ := Open(dir, Options{Fault: fault}); a != nil {
				a.Close()
			}
			a, err := Open(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			view, _ := a.Snapshot(0)
			for id, keep := range map[string]bool{
				fmt.Sprintf("%032x", 1): true, fmt.Sprintf("%032x", 2): false,
			} {
				trace, err := view.Read(id)
				if err != nil || trace.Keep != keep || trace.Decision.Rationale != sample.UnknownRationale {
					t.Fatalf("%s after %s: %+v %v", id, stage, trace, err)
				}
			}
			if _, err := a.Verify(0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestMigrationProcessExitReopensEquivalently re-executes the test binary so a
// migration can be interrupted by a real os.Exit at each durability stage. The
// parent then reopens the archive and requires the same readable decisions and
// eligibility a completed migration produced.
func TestMigrationProcessExitReopensEquivalently(t *testing.T) {
	if dir := os.Getenv("SPANFOUNDRY_MIGRATE_CHILD"); dir != "" {
		stage := Stage(os.Getenv("SPANFOUNDRY_MIGRATE_STAGE"))
		_, _ = Open(dir, Options{Fault: func(event Event) error {
			if event.Kind == MigrationRecord && event.Stage == stage {
				os.Exit(86)
			}
			return nil
		}})
		os.Exit(0)
	}

	baselineDir := writeLegacyArchive(t)
	baseline, err := Open(baselineDir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	wantCuts := allCuts(t, baseline)
	wantGeneration := baseline.index.generation
	if err := baseline.Close(); err != nil {
		t.Fatal(err)
	}

	for _, stage := range []Stage{BeforeAppend, BeforeSync, AfterSync} {
		t.Run(string(stage), func(t *testing.T) {
			dir := writeLegacyArchive(t)
			command := exec.Command(os.Args[0], "-test.run=TestMigrationProcessExitReopensEquivalently")
			command.Env = append(os.Environ(),
				"SPANFOUNDRY_MIGRATE_CHILD="+dir, "SPANFOUNDRY_MIGRATE_STAGE="+string(stage))
			err := command.Run()
			var exitError *exec.ExitError
			if !errors.As(err, &exitError) || exitError.ExitCode() != 86 {
				t.Fatalf("child exit = %v, want code 86", err)
			}
			reopened, err := Open(dir, Options{})
			if err != nil {
				t.Fatalf("reopen after exit: %v", err)
			}
			defer reopened.Close()
			gotCuts := allCuts(t, reopened)
			if len(gotCuts) != len(wantCuts) {
				t.Fatalf("%d readable cuts, want %d", len(gotCuts), len(wantCuts))
			}
			for generation := range wantCuts {
				if gotCuts[generation] != wantCuts[generation] {
					t.Fatalf("cut %d after %s exit differs:\n got %s\nwant %s",
						generation, stage, gotCuts[generation], wantCuts[generation])
				}
			}
			if reopened.index.generation != wantGeneration {
				t.Fatalf("generation %d, want %d", reopened.index.generation, wantGeneration)
			}
			if _, err := reopened.Verify(0); err != nil {
				t.Fatalf("verify after exit: %v", err)
			}
		})
	}
}
