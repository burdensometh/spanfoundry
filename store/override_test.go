package store_test

import (
	"errors"
	"testing"
	"time"

	"spanfoundry/sample"
	"spanfoundry/store"
)

// clockedArchive opens an archive whose commit time is driven by a shared
// variable so a test can cross an override boundary deterministically.
func clockedArchive(t *testing.T, dir string, now *int64) *store.Archive {
	t.Helper()
	a, err := store.Open(dir, store.Options{Now: func() time.Time { return time.Unix(0, *now) }})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestOverrideHoldsNewRevisionsInsideWindowOnly(t *testing.T) {
	dir := t.TempDir()
	now := int64(1000)
	a := clockedArchive(t, dir, &now)
	defer func() { _ = a.Close() }()

	// Default policy drops everything so any kept revision must come from the
	// override.
	if _, err := a.Activate(sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	root := span("edge", 7, 1, nil)
	child := span("worker", 7, 2, &root.ID)
	traceID := root.TraceID

	// Before the window: the first revision is governed by policy alone.
	if _, err := a.Accept(incoming(1, root)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ActivateOverride(sample.Override{
		Version: 1, TraceID: traceID, From: 1500, Until: 2000, Reason: "incident-42",
	}); err != nil {
		t.Fatal(err)
	}
	// Activation record alone does not rewrite the earlier decision.
	view, _ := a.Snapshot(0)
	before, err := view.Read(traceID)
	if err != nil || before.Keep || before.Decision.OverrideVersion != 0 {
		t.Fatalf("pre-window revision: %+v %v", before, err)
	}

	// Inside the half-open window new revisions keep, even under a drop policy.
	now = 1500 // inclusive edge
	if _, err := a.Accept(incoming(2, child)); err != nil {
		t.Fatal(err)
	}
	view, _ = a.Snapshot(0)
	held, err := view.Read(traceID)
	if err != nil || !held.Keep || held.Decision.OverrideVersion != 1 ||
		held.Decision.Rationale != sample.OverrideRationale {
		t.Fatalf("held revision: %+v %v", held, err)
	}
	heldGen := held.Revision.Generation

	// At the exclusive edge the override no longer applies.
	last := span("edge", 7, 3, &root.ID)
	now = 2000
	if _, err := a.Accept(incoming(3, last)); err != nil {
		t.Fatal(err)
	}
	view, _ = a.Snapshot(0)
	after, err := view.Read(traceID)
	if err != nil || after.Keep || after.Decision.OverrideVersion != 0 {
		t.Fatalf("post-window revision: %+v %v", after, err)
	}

	// The earlier held revision keeps its original identity at its own cut.
	historical, _ := a.Snapshot(heldGen)
	check, err := historical.Read(traceID)
	if err != nil || !check.Keep || check.Decision.OverrideVersion != 1 {
		t.Fatalf("historical decision: %+v %v", check, err)
	}

	// Override configuration and published decisions are both auditable.
	overrideList, err := view.Overrides()
	if err != nil || len(overrideList) != 1 || overrideList[0].Version != 1 ||
		overrideList[0].Reason != "incident-42" {
		t.Fatalf("overrides: %+v %v", overrideList, err)
	}
	report, err := a.Verify(0)
	if err != nil || report.Overrides != 1 || report.Overridden != 1 {
		t.Fatalf("audit: %+v %v", report, err)
	}
}

func TestOverrideSurvivesReopenWithHistoricalIdentity(t *testing.T) {
	dir := t.TempDir()
	now := int64(500)
	a := clockedArchive(t, dir, &now)
	root := span("edge", 9, 1, nil)
	traceID := root.TraceID
	if _, err := a.Activate(sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ActivateOverride(sample.Override{
		Version: 3, TraceID: traceID, From: 0, Until: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Accept(incoming(1, root)); err != nil {
		t.Fatal(err)
	}
	view, _ := a.Snapshot(0)
	heldGen := snapshotGeneration(t, a)
	before, err := view.Read(traceID)
	if err != nil || !before.Keep || before.Decision.OverrideVersion != 3 {
		t.Fatalf("held: %+v %v", before, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen writable; a commit that crosses the expiry boundary uses the
	// ordinary policy again.
	now = 1500
	a = clockedArchive(t, dir, &now)
	defer func() { _ = a.Close() }()
	overrideList, err := a.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	overrides, err := overrideList.Overrides()
	if err != nil || len(overrides) != 1 || overrides[0].Version != 3 {
		t.Fatalf("overrides after reopen: %+v %v", overrides, err)
	}
	// The already-published decision keeps its override identity.
	reopened, _ := a.Snapshot(heldGen)
	kept, err := reopened.Read(traceID)
	if err != nil || !kept.Keep || kept.Decision.OverrideVersion != 3 ||
		kept.Decision.Rationale != sample.OverrideRationale {
		t.Fatalf("historical after reopen: %+v %v", kept, err)
	}
	child := span("worker", 9, 2, &root.ID)
	if _, err := a.Accept(incoming(2, child)); err != nil {
		t.Fatal(err)
	}
	view, _ = a.Snapshot(0)
	next, err := view.Read(traceID)
	if err != nil || next.Keep || next.Decision.OverrideVersion != 0 {
		t.Fatalf("post-expiry revision after reopen: %+v %v", next, err)
	}
}

func TestOverrideVersionConflict(t *testing.T) {
	a, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	override := sample.Override{Version: 1, TraceID: "00000000000000000000000000000001", From: 0}
	if _, err := a.ActivateOverride(override); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ActivateOverride(override); !errors.Is(err, sample.ErrOverrideVersion) {
		t.Fatalf("expected version conflict, got %v", err)
	}
}

func TestOverrideDoesNotLeakToOtherTraces(t *testing.T) {
	dir := t.TempDir()
	now := int64(10)
	a := clockedArchive(t, dir, &now)
	defer func() { _ = a.Close() }()
	if _, err := a.Activate(sample.Policy{Version: 1, EffectiveAt: 0, DefaultRate: 0}); err != nil {
		t.Fatal(err)
	}
	held := span("edge", 1, 1, nil)
	other := span("edge", 2, 1, nil)
	if _, err := a.ActivateOverride(sample.Override{
		Version: 1, TraceID: held.TraceID, From: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Accept(incoming(1, held, other)); err != nil {
		t.Fatal(err)
	}
	view, _ := a.Snapshot(0)
	aTrace, err := view.Read(held.TraceID)
	if err != nil || !aTrace.Keep || aTrace.Decision.OverrideVersion != 1 {
		t.Fatalf("held: %+v %v", aTrace, err)
	}
	bTrace, err := view.Read(other.TraceID)
	if err != nil || bTrace.Keep || bTrace.Decision.OverrideVersion != 0 {
		t.Fatalf("other: %+v %v", bTrace, err)
	}
}

func snapshotGeneration(t *testing.T, a *store.Archive) uint64 {
	t.Helper()
	status, err := a.Status()
	if err != nil {
		t.Fatal(err)
	}
	return status.Generation
}
