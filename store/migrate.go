package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"spanfoundry/assemble"
)

// Migration reports the outcome of a v1 to v2 archive migration run.
type Migration struct {
	SourceFormat int    `json:"sourceFormat"`
	Source       uint64 `json:"sourceGenerations"`
	Appended     uint64 `json:"appended"`
	Generation   uint64 `json:"generation"`
}

// AppendRecord commits a fully formed record as-is, preserving its generation
// and timestamp. Only format migration uses it; live traffic goes through
// Accept, Activate, Seal and Confirm.
func (a *Archive) AppendRecord(record Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writable(); err != nil {
		return err
	}
	return a.append(record, nil)
}

// Migrate upgrades the v1 archive in sourceDir into a v2 archive in
// targetDir. Every record keeps its generation, timestamp, original spans and
// arrival order; each revision additionally gains an explicit root evidence
// manifest derived from the original v1 frames, and its state is re-derived
// under the v2 rule that only an explicit empty parent confirms a root.
//
// The migration is deterministic and resumable: a run that stops halfway is
// restarted by calling Migrate again. Completed generations are recognized
// and only the remaining records are appended, so repeated runs converge to
// the same logical result as a single uninterrupted run. An incomplete final
// frame in the source — left by a crashed v1 writer — is ignored the way a
// writable reopen would have truncated it.
func Migrate(sourceDir, targetDir string, opts Options) (Migration, error) {
	if sourceDir == "" || targetDir == "" {
		return Migration{}, errors.New("migration requires source and target directories")
	}
	sourceAbs, err := filepath.Abs(sourceDir)
	if err != nil {
		return Migration{}, err
	}
	targetAbs, err := filepath.Abs(targetDir)
	if err != nil {
		return Migration{}, err
	}
	if sourceAbs == targetAbs {
		return Migration{}, errors.New("migration target must differ from the source")
	}

	source, err := Open(sourceDir, Options{ReadOnly: true, AllowTornTail: true})
	if err != nil {
		return Migration{}, fmt.Errorf("migration source: %w", err)
	}
	defer source.Close()
	if source.format != FormatV1 {
		return Migration{}, fmt.Errorf("migration source is not a v1 archive (format v%d)", source.format)
	}
	opts.ReadOnly = false
	target, err := Open(targetDir, opts)
	if err != nil {
		return Migration{}, fmt.Errorf("migration target: %w", err)
	}
	defer target.Close()

	status, err := source.Status()
	if err != nil {
		return Migration{}, err
	}
	result := Migration{SourceFormat: FormatV1, Source: status.Generation, Generation: target.index.generation}
	if result.Generation > status.Generation {
		return result, errors.New("migration target is ahead of the source archive")
	}
	if result.Generation > 0 {
		// A resumed run must continue the same deterministic migration, not
		// append this source behind unrelated records.
		if err := checkMigrationTip(source, target, result.Generation); err != nil {
			return result, err
		}
	}
	for generation := result.Generation + 1; generation <= status.Generation; generation++ {
		record, _, err := source.Record(generation)
		if err != nil {
			return result, fmt.Errorf("read source generation %d: %w", generation, err)
		}
		migrated, err := migrateRecord(record)
		if err != nil {
			return result, err
		}
		if err := target.AppendRecord(migrated); err != nil {
			return result, fmt.Errorf("append generation %d: %w", generation, err)
		}
		result.Appended++
		result.Generation = generation
	}
	return result, nil
}

// checkMigrationTip verifies that the target's last record is exactly the
// migration of the source record at the same generation.
func checkMigrationTip(source, target *Archive, generation uint64) error {
	record, _, err := source.Record(generation)
	if err != nil {
		return fmt.Errorf("read source generation %d: %w", generation, err)
	}
	want, err := migrateRecord(record)
	if err != nil {
		return err
	}
	got, _, err := target.Record(generation)
	if err != nil {
		return fmt.Errorf("read target generation %d: %w", generation, err)
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		return err
	}
	gotJSON, err := json.Marshal(got)
	if err != nil {
		return err
	}
	if !bytes.Equal(gotJSON, wantJSON) {
		return fmt.Errorf("migration target generation %d does not continue the migrated source", generation)
	}
	return nil
}

// migrateRecord re-expresses a v1 record in the v2 format. The v1 span
// encoding round-trips the exact parent field representation from the
// original frames, so the decoded spans carry the same evidence as the raw
// frame bytes: an explicit empty parent, an absent parent field, or a
// declared parent.
func migrateRecord(record Record) (Record, error) {
	for i := range record.Traces {
		revision := &record.Traces[i].Revision
		graph, err := assemble.Build(*revision)
		if err != nil {
			return Record{}, fmt.Errorf("generation %d trace %s: %w", record.Generation, revision.TraceID, err)
		}
		revision.Evidence = assemble.EvidenceOf(revision.Members)
		if revision.State != assemble.Sealed {
			revision.State = graph.State()
		}
	}
	return record, nil
}
