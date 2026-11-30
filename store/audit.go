package store

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"spanfoundry/intake"
)

type SegmentAudit struct {
	Name       string `json:"name"`
	First      uint64 `json:"firstGeneration"`
	Last       uint64 `json:"lastGeneration"`
	Frames     int    `json:"frames"`
	FrameBytes int64  `json:"frameBytes"`
}

type Audit struct {
	Format            int                     `json:"format"`
	Generation        uint64                  `json:"viewGeneration"`
	Records           map[Kind]uint64         `json:"records"`
	Frames            int                     `json:"frames"`
	FrameBytes        int64                   `json:"frameBytes"`
	Segments          []SegmentAudit          `json:"segments"`
	Retained          int                     `json:"retained"`
	Dropped           int                     `json:"dropped"`
	Sources           []intake.SourceProgress `json:"sources"`
	CheckpointTargets []string                `json:"checkpointTargets"`
}

type auditState struct {
	sources   map[string]intake.SourceProgress
	decisions map[string]bool
	seals     map[string]SealStamp
	ledger    deliveryAudit
}

func (a *Archive) Verify(through uint64) (Audit, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Audit{}, ErrClosed
	}
	if through > a.index.generation {
		return Audit{}, ErrNotFound
	}
	if through == 0 {
		through = a.index.generation
	}
	report := Audit{
		Format: FormatVersion, Generation: through, Records: make(map[Kind]uint64),
		Segments: make([]SegmentAudit, 0), Sources: make([]intake.SourceProgress, 0),
		CheckpointTargets: make([]string, 0),
	}
	verify := auditState{
		sources:   make(map[string]intake.SourceProgress),
		decisions: make(map[string]bool),
		seals:     make(map[string]SealStamp),
		ledger:    newDeliveryAudit(),
	}
	for generation := uint64(1); generation <= through; generation++ {
		pos := a.index.records[generation-1]
		r, err := a.readRecord(pos)
		if err == nil {
			err = r.validate(generation - 1)
		}
		if err != nil {
			return Audit{}, fmt.Errorf("audit %s:%d: %w", segmentName(pos.Segment+1), pos.Offset, err)
		}
		if err := a.checkRevisionIndex(r, pos); err != nil {
			return Audit{}, err
		}
		if err := verify.observe(r); err != nil {
			return Audit{}, err
		}
		report.add(r, pos)
		if generation == math.MaxUint64 {
			break
		}
	}
	for id, observed := range verify.decisions {
		ref, ok := at(a.index.traces[id], through)
		if !ok || ref.decision.Keep != observed {
			return Audit{}, errors.New("read visibility differs from archived decision")
		}
		if observed {
			report.Retained++
		} else {
			report.Dropped++
		}
	}
	for source, progress := range verify.sources {
		if through == a.index.generation && a.index.sources[source] != progress {
			return Audit{}, fmt.Errorf("source %s progress differs from archive", source)
		}
		report.Sources = append(report.Sources, progress)
	}
	if err := verify.ledger.check(a.index, through == a.index.generation); err != nil {
		return Audit{}, err
	}
	if err := verify.sealsMatch(a.index, through == a.index.generation); err != nil {
		return Audit{}, err
	}
	for target := range verify.ledger.watermarks {
		report.CheckpointTargets = append(report.CheckpointTargets, target)
	}
	slices.SortFunc(report.Sources, func(a, b intake.SourceProgress) int {
		return cmp.Compare(a.Source, b.Source)
	})
	slices.Sort(report.CheckpointTargets)
	return report, nil
}

func (a *Archive) checkRevisionIndex(r Record, pos position) error {
	for ordinal, trace := range r.Traces {
		ref, ok := at(a.index.traces[trace.Revision.TraceID], r.Generation)
		if !ok || ref.ordinal != ordinal || ref.pos != pos || ref.generation != r.Generation {
			return fmt.Errorf("trace %s revision index differs at generation %d", trace.Revision.TraceID, r.Generation)
		}
	}
	return nil
}

func (a *auditState) observe(r Record) error {
	if r.Batch != nil {
		progress := a.sources[r.Batch.Source]
		progress.Source = r.Batch.Source
		progress.Highest = max(progress.Highest, r.Batch.Sequence)
		progress.Batches++
		a.sources[r.Batch.Source] = progress
	}
	if r.Delivery != nil {
		if err := a.ledger.observe(*r.Delivery); err != nil {
			return err
		}
	}
	if r.Kind == SealRecord {
		// The stamped watermarks must equal the confirmed progress at the
		// moment of the seal, and no earlier seal may have committed.
		id := r.Traces[0].Revision.TraceID
		if _, exists := a.seals[id]; exists {
			return errors.New("duplicate seal in audit")
		}
		for _, watermark := range r.Seal.Sources {
			if a.sources[watermark.Source].Highest != watermark.Sequence {
				return fmt.Errorf("seal watermark for %s differs from confirmed progress", watermark.Source)
			}
		}
		a.seals[id] = r.Seal.Clone()
	}
	for _, trace := range r.Traces {
		a.decisions[trace.Revision.TraceID] = trace.Keep
	}
	return nil
}

func (a *auditState) sealsMatch(archive state, latest bool) error {
	if !latest {
		return nil
	}
	if len(a.seals) != len(archive.seals) {
		return errors.New("seal index counts differ from archive")
	}
	for id, stamp := range a.seals {
		stored, ok := archive.seals[id]
		if !ok || !slices.Equal(stored.Sources, stamp.Sources) {
			return fmt.Errorf("seal index differs for trace %s", id)
		}
	}
	return nil
}

func (a *Audit) add(r Record, pos position) {
	a.Records[r.Kind]++
	a.Frames++
	a.FrameBytes += pos.Size
	name := segmentName(pos.Segment + 1)
	if len(a.Segments) == 0 || a.Segments[len(a.Segments)-1].Name != name {
		a.Segments = append(a.Segments, SegmentAudit{Name: name, First: r.Generation})
	}
	segment := &a.Segments[len(a.Segments)-1]
	segment.Last = r.Generation
	segment.Frames++
	segment.FrameBytes += pos.Size
}
