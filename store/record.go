package store

import (
	"encoding/json"
	"errors"
	"fmt"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

type Kind string

const (
	BatchRecord     Kind = "batch"
	PolicyRecord    Kind = "policy"
	SealRecord      Kind = "seal"
	DeliveryRecord  Kind = "delivery"
	MigrationRecord Kind = "migration"
)

// DecisionFormat is the archive schema that stores a complete sampling
// decision (keep bit, policy version and rationale) with every revision.
// Frames written before this schema carry only a v1 boolean keep; they are
// read through the same shape with an explicitly unknown explanation.
const DecisionFormat = 2

// StoredTrace is a persisted revision with the decision that produced it.
// Keep mirrors Decision.Keep and is retained on the wire so a v1 reader can
// still see the original eligibility bit.
type StoredTrace struct {
	Revision assemble.Revision `json:"revision"`
	Keep     bool              `json:"keep"`
	Decision sample.Decision   `json:"decision"`

	// legacy marks a trace decoded from a keep-only v1 frame. It is never
	// serialized and never set for a freshly evaluated revision.
	legacy bool
}

// Legacy reports whether the decision is still expressed only as a v1 keep
// bit. Both a frame decoded without a decision and a trace assembled with only
// Keep (the original writer path) are legacy.
func (s StoredTrace) Legacy() bool { return s.legacy || s.Decision.Rationale == "" }

// resolvedDecision yields the decision a reader observes. A keep-only v1
// revision keeps its original bit and reports an explicitly unknown cause.
func (s StoredTrace) resolvedDecision() sample.Decision {
	if s.Decision.Rationale == "" {
		return sample.LegacyDecision(s.Keep)
	}
	return s.Decision
}

// MarshalJSON writes the explanatory decision when a full one is recorded
// (including a legacy decision whose cause is explicitly unknown). A trace
// built with only Keep and no decision is written in the original v1 shape.
func (s StoredTrace) MarshalJSON() ([]byte, error) {
	if s.Decision.Rationale == "" {
		return json.Marshal(struct {
			Revision assemble.Revision `json:"revision"`
			Keep     bool              `json:"keep"`
		}{s.Revision, s.Keep})
	}
	return json.Marshal(struct {
		Revision assemble.Revision `json:"revision"`
		Keep     bool              `json:"keep"`
		Decision sample.Decision   `json:"decision"`
	}{s.Revision, s.Decision.Keep, s.Decision})
}

// UnmarshalJSON accepts either the explanatory decision object or the older v1
// boolean keep. A keep-only frame retains its original meaning, gains an
// explicitly unknown explanation, and is flagged as legacy.
func (s *StoredTrace) UnmarshalJSON(data []byte) error {
	var wire struct {
		Revision assemble.Revision `json:"revision"`
		Keep     *bool             `json:"keep"`
		Decision *sample.Decision  `json:"decision"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	s.Revision = wire.Revision
	s.legacy = false
	switch {
	case wire.Decision != nil:
		if wire.Keep != nil && *wire.Keep != wire.Decision.Keep {
			return errors.New("stored trace keep disagrees with its decision")
		}
		s.Decision = *wire.Decision
	case wire.Keep != nil:
		s.Decision = sample.LegacyDecision(*wire.Keep)
		s.legacy = true
	default:
		return errors.New("stored trace lacks a sampling decision")
	}
	s.Keep = s.Decision.Keep
	return nil
}

// MigrationEntry lifts one keep-only v1 decision into the explanatory format.
// Its key is the trace and the generation of the revision the decision covers.
type MigrationEntry struct {
	TraceID    string          `json:"traceId"`
	Generation uint64          `json:"generation"`
	Decision   sample.Decision `json:"decision"`
}

// Migration records that every keep-only decision up to Through has been
// carried into the explanatory format. It occupies its own generation so that
// an interrupted migration is distinguishable from a committed one.
type Migration struct {
	Format    int              `json:"format"`
	Through   uint64           `json:"through"`
	Decisions []MigrationEntry `json:"decisions"`
}

func (m Migration) Validate() error {
	if m.Format != DecisionFormat || len(m.Decisions) == 0 {
		return errors.New("invalid migration header")
	}
	for i, entry := range m.Decisions {
		if !assemble.ValidID(entry.TraceID, 16) || entry.Generation == 0 ||
			entry.Generation > m.Through {
			return errors.New("invalid migration entry")
		}
		if err := entry.Decision.Validate(); err != nil {
			return err
		}
		if i > 0 {
			previous := m.Decisions[i-1]
			if previous.Generation > entry.Generation ||
				(previous.Generation == entry.Generation && previous.TraceID >= entry.TraceID) {
				return errors.New("unsorted or duplicate migration entry")
			}
		}
	}
	return nil
}

// Delivery is written after the destination has confirmed application.
type Delivery struct {
	Target     string   `json:"target"`
	PageID     string   `json:"pageId"`
	Receipt    string   `json:"receipt"`
	After      string   `json:"after,omitempty"`
	Next       string   `json:"next"`
	Generation uint64   `json:"viewGeneration"`
	TraceIDs   []string `json:"traceIds"`
}

func (d Delivery) Validate() error {
	if !assemble.ValidLabel(d.Target) || !assemble.ValidLabel(d.PageID) ||
		!assemble.ValidLabel(d.Receipt) || d.Generation == 0 || len(d.TraceIDs) == 0 ||
		!assemble.ValidID(d.Next, 16) || d.Next != d.TraceIDs[len(d.TraceIDs)-1] {
		return errors.New("invalid delivery receipt")
	}
	if d.After != "" && !assemble.ValidID(d.After, 16) {
		return errors.New("invalid delivery start cursor")
	}
	after := d.After
	for _, traceID := range d.TraceIDs {
		if !assemble.ValidID(traceID, 16) || traceID <= after {
			return errors.New("unordered delivery trace identity")
		}
		after = traceID
	}
	return nil
}

type Record struct {
	Kind        Kind           `json:"kind"`
	Generation  uint64         `json:"generation"`
	CommittedAt int64          `json:"committedUnixNano"`
	Batch       *intake.Batch  `json:"batch,omitempty"`
	Traces      []StoredTrace  `json:"traces,omitempty"`
	Policy      *sample.Policy `json:"policy,omitempty"`
	Delivery    *Delivery      `json:"delivery,omitempty"`
	Migration   *Migration     `json:"migration,omitempty"`
}

func (r Record) validate(previous uint64) error {
	if r.Generation == 0 || r.Generation != previous+1 || r.CommittedAt < 0 {
		return errors.New("invalid v1 operation position or timestamp")
	}
	switch r.Kind {
	case BatchRecord:
		if r.Batch == nil || r.Policy != nil || r.Delivery != nil || r.Migration != nil {
			return errors.New("invalid v1 batch shape")
		}
		// Replay trusts v1's framing plus span invariants. The network
		// boundary additionally checks the transport source of every span.
		if !assemble.ValidLabel(r.Batch.Source) || r.Batch.Sequence == 0 ||
			len(r.Batch.Spans) > intake.MaxBatchSpans {
			return errors.New("invalid stored batch header")
		}
		for _, span := range r.Batch.Spans {
			if err := span.Validate(); err != nil {
				return err
			}
		}
	case PolicyRecord:
		if r.Policy == nil || r.Batch != nil || r.Delivery != nil || r.Migration != nil ||
			len(r.Traces) != 0 {
			return errors.New("invalid v1 policy shape")
		}
		if err := r.Policy.Validate(); err != nil {
			return err
		}
	case SealRecord:
		if len(r.Traces) != 1 || r.Traces[0].Revision.State != assemble.Sealed ||
			r.Batch != nil || r.Policy != nil || r.Delivery != nil || r.Migration != nil {
			return errors.New("invalid v1 seal shape")
		}
	case DeliveryRecord:
		if r.Delivery == nil || r.Batch != nil || r.Policy != nil || r.Migration != nil ||
			len(r.Traces) != 0 || r.Delivery.Generation > previous {
			return errors.New("invalid v1 delivery shape")
		}
		if err := r.Delivery.Validate(); err != nil {
			return err
		}
	case MigrationRecord:
		if r.Migration == nil || r.Batch != nil || r.Policy != nil || r.Delivery != nil ||
			len(r.Traces) != 0 || r.Migration.Through != previous {
			return errors.New("invalid v1 migration shape")
		}
		if err := r.Migration.Validate(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown v1 record kind %q", r.Kind)
	}
	if r.Kind == BatchRecord || r.Kind == SealRecord {
		for i, trace := range r.Traces {
			if i > 0 && r.Traces[i-1].Revision.TraceID >= trace.Revision.TraceID {
				return errors.New("unsorted or duplicate trace in transaction")
			}
			if trace.Revision.Generation != r.Generation {
				return errors.New("revision generation differs from transaction")
			}
			if trace.Keep != trace.resolvedDecision().Keep {
				return errors.New("stored keep differs from its decision")
			}
			if !trace.Legacy() {
				if err := trace.Decision.Validate(); err != nil {
					return fmt.Errorf("trace %s: %w", trace.Revision.TraceID, err)
				}
			}
			if r.Kind == BatchRecord && trace.Revision.State != assemble.Complete &&
				trace.Revision.State != assemble.Incomplete {
				return errors.New("unsuitable state for span transaction")
			}
		}
	}
	return nil
}
