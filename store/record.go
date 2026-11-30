package store

import (
	"errors"
	"fmt"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/sample"
)

type Kind string

const (
	BatchRecord    Kind = "batch"
	PolicyRecord   Kind = "policy"
	SealRecord     Kind = "seal"
	DeliveryRecord Kind = "delivery"
)

type StoredTrace struct {
	Revision assemble.Revision `json:"revision"`
	Keep     bool              `json:"keep"`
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
}

func (r Record) validate(previous uint64) error {
	if r.Generation == 0 || r.Generation != previous+1 || r.CommittedAt < 0 {
		return errors.New("invalid v1 operation position or timestamp")
	}
	switch r.Kind {
	case BatchRecord:
		if r.Batch == nil || r.Policy != nil || r.Delivery != nil {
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
		if r.Policy == nil || r.Batch != nil || r.Delivery != nil || len(r.Traces) != 0 {
			return errors.New("invalid v1 policy shape")
		}
		if err := r.Policy.Validate(); err != nil {
			return err
		}
	case SealRecord:
		if len(r.Traces) != 1 || r.Traces[0].Revision.State != assemble.Sealed ||
			r.Batch != nil || r.Policy != nil || r.Delivery != nil {
			return errors.New("invalid v1 seal shape")
		}
	case DeliveryRecord:
		if r.Delivery == nil || r.Batch != nil || r.Policy != nil || len(r.Traces) != 0 ||
			r.Delivery.Generation > previous {
			return errors.New("invalid v1 delivery shape")
		}
		if err := r.Delivery.Validate(); err != nil {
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
			if err := validateRevisionShape(trace.Revision, r.Kind); err != nil {
				return err
			}
			if r.Kind == BatchRecord && trace.Revision.State != assemble.Complete &&
				trace.Revision.State != assemble.Incomplete {
				return errors.New("unsuitable state for span transaction")
			}
		}
	}
	return nil
}

func validateRevisionShape(rv assemble.Revision, kind Kind) error {
	if rv.IsDelta() {
		if kind == SealRecord {
			return errors.New("seal must be a full snapshot revision")
		}
		if rv.BaseGeneration >= rv.Generation || len(rv.Members) != 0 || len(rv.Added) == 0 {
			return errors.New("invalid v1 delta revision shape")
		}
		for _, span := range rv.Added {
			if err := span.Validate(); err != nil {
				return err
			}
			if span.TraceID != rv.TraceID {
				return errors.New("delta span belongs to another trace")
			}
		}
		return nil
	}
	if len(rv.Added) != 0 {
		return errors.New("snapshot revision cannot carry an added-span list")
	}
	return nil
}
