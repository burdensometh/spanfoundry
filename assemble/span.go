package assemble

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"unicode/utf8"
)

const (
	MaxAttributes    = 64
	MaxValueBytes    = 1024
	MaxNameBytes     = 256
	MaxSpansPerTrace = 250000
)

type Status string

const (
	Unset Status = "unset"
	OK    Status = "ok"
	Error Status = "error"
)

// RootEvidence classifies what a span's wire representation states about its
// parentage. The span encoding preserves all three cases: an explicit empty
// parent, an absent parent field, and a declared parent identifier.
type RootEvidence string

const (
	// ExplicitRoot means the parent field was present and empty: the span
	// declared itself a root.
	ExplicitRoot RootEvidence = "explicit-root"
	// UnknownRoot means the parent field was absent, so the span's root
	// evidence is unknown.
	UnknownRoot RootEvidence = "unknown"
	// DeclaredParent means the span named a parent identifier.
	DeclaredParent RootEvidence = "declared-parent"
)

// Span describes a completed local operation. Times are nanoseconds on the
// originating clock. A missing parent field and an explicit empty parent are
// preserved as distinct wire representations.
type Span struct {
	TraceID    string            `json:"traceId"`
	ID         string            `json:"spanId"`
	ParentID   *string           `json:"parentSpanId,omitempty"`
	Service    string            `json:"service"`
	Name       string            `json:"name"`
	Clock      string            `json:"clock"`
	Source     string            `json:"source"`
	Start      int64             `json:"startUnixNano"`
	End        int64             `json:"endUnixNano"`
	Status     Status            `json:"status"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func ValidID(id string, bytes int) bool {
	if len(id) != 2*bytes || id != strings.ToLower(id) {
		return false
	}
	decoded, err := hex.DecodeString(id)
	if err != nil {
		return false
	}
	for _, b := range decoded {
		if b != 0 {
			return true
		}
	}
	return false
}

func ValidLabel(s string) bool {
	if s == "" || len(s) > MaxNameBytes || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r <= ' ' || r == 127 {
			return false
		}
	}
	return true
}

func (s Span) Validate() error {
	if !ValidID(s.TraceID, 16) || !ValidID(s.ID, 8) {
		return errors.New("invalid trace or span identifier")
	}
	if p := s.Parent(); p != "" && (!ValidID(p, 8) || p == s.ID) {
		return errors.New("invalid parent identifier")
	}
	if !ValidLabel(s.Service) || !ValidLabel(s.Clock) || !ValidLabel(s.Source) {
		return errors.New("invalid service, clock or source")
	}
	if strings.TrimSpace(s.Name) == "" || len(s.Name) > MaxNameBytes || !utf8.ValidString(s.Name) {
		return errors.New("invalid operation name")
	}
	if s.Start < 0 || s.End < s.Start {
		return errors.New("invalid span interval")
	}
	switch s.Status {
	case Unset, OK, Error:
	default:
		return errors.New("invalid span status")
	}
	if len(s.Attributes) > MaxAttributes {
		return errors.New("too many attributes")
	}
	for key, value := range s.Attributes {
		if !ValidLabel(key) || len(value) > MaxValueBytes || !utf8.ValidString(value) {
			return fmt.Errorf("invalid attribute %q", key)
		}
	}
	return nil
}

func (s Span) Parent() string {
	if s.ParentID != nil {
		return *s.ParentID
	}
	return ""
}

// RootEvidence reports the parentage statement carried by the span's wire
// representation. A nil parent field and an explicit empty parent both read
// as no parent, but only the latter is evidence of a true root.
func (s Span) RootEvidence() RootEvidence {
	if s.ParentID == nil {
		return UnknownRoot
	}
	if *s.ParentID == "" {
		return ExplicitRoot
	}
	return DeclaredParent
}

func (s Span) Duration() int64 {
	return s.End - s.Start
}

func (s Span) Clone() Span {
	if s.ParentID != nil {
		parent := *s.ParentID
		s.ParentID = &parent
	}
	s.Attributes = maps.Clone(s.Attributes)
	return s
}

func (s Span) Equal(other Span) bool {
	return s.TraceID == other.TraceID && s.ID == other.ID &&
		s.Parent() == other.Parent() && (s.ParentID == nil) == (other.ParentID == nil) &&
		s.Service == other.Service && s.Name == other.Name && s.Clock == other.Clock &&
		s.Source == other.Source && s.Start == other.Start && s.End == other.End &&
		s.Status == other.Status && maps.Equal(s.Attributes, other.Attributes)
}

func (s Span) JSON() ([]byte, error) {
	return json.Marshal(s)
}
