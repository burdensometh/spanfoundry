package assemble

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
)

var ErrConflict = errors.New("conflicting span identity")
var ErrInvalidGraph = errors.New("invalid trace graph")

type State string

const (
	Incomplete State = "incomplete"
	Complete   State = "complete"
	Sealed     State = "sealed"
)

type Revision struct {
	TraceID    string `json:"traceId"`
	Generation uint64 `json:"generation"`
	State      State  `json:"state"`
	Members    []Span `json:"members"`
	// Evidence records each member's root evidence explicitly so a stored
	// revision remains self-describing across archive format versions. It is
	// required in v2 archives and absent in v1 ones.
	Evidence map[string]RootEvidence `json:"rootEvidence,omitempty"`
}

type Edge struct {
	Child   string `json:"child"`
	Parent  string `json:"parent"`
	Present bool   `json:"present"`
}

type Summary struct {
	Count          int      `json:"count"`
	Errors         int      `json:"errors"`
	Roots          int      `json:"roots"`
	UnknownRoots   int      `json:"unknownRoots"`
	MissingParents int      `json:"missingParents"`
	Start          int64    `json:"startUnixNano"`
	End            int64    `json:"endUnixNano"`
	Services       []string `json:"services"`
	Sources        []string `json:"sources"`
}

type Graph struct {
	traceID      string
	members      map[string]Span
	children     map[string][]string
	roots        []string
	unknownRoots []string
	orphanRoots  []string
	edges        []Edge
	summary      Summary
}

func SpanOrder(a, b Span) int {
	if earlier := cmp.Compare(a.Start, b.Start); earlier != 0 {
		return earlier
	}
	return cmp.Compare(a.ID, b.ID)
}

func Build(revision Revision) (*Graph, error) {
	if !ValidID(revision.TraceID, 16) || len(revision.Members) == 0 || len(revision.Members) > MaxSpansPerTrace {
		return nil, fmt.Errorf("%w: invalid revision bounds", ErrInvalidGraph)
	}
	g := &Graph{
		traceID:  revision.TraceID,
		members:  make(map[string]Span, len(revision.Members)),
		children: make(map[string][]string),
	}
	owned := make([]Span, 0, len(revision.Members))
	for _, span := range revision.Members {
		if span.TraceID != revision.TraceID {
			return nil, errors.New("mixed trace in revision")
		}
		if err := span.Validate(); err != nil {
			return nil, fmt.Errorf("span %s: %w", span.ID, err)
		}
		if _, exists := g.members[span.ID]; exists {
			return nil, fmt.Errorf("%w: %s", ErrConflict, span.ID)
		}
		span = span.Clone()
		g.members[span.ID] = span
		owned = append(owned, span)
	}
	if err := revision.checkEvidence(); err != nil {
		return nil, err
	}
	if err := g.link(owned); err != nil {
		return nil, err
	}
	return g, nil
}

// checkEvidence verifies a stored evidence manifest against the members it
// describes. A nil manifest belongs to a v1 archive and is derived on read.
func (r Revision) checkEvidence() error {
	if r.Evidence == nil {
		return nil
	}
	if len(r.Evidence) != len(r.Members) {
		return fmt.Errorf("%w: root evidence does not cover the members", ErrInvalidGraph)
	}
	for _, span := range r.Members {
		stored, ok := r.Evidence[span.ID]
		if !ok || stored != span.RootEvidence() {
			return fmt.Errorf("%w: stored root evidence differs from span %s", ErrInvalidGraph, span.ID)
		}
	}
	return nil
}

// EvidenceOf derives the root evidence manifest for a member list.
func EvidenceOf(members []Span) map[string]RootEvidence {
	evidence := make(map[string]RootEvidence, len(members))
	for _, span := range members {
		evidence[span.ID] = span.RootEvidence()
	}
	return evidence
}

func (g *Graph) link(members []Span) error {
	ordered := slices.Clone(members)
	slices.SortFunc(ordered, SpanOrder)
	services := make(map[string]struct{})
	sources := make(map[string]struct{})
	g.summary.Start = ordered[0].Start
	for _, span := range ordered {
		services[span.Service] = struct{}{}
		sources[span.Source] = struct{}{}
		g.summary.End = max(g.summary.End, span.End)
		if span.Status == Error {
			g.summary.Errors++
		}

		parent := span.Parent()
		switch span.RootEvidence() {
		case ExplicitRoot:
			g.roots = append(g.roots, span.ID)
		case UnknownRoot:
			g.unknownRoots = append(g.unknownRoots, span.ID)
		default:
			_, present := g.members[parent]
			g.edges = append(g.edges, Edge{Child: span.ID, Parent: parent, Present: present})
			if present {
				g.children[parent] = append(g.children[parent], span.ID)
			} else {
				g.orphanRoots = append(g.orphanRoots, span.ID)
			}
		}
	}
	g.summary.Services = sortedSet(services)
	g.summary.Sources = sortedSet(sources)
	g.summary.Count = len(members)
	g.summary.Roots = len(g.roots)
	g.summary.UnknownRoots = len(g.unknownRoots)
	g.summary.MissingParents = len(g.orphanRoots)
	if len(g.Walk()) != len(members) {
		return fmt.Errorf("%w: parent cycle", ErrInvalidGraph)
	}
	return nil
}

func sortedSet(set map[string]struct{}) []string {
	result := make([]string, 0, len(set))
	for value := range set {
		result = append(result, value)
	}
	slices.Sort(result)
	return result
}

// Walk returns ancestors before descendants, including the roots of detached
// components. The stack keeps a long chain off the call stack.
func (g *Graph) Walk() []string {
	order := make([]string, 0, len(g.members))
	stack := make([]string, 0, len(g.roots)+len(g.unknownRoots)+len(g.orphanRoots))
	for _, roots := range [][]string{g.orphanRoots, g.unknownRoots, g.roots} {
		for i := len(roots) - 1; i >= 0; i-- {
			stack = append(stack, roots[i])
		}
	}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		order = append(order, id)
		children := g.children[id]
		for i := len(children) - 1; i >= 0; i-- {
			stack = append(stack, children[i])
		}
	}
	return order
}

func (g *Graph) TraceID() string {
	return g.traceID
}

func (g *Graph) Span(id string) (Span, bool) {
	span, ok := g.members[id]
	return span.Clone(), ok
}

func (g *Graph) Children(id string) []string {
	return slices.Clone(g.children[id])
}

func (g *Graph) Roots() []string {
	return slices.Clone(g.roots)
}

// UnknownRoots returns the spans whose parent field was absent on the wire.
// They head components, but their root evidence is unknown.
func (g *Graph) UnknownRoots() []string {
	return slices.Clone(g.unknownRoots)
}

func (g *Graph) Detached() []string {
	return slices.Clone(g.orphanRoots)
}

func (g *Graph) Edges() []Edge {
	return slices.Clone(g.edges)
}

func (g *Graph) Summary() Summary {
	summary := g.summary
	summary.Services = slices.Clone(summary.Services)
	summary.Sources = slices.Clone(summary.Sources)
	return summary
}

// State judges a graph by confirmed evidence: exactly one explicit root and
// no components with unknown or missing parentage.
func (g *Graph) State() State {
	if len(g.roots) == 1 && len(g.unknownRoots) == 0 && len(g.orphanRoots) == 0 {
		return Complete
	}
	return Incomplete
}

// LegacyState applies the v1 rule, which could not distinguish an explicit
// empty parent from an absent parent field and accepted either as a root. It
// remains the validation rule for archives written in the v1 format.
func (g *Graph) LegacyState() State {
	if len(g.roots)+len(g.unknownRoots) == 1 && len(g.orphanRoots) == 0 {
		return Complete
	}
	return Incomplete
}

func (r Revision) Clone() Revision {
	copy := r
	copy.Members = make([]Span, 0, len(r.Members))
	for _, span := range r.Members {
		copy.Members = append(copy.Members, span.Clone())
	}
	copy.Evidence = maps.Clone(r.Evidence)
	return copy
}
