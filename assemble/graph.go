package assemble

import (
	"cmp"
	"errors"
	"fmt"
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
	MissingParents int      `json:"missingParents"`
	Start          int64    `json:"startUnixNano"`
	End            int64    `json:"endUnixNano"`
	Services       []string `json:"services"`
	Sources        []string `json:"sources"`
}

type Graph struct {
	traceID     string
	members     map[string]Span
	children    map[string][]string
	roots       []string
	orphanRoots []string
	edges       []Edge
	summary     Summary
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
	if err := g.link(owned); err != nil {
		return nil, err
	}
	return g, nil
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
		if parent == "" {
			g.roots = append(g.roots, span.ID)
			continue
		}
		_, present := g.members[parent]
		g.edges = append(g.edges, Edge{Child: span.ID, Parent: parent, Present: present})
		if present {
			g.children[parent] = append(g.children[parent], span.ID)
		} else {
			g.orphanRoots = append(g.orphanRoots, span.ID)
		}
	}
	g.summary.Services = sortedSet(services)
	g.summary.Sources = sortedSet(sources)
	g.summary.Count = len(members)
	g.summary.Roots = len(g.roots)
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
	stack := make([]string, 0, len(g.roots)+len(g.orphanRoots))
	for _, roots := range [][]string{g.orphanRoots, g.roots} {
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

// Len reports the number of member spans without allocating a traversal.
func (g *Graph) Len() int {
	return len(g.members)
}

func (g *Graph) Span(id string) (Span, bool) {
	span, ok := g.members[id]
	return span.Clone(), ok
}

// Peek returns a member span without copying it. Callers must not mutate the
// returned value or any map it references; it exists for read-only passes such
// as path and timing analysis that would otherwise allocate a clone per span.
func (g *Graph) Peek(id string) (Span, bool) {
	span, ok := g.members[id]
	return span, ok
}

func (g *Graph) Children(id string) []string {
	return slices.Clone(g.children[id])
}

// ChildList returns the present children of a span without copying. Callers
// must treat the slice as read-only. It is aimed at hot read paths that only
// iterate the children.
func (g *Graph) ChildList(id string) []string {
	return g.children[id]
}

func (g *Graph) Roots() []string {
	return slices.Clone(g.roots)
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

func (g *Graph) State() State {
	if len(g.roots) == 1 && len(g.orphanRoots) == 0 {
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
	return copy
}
