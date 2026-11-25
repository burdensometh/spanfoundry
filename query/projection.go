package query

import (
	"spanfoundry/assemble"
)

type Boundary string

const (
	OutsideService Boundary = "outside-service"
	MissingParent  Boundary = "missing-parent"
)

type Reference struct {
	Child    string   `json:"child"`
	Parent   string   `json:"parent"`
	Boundary Boundary `json:"boundary"`
}

type Projection struct {
	Members    []assemble.Span `json:"members"`
	Edges      []assemble.Edge `json:"edges"`
	Roots      []string        `json:"roots"`
	References []Reference     `json:"references"`
}

func Project(revision assemble.Revision, graph *assemble.Graph, service string) Projection {
	view := Projection{
		Members: make([]assemble.Span, 0), Edges: make([]assemble.Edge, 0),
		Roots: make([]string, 0), References: make([]Reference, 0),
	}
	selected := make(map[string]bool, len(revision.Members))
	for _, member := range revision.Members {
		if service != "" && member.Service != service {
			continue
		}
		view.Members = append(view.Members, member)
		selected[member.ID] = true
		if member.Parent() == "" {
			view.Roots = append(view.Roots, member.ID)
		}
	}
	for _, edge := range graph.Edges() {
		if !selected[edge.Child] {
			continue
		}
		if edge.Present && selected[edge.Parent] {
			view.Edges = append(view.Edges, edge)
			continue
		}
		boundary := MissingParent
		if edge.Present {
			boundary = OutsideService
		}
		view.References = append(view.References, Reference{
			Child: edge.Child, Parent: edge.Parent, Boundary: boundary,
		})
	}
	return view
}
