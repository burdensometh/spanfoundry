package exporter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"spanfoundry/assemble"
	"spanfoundry/query"
	"spanfoundry/store"
)

const (
	MaxPageSize     = 128
	MaxPayloadBytes = 32 << 20
)

var ErrInvalid = errors.New("invalid export request")
var ErrPayloadTooLarge = errors.New("export payload exceeds receiver limit")

type Request struct {
	Target     string       `json:"target"`
	Generation uint64       `json:"generation,omitempty"`
	After      string       `json:"after,omitempty"`
	Limit      int          `json:"limit"`
	Window     query.Window `json:"window"`
	Service    string       `json:"service,omitempty"`
}

// ExportTrace carries the shipped projection for one trace. Members are the
// selected service's spans; Roots are members with no parent field; Edges are
// parent links whose parent is also selected; References preserve the parent
// ID for a selected child whose parent was filtered out of the view or has not
// arrived at the fixed generation. A reference never turns its child into a
// root, so a receiver can distinguish a true root from a causal boundary.
type ExportTrace struct {
	ID       string         `json:"traceId"`
	Revision uint64         `json:"revision"`
	State    assemble.State `json:"state"`
	query.Projection
	Path []string `json:"path"`
}

type Page struct {
	ID         string        `json:"pageId"`
	Target     string        `json:"target"`
	Generation uint64        `json:"viewGeneration"`
	After      string        `json:"after,omitempty"`
	Next       string        `json:"next,omitempty"`
	More       bool          `json:"more"`
	Traces     []ExportTrace `json:"traces"`
}

func (r Request) Validate() error {
	if !assemble.ValidLabel(r.Target) || r.Limit < 1 || r.Limit > MaxPageSize ||
		(r.Service != "" && !assemble.ValidLabel(r.Service)) ||
		(r.After != "" && !assemble.ValidID(r.After, 16)) {
		return ErrInvalid
	}
	if err := r.Window.Validate(); err != nil {
		return errors.Join(ErrInvalid, err)
	}
	return nil
}

func buildPage(ctx context.Context, snapshot store.Snapshot, request Request) (Page, error) {
	page := Page{
		Target: request.Target, Generation: snapshot.Generation, After: request.After,
		Traces: make([]ExportTrace, 0, request.Limit),
	}
	var conversion error
	_, err := snapshot.ScanContext(ctx, request.After, func(trace store.Trace) bool {
		if !trace.Keep || !request.Window.Contains(trace.Revision.Members[0].Start) {
			return true
		}
		graph, err := assemble.Build(trace.Revision)
		if err != nil {
			conversion = err
			return false
		}
		projection := query.Project(trace.Revision, graph, request.Service)
		if len(projection.Members) == 0 {
			return true
		}
		if len(page.Traces) == request.Limit {
			page.More = true
			return false
		}
		page.Traces = append(page.Traces, ExportTrace{
			ID: trace.Revision.TraceID, Revision: trace.Revision.Generation,
			State: trace.Revision.State, Projection: projection,
			Path: projectedPath(projection),
		})
		page.Next = trace.Revision.TraceID
		return true
	})
	if err := errors.Join(err, conversion); err != nil {
		return Page{}, err
	}
	if len(page.Traces) > 0 {
		page.ID, err = page.hash()
	}
	return page, err
}

// The receiver's path is a compact list through the shipped projection.
// For historical consumers its weight is the sum of span durations. It starts
// only at a true root (a selected member with no parent) and follows visible
// parent edges, so a selected child whose parent was filtered or has not
// arrived is never promoted to a root; its boundary survives in References.
func projectedPath(projection query.Projection) []string {
	members := make(map[string]assemble.Span, len(projection.Members))
	children := make(map[string][]string)
	for _, span := range projection.Members {
		members[span.ID] = span
	}
	for _, edge := range projection.Edges {
		children[edge.Parent] = append(children[edge.Parent], edge.Child)
	}
	rootSet := make(map[string]bool, len(projection.Roots))
	for _, id := range projection.Roots {
		if _, ok := members[id]; ok {
			rootSet[id] = true
		}
	}

	type route struct {
		next   string
		weight int64
	}
	order := make([]string, 0, len(members))
	frontier := make([]string, 0, len(rootSet))
	for id := range rootSet {
		frontier = append(frontier, id)
	}
	for len(frontier) > 0 {
		id := frontier[len(frontier)-1]
		frontier = frontier[:len(frontier)-1]
		order = append(order, id)
		frontier = append(frontier, children[id]...)
	}
	routes := make(map[string]route, len(order))
	for i := len(order) - 1; i >= 0; i-- {
		id := order[i]
		var chosen route
		for _, child := range children[id] {
			weight := routes[child].weight
			if chosen.next == "" || weight > chosen.weight ||
				(weight == chosen.weight && child < chosen.next) {
				chosen = route{next: child, weight: weight}
			}
		}
		chosen.weight += min(math.MaxInt64-chosen.weight, members[id].Duration())
		routes[id] = chosen
	}
	var first string
	for id := range rootSet {
		if first == "" || routes[id].weight > routes[first].weight ||
			(routes[id].weight == routes[first].weight && id < first) {
			first = id
		}
	}
	path := make([]string, 0)
	for id := first; id != ""; id = routes[id].next {
		path = append(path, id)
	}
	return path
}

func (p Page) hash() (string, error) {
	p.ID = ""
	body, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	if len(body) > MaxPayloadBytes {
		return "", ErrPayloadTooLarge
	}
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:]), nil
}

func (p Page) Validate() error {
	if p.Generation == 0 || !assemble.ValidLabel(p.Target) ||
		!validPageID(p.ID) || len(p.Traces) == 0 || len(p.Traces) > MaxPageSize ||
		p.Next != p.Traces[len(p.Traces)-1].ID ||
		(p.After != "" && !assemble.ValidID(p.After, 16)) {
		return errors.New("invalid page envelope")
	}
	last := p.After
	for _, trace := range p.Traces {
		if trace.ID <= last || !assemble.ValidID(trace.ID, 16) ||
			trace.Revision == 0 || trace.Revision > p.Generation ||
			len(trace.Members) == 0 {
			return errors.New("invalid trace in page")
		}
		if err := validateMembers(trace); err != nil {
			return err
		}
		last = trace.ID
	}
	want, err := p.hash()
	if err != nil {
		return err
	}
	if p.ID != want {
		return errors.New("page identity checksum mismatch")
	}
	return nil
}

func validateMembers(trace ExportTrace) error {
	index := make(map[string]assemble.Span, len(trace.Members))
	for _, span := range trace.Members {
		if err := span.Validate(); err != nil {
			return err
		}
		if span.TraceID != trace.ID {
			return errors.New("member belongs to a different trace")
		}
		if _, duplicated := index[span.ID]; duplicated {
			return fmt.Errorf("duplicate member %s", span.ID)
		}
		index[span.ID] = span
	}
	visible := make(map[string]string, len(trace.Members)) // child -> visible parent
	rootSet := make(map[string]bool, len(trace.Roots))
	for _, id := range trace.Roots {
		span, ok := index[id]
		if !ok || rootSet[id] || span.Parent() != "" {
			return errors.New("invalid projected root")
		}
		rootSet[id] = true
	}
	boundary := make(map[string]query.Boundary)
	for _, edge := range trace.Edges {
		child, present := index[edge.Child]
		_, parentSelected := index[edge.Parent]
		if !present || !parentSelected || !edge.Present || child.Parent() != edge.Parent ||
			visible[edge.Child] != "" {
			return errors.New("invalid projected edge")
		}
		visible[edge.Child] = edge.Parent
	}
	for _, ref := range trace.References {
		child, present := index[ref.Child]
		if !present || child.Parent() != ref.Parent || visible[ref.Child] != "" ||
			boundary[ref.Child] != "" {
			return errors.New("invalid projected reference")
		}
		// A reference exists exactly when the parent is not a selected member
		// of this view. OutsideService means the fixed visible generation
		// contains the parent in another service; MissingParent means it has
		// not arrived. The receiver cannot recompute which from the service
		// view alone, so it trusts the boundary tag while keeping the parent ID.
		if _, selected := index[ref.Parent]; selected {
			return errors.New("reference names a selected parent")
		}
		switch ref.Boundary {
		case query.OutsideService, query.MissingParent:
		default:
			return errors.New("unknown reference boundary")
		}
		boundary[ref.Child] = ref.Boundary
	}
	for _, span := range trace.Members {
		parent := span.Parent()
		switch {
		case parent == "":
			if !rootSet[span.ID] {
				return errors.New("member without parent is not a projected root")
			}
		case visible[span.ID] == "" && boundary[span.ID] == "":
			return errors.New("member with parent has no projected relation")
		}
	}
	var parent string
	used := make(map[string]bool, len(trace.Path))
	for _, step := range trace.Path {
		_, present := index[step]
		if !present || used[step] || (parent != "" && visible[step] != parent) {
			return errors.New("invalid projected path")
		}
		used[step] = true
		parent = step
	}
	return nil
}

func validPageID(s string) bool {
	return assemble.ValidID(s, sha256.Size)
}
