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
	TaskID     string       `json:"taskId,omitempty"`
	Target     string       `json:"target"`
	Generation uint64       `json:"generation,omitempty"`
	After      string       `json:"after,omitempty"`
	Limit      int          `json:"limit"`
	Window     query.Window `json:"window"`
	Service    string       `json:"service,omitempty"`
}

type ExportTrace struct {
	ID       string          `json:"traceId"`
	Revision uint64          `json:"revision"`
	State    assemble.State  `json:"state"`
	Members  []assemble.Span `json:"members"`
	Path     []string        `json:"path"`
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
		(r.TaskID != "" && !assemble.ValidLabel(r.TaskID)) ||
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
			State: trace.Revision.State, Members: projection.Members,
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
// For historical consumers its weight is the sum of span durations.
func projectedPath(projection query.Projection) []string {
	members := make(map[string]assemble.Span, len(projection.Members))
	children := make(map[string][]string)
	rootSet := make(map[string]bool, len(projection.Members))
	for _, span := range projection.Members {
		members[span.ID] = span
		rootSet[span.ID] = true
	}
	for _, edge := range projection.Edges {
		children[edge.Parent] = append(children[edge.Parent], edge.Child)
		delete(rootSet, edge.Child)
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
	var parent string
	used := make(map[string]bool, len(trace.Path))
	for _, step := range trace.Path {
		span, present := index[step]
		if !present || used[step] || (parent != "" && span.Parent() != parent) {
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
