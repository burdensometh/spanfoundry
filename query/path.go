package query

import (
	"cmp"
	"errors"
	"math"
	"slices"

	"spanfoundry/assemble"
)

type Interval struct {
	Start int64 `json:"startUnixNano"`
	End   int64 `json:"endUnixNano"`
}

type Step struct {
	ID                string `json:"spanId"`
	Service           string `json:"service"`
	Clock             string `json:"clock"`
	Duration          int64  `json:"durationNanos"`
	Local             int64  `json:"exclusiveNanos"`
	UnknownFromParent bool   `json:"unknownFromParent,omitempty"`
}

type Path struct {
	Steps     []Step `json:"steps"`
	Score     int64  `json:"scoreNanos"`
	Uncertain bool   `json:"uncertain"`
	Visited   int    `json:"visited"`
}

type bestSuffix struct {
	score int64
	next  string
	local int64
}

func overlap(parent, child assemble.Span) (Interval, bool) {
	if child.Clock != parent.Clock {
		return Interval{}, false
	}
	result := Interval{Start: max(parent.Start, child.Start), End: min(parent.End, child.End)}
	return result, result.Start < result.End
}

func unionDuration(windows []Interval) int64 {
	if len(windows) == 0 {
		return 0
	}
	slices.SortFunc(windows, func(a, b Interval) int {
		if byStart := cmp.Compare(a.Start, b.Start); byStart != 0 {
			return byStart
		}
		return cmp.Compare(a.End, b.End)
	})
	merged := windows[0]
	var total int64
	for _, next := range windows[1:] {
		if next.Start > merged.End {
			total += merged.End - merged.Start
			merged = next
			continue
		}
		merged.End = max(merged.End, next.End)
	}
	return total + (merged.End - merged.Start)
}

func extend(a, b int64) int64 {
	if math.MaxInt64-a < b {
		return math.MaxInt64
	}
	return a + b
}

// Critical describes a causal path ordered by local exclusive elapsed time.
// Uncorrelated clocks never contribute to overlap deductions.
func Critical(graph *assemble.Graph) Path {
	order := graph.Walk()
	best := make(map[string]bestSuffix, len(order))
	for i := len(order) - 1; i >= 0; i-- {
		id := order[i]
		parent, _ := graph.Span(id)
		children := graph.Children(id)
		windows := make([]Interval, 0, len(children))
		var winner string
		var greatest int64
		for _, childID := range children {
			child, _ := graph.Span(childID)
			if bounds, ok := overlap(parent, child); ok {
				windows = append(windows, bounds)
			}
			score := best[childID].score
			if winner == "" || score > greatest || (score == greatest && childID < winner) {
				winner, greatest = childID, score
			}
		}
		local := parent.Duration() - unionDuration(windows)
		best[id] = bestSuffix{score: extend(local, greatest), next: winner, local: local}
	}

	candidates := append(graph.Roots(), graph.UnknownRoots()...)
	candidates = append(candidates, graph.Detached()...)
	var head string
	for _, root := range candidates {
		if head == "" || best[root].score > best[head].score ||
			(best[root].score == best[head].score && root < head) {
			head = root
		}
	}
	path := Path{
		Steps: make([]Step, 0), Score: best[head].score, Visited: len(order),
		Uncertain: len(candidates) != 1 || len(graph.UnknownRoots()) > 0 || len(graph.Detached()) > 0,
	}
	var lastClock string
	for id := head; id != ""; id = best[id].next {
		span, _ := graph.Span(id)
		unlinked := lastClock != "" && lastClock != span.Clock
		path.Steps = append(path.Steps, Step{
			ID: id, Service: span.Service, Clock: span.Clock, Duration: span.Duration(),
			Local: best[id].local, UnknownFromParent: unlinked,
		})
		path.Uncertain = path.Uncertain || unlinked
		lastClock = span.Clock
	}
	return path
}

type Chain struct {
	Members []string `json:"members"`
	Missing string   `json:"missingParent,omitempty"`
}

func Ancestors(graph *assemble.Graph, spanID string) (Chain, error) {
	current, ok := graph.Span(spanID)
	if !ok {
		return Chain{}, errors.New("span is not in trace")
	}
	result := Chain{Members: []string{spanID}}
	for current.Parent() != "" {
		parent := current.Parent()
		member, ok := graph.Span(parent)
		if !ok {
			result.Missing = parent
			break
		}
		result.Members = append(result.Members, parent)
		current = member
	}
	return result, nil
}
