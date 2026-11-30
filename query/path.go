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

// nodeMemo records one span's suffix selection together with the inputs that
// produced it. Validation recomputes only when a span's own interval, clock or
// service changed, its present-child set changed, or any child's recorded
// suffix score differs from what the child now reports. Because span content in
// a revision is immutable, a matching child identifier plus score is exactly
// the dependency the recurrence used, so a valid node can be accepted without
// walking its subtree.
type nodeMemo struct {
	best        bestSuffix
	service     string
	clock       string
	duration    int64
	start       int64
	end         int64
	children    []string
	childScores []int64
}

// PathMemo is a reusable suffix selection for one trace revision. It keeps each
// span's best suffix and the facts behind it, and counts how many nodes were
// actually recomputed versus accepted from a seed.
//
// A memo may be retained across queries of the same graph, or used to seed a
// later revision that adds spans to the same trace. Seeding is always safe: a
// stale entry merely fails validation and is recomputed, so a seeded run can
// only cost extra work, never change the answer.
type PathMemo struct {
	nodes     map[string]nodeMemo
	recompute int
	reused    int
}

func newMemo() *PathMemo {
	return &PathMemo{nodes: make(map[string]nodeMemo)}
}

// Seed builds a fresh memo from a previous memo. Node values are shared by
// copy, including their immutable child slices: recomputation always installs a
// whole new node with freshly owned slices and never mutates an existing one, so
// sharing is safe and avoids an allocation per span. Only the map spine is
// copied, so writes during this run do not disturb the seed.
func Seed(previous *PathMemo) *PathMemo {
	if previous == nil {
		return newMemo()
	}
	memo := &PathMemo{nodes: make(map[string]nodeMemo, len(previous.nodes))}
	for id, node := range previous.nodes {
		memo.nodes[id] = node
	}
	return memo
}

// Recomputed reports how many spans had their suffix recomputed while
// producing the path. Reused reports how many spans were accepted from a seed
// without recomputation. Recomputed is the reviewable processing-node count.
func (m *PathMemo) Recomputed() int { return m.recompute }
func (m *PathMemo) Reused() int     { return m.reused }

// Critical describes a causal path ordered by local exclusive elapsed time.
// Uncorrelated clocks never contribute to overlap deductions. Visited reports
// how many spans this computation had to process.
func Critical(graph *assemble.Graph) Path {
	path, _ := CriticalPathWith(graph, nil)
	return path
}

// CriticalPathWith computes the critical path, seeding suffix choices from a
// previous memo when one is supplied. It returns the path and the memo to
// retain for a later revision. The path is field-for-field identical to the
// one Critical computes over the whole graph; Path.Visited reports the nodes
// this run actually recomputed, which is what an incremental update costs.
func CriticalPathWith(graph *assemble.Graph, seed *PathMemo) (Path, *PathMemo) {
	memo := Seed(seed)
	order := graph.Walk()
	// Walk is ancestors-first, so iterate in reverse to settle children before
	// their parent. Children are sorted so neither the tie-break nor validation
	// depends on edge insertion order.
	for i := len(order) - 1; i >= 0; i-- {
		id := order[i]
		parent, _ := graph.Peek(id)
		children := sortedChildList(graph, id)
		if node, ok := memo.nodes[id]; ok && memo.matches(node, parent, children) {
			memo.reused++
			continue
		}
		memo.recomputeSpan(graph, parent, children)
	}

	roots, detached := graph.Roots(), graph.Detached()
	var head string
	var headBest bestSuffix
	consider := func(root string) {
		candidate := memo.nodes[root].best
		if head == "" || candidate.score > headBest.score ||
			(candidate.score == headBest.score && root < head) {
			head, headBest = root, candidate
		}
	}
	for _, root := range roots {
		consider(root)
	}
	for _, root := range detached {
		consider(root)
	}
	candidates := len(roots) + len(detached)
	path := Path{
		Steps: make([]Step, 0), Score: memo.nodes[head].best.score, Visited: memo.recompute,
		Uncertain: candidates != 1 || len(detached) > 0,
	}
	var lastClock string
	for id := head; id != ""; id = memo.nodes[id].best.next {
		span, _ := graph.Peek(id)
		unlinked := lastClock != "" && lastClock != span.Clock
		path.Steps = append(path.Steps, Step{
			ID: id, Service: span.Service, Clock: span.Clock, Duration: span.Duration(),
			Local: memo.nodes[id].best.local, UnknownFromParent: unlinked,
		})
		path.Uncertain = path.Uncertain || unlinked
		lastClock = span.Clock
	}
	return path, memo
}

// sortedChildList returns a span's present children in ascending identifier
// order. The graph keeps children in insertion order, so it copies only when
// the order is not already sorted; a sorted list is returned read-only.
func sortedChildList(graph *assemble.Graph, id string) []string {
	children := graph.ChildList(id)
	if slices.IsSorted(children) {
		return children
	}
	children = slices.Clone(children)
	slices.Sort(children)
	return children
}

// matches reports whether a stored node's selection still follows from the
// current span interval and the current child suffix scores. Children were
// settled earlier in the traversal, so memo.nodes holds their fresh scores.
func (m *PathMemo) matches(node nodeMemo, parent assemble.Span, children []string) bool {
	if node.service != parent.Service || node.clock != parent.Clock || node.duration != parent.Duration() ||
		node.start != parent.Start || node.end != parent.End || !slices.Equal(node.children, children) {
		return false
	}
	for i, childID := range children {
		if node.childScores[i] != m.nodes[childID].best.score {
			return false
		}
	}
	return true
}

// recomputeSpan applies the suffix recurrence for one span. It reads child
// scopes from graph for overlap and child scores from the memo. A winner is
// kept only when its score is strictly greater, or equal with a smaller
// identifier, reproducing the whole-graph ordering exactly.
func (m *PathMemo) recomputeSpan(graph *assemble.Graph, parent assemble.Span, children []string) {
	windows := make([]Interval, 0, len(children))
	childScores := make([]int64, len(children))
	var winner string
	var greatest int64
	for i, childID := range children {
		child, _ := graph.Peek(childID)
		if bounds, ok := overlap(parent, child); ok {
			windows = append(windows, bounds)
		}
		score := m.nodes[childID].best.score
		childScores[i] = score
		if winner == "" || score > greatest || (score == greatest && childID < winner) {
			winner, greatest = childID, score
		}
	}
	local := parent.Duration() - unionDuration(windows)
	m.nodes[parent.ID] = nodeMemo{
		best:    bestSuffix{score: extend(local, greatest), next: winner, local: local},
		service: parent.Service, clock: parent.Clock, duration: parent.Duration(),
		start: parent.Start, end: parent.End,
		// Copy the child list so a memo retained past this graph does not pin
		// the graph's internal child slices alive.
		children: slices.Clone(children), childScores: childScores,
	}
	m.recompute++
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
