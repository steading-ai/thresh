package dag

import (
	"fmt"
	"slices"
)

// ID names a node within its graph.
type ID int

// None is the ID of no node.
const None ID = -1

// Kind is a node's step type.
type Kind string

// The node kinds, one per step type.
const (
	Command Kind = "command"
	Wait    Kind = "wait"
	Block   Kind = "block"
	Input   Kind = "input"
	Trigger Kind = "trigger"
	Group   Kind = "group"
)

// HasJobs reports whether a step of this kind has jobs. A wait step's and a
// group's outcomes are derived from the nodes they depend on.
func (k Kind) HasJobs() bool { return k != Wait && k != Group }

// Node is one step.
type Node struct {
	ID   ID     `json:"id"`
	Kind Kind   `json:"kind"`
	Key  string `json:"key,omitempty"`
	// Path is the step's place in the pipeline, such as steps[2].steps[0].
	Path string `json:"path"`
	// Group is the group the step is in, or None.
	Group ID `json:"group"`
	// Deps are the nodes the step waits for.
	Deps []Edge `json:"deps,omitempty"`
	// Members are a group's steps.
	Members []ID `json:"members,omitempty"`
	// ContinueOnFailure is a wait step's continue_on_failure. It is false
	// for a wait step a block step follows, which Buildkite ignores
	// (step_types/_block_wait.md).
	ContinueOnFailure    bool   `json:"continue_on_failure,omitempty"`
	CancelOnBuildFailing bool   `json:"cancel_on_build_failing,omitempty"`
	BlockedState         string `json:"blocked_state,omitempty"`
	// Fields are a block or input step's form fields.
	Fields []Field `json:"fields,omitempty"`
	// Removed marks a step an upload with replace took out of the build;
	// it leaves the build while it is Dropped.
	Removed bool `json:"removed,omitempty"`
}

// Dropped reports whether step id has left the build: it is Removed, and
// none of its jobs, nor its steps' for a group, has started, a canceled
// job counting as one that didn't. A removed step whose job started
// before the removal landed stays, as the upload would have left it.
func (g *Graph) Dropped(id ID, s States) bool {
	n := g.Nodes[id]
	if !n.Removed {
		return false
	}
	for _, m := range n.Members {
		if !g.Dropped(m, s) {
			return false
		}
	}
	for _, st := range s[id] {
		if !unstarted(st) && st != Blocked && st != Canceled {
			return false
		}
	}
	return true
}

// Edge is a dependency on another node.
type Edge struct {
	To ID `json:"to"`
	// AllowFailure lets the dependency fail or not run without stopping
	// the step: the dependency's allow_failure, or the step's
	// allow_dependency_failure.
	AllowFailure bool `json:"allow_failure,omitempty"`
	// Implicit marks an edge to the nearest preceding wait or block step,
	// rather than one depends_on names.
	Implicit bool `json:"implicit,omitempty"`
}

// Graph is a build's steps and their dependencies, with each node's ID its
// index in Nodes.
type Graph struct {
	Nodes []Node `json:"nodes"`
	// Order is the pipeline's top-level steps in pipeline order, once an
	// upload has inserted steps; empty for a graph New built, whose
	// top-level nodes are in ID order.
	Order []ID `json:"order,omitempty"`
	// Inserted maps each top-level step an upload inserted to the
	// top-level step it was inserted after.
	Inserted map[ID]ID `json:"inserted,omitempty"`
}

// TopLevel returns the IDs of g's top-level steps in pipeline order,
// leaving out those an upload removed.
func (g *Graph) TopLevel() []ID {
	if len(g.Order) > 0 {
		return slices.Clone(g.Order)
	}
	var out []ID
	for _, n := range g.Nodes {
		if n.Group == None {
			out = append(out, n.ID)
		}
	}
	return out
}

// Step is one step as New takes it.
type Step struct {
	Kind Kind
	Key  string
	Path string
	// DependsOn is the step's depends_on, and ExplicitDependencies whether
	// it set one, even to nothing.
	DependsOn              []Dependency
	ExplicitDependencies   bool
	AllowDependencyFailure bool
	ContinueOnFailure      bool
	CancelOnBuildFailing   bool
	BlockedState           string
	Fields                 []Field
	// Steps are a group's steps.
	Steps []Step
}

// Dependency is one entry of depends_on.
type Dependency struct {
	Key          string
	AllowFailure bool
}

// New builds the graph of steps. omitted holds the keys of steps the build
// doesn't have because their if or branches excluded them: a dependency on
// one is ignored (depends_on.md, "How skipped steps affect dependencies").
// A dependency on any other key that no step has is an error, as is a
// cycle.
func New(steps []Step, omitted map[string]bool) (*Graph, error) {
	b := builder{g: &Graph{}, keys: map[string]ID{}}
	b.number(steps, None)
	if b.err != nil {
		return nil, b.err
	}
	b.chain(steps, b.top(steps, 0), nil, omitted, None, nil)
	if b.err != nil {
		return nil, b.err
	}
	if _, err := b.g.sort(); err != nil {
		return nil, err
	}
	return b.g, nil
}

type builder struct {
	g    *Graph
	keys map[string]ID
	err  error
}

func (b *builder) fail(format string, args ...any) {
	if b.err == nil {
		b.err = fmt.Errorf(format, args...)
	}
}

// number gives every step a node, a group's steps after the group.
func (b *builder) number(steps []Step, group ID) {
	for _, st := range steps {
		id := ID(len(b.g.Nodes))
		b.g.Nodes = append(b.g.Nodes, Node{
			ID: id, Kind: st.Kind, Key: st.Key, Path: st.Path, Group: group,
			ContinueOnFailure:    st.ContinueOnFailure,
			CancelOnBuildFailing: st.CancelOnBuildFailing,
			BlockedState:         st.BlockedState,
			Fields:               st.Fields,
		})
		if st.Key != "" {
			if _, dup := b.keys[st.Key]; dup {
				b.fail("%s: key %q is already a step's", st.Path, st.Key)
			}
			b.keys[st.Key] = id
		}
		if group != None {
			b.g.Nodes[group].Members = append(b.g.Nodes[group].Members, id)
		}
		if st.Kind == Group {
			b.number(st.Steps, id)
		}
	}
}

// top returns the IDs number gave steps, visiting them in order from
// first.
func (b *builder) top(steps []Step, first ID) []ID {
	ids := make([]ID, 0, len(steps))
	next := first
	for _, st := range steps {
		ids = append(ids, next)
		next += 1 + ID(count(st.Steps))
	}
	return ids
}

func count(steps []Step) int {
	n := len(steps)
	for _, st := range steps {
		n += count(st.Steps)
	}
	return n
}

// chain gives the steps of one list, the pipeline's or a group's, their
// edges. Each step depends on the nearest preceding wait or block step
// unless it sets depends_on; a wait or block step depends on every step
// since the previous one, and on that one; an input step depends on
// nothing it doesn't name (depends_on.md, step_types/input_step.md). Every
// step of a group also has its group's edges. The list follows barrier,
// the nearest wait or block step before it, and the steps since, as it
// does when an upload inserts it into a pipeline; chain returns the
// list's own last barrier and the steps since it, for the steps after.
func (b *builder) chain(steps []Step, ids []ID, inherited []Edge, omitted map[string]bool, barrier ID, since []ID) (ID, []ID) {
	for i, st := range steps {
		id := ids[i]
		n := &b.g.Nodes[id]
		var deps []Edge
		switch {
		case st.ExplicitDependencies:
			for _, d := range st.DependsOn {
				to, ok := b.keys[d.Key]
				if !ok {
					if !omitted[d.Key] {
						b.fail("%s: depends_on names %q, which no step has as its key", st.Path, d.Key)
					}
					continue
				}
				deps = append(deps, Edge{To: to, AllowFailure: d.AllowFailure || st.AllowDependencyFailure})
			}
		case st.Kind == Wait || st.Kind == Block:
			for _, to := range since {
				deps = append(deps, Edge{To: to, AllowFailure: st.AllowDependencyFailure, Implicit: true})
			}
			if barrier != None {
				deps = append(deps, Edge{To: barrier, AllowFailure: st.AllowDependencyFailure, Implicit: true})
			}
		case st.Kind == Input:
		default:
			if barrier != None {
				deps = append(deps, Edge{To: barrier, AllowFailure: st.AllowDependencyFailure, Implicit: true})
			}
		}
		if st.Kind == Block && len(since) == 0 && barrier != None && b.g.Nodes[barrier].Kind == Wait {
			b.g.Nodes[barrier].ContinueOnFailure = false
		}
		deps = append(deps, inherited...)
		n.Deps = deps
		switch st.Kind {
		case Wait, Block:
			barrier, since = id, nil
		case Input:
		default:
			since = append(since, id)
		}
		if st.Kind == Group {
			b.chain(st.Steps, b.g.Nodes[id].Members, n.Deps, omitted, None, nil)
		}
	}
	return barrier, since
}

// sort orders the nodes so that each comes after its dependencies and a
// group after its steps, or reports a cycle.
func (g *Graph) sort() ([]ID, error) {
	before := make([][]ID, len(g.Nodes))
	waiting := make([]int, len(g.Nodes))
	for _, n := range g.Nodes {
		for _, e := range n.Deps {
			before[e.To] = append(before[e.To], n.ID)
			waiting[n.ID]++
		}
		for _, m := range n.Members {
			before[m] = append(before[m], n.ID)
			waiting[n.ID]++
		}
	}
	var ready []ID
	for _, n := range g.Nodes {
		if waiting[n.ID] == 0 {
			ready = append(ready, n.ID)
		}
	}
	order := make([]ID, 0, len(g.Nodes))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)
		for _, next := range before[id] {
			if waiting[next]--; waiting[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if len(order) < len(g.Nodes) {
		var stuck []string
		for _, n := range g.Nodes {
			if waiting[n.ID] > 0 {
				stuck = append(stuck, n.Path)
			}
		}
		slices.Sort(stuck)
		return nil, fmt.Errorf("the steps at %v depend on each other in a cycle", stuck)
	}
	return order, nil
}
