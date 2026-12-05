package dag

import (
	"encoding/json"
	"fmt"
	"slices"
)

// Insert returns a copy of g with steps inserted as a pipeline upload from
// the step at node after inserts them (pipelines/configure/dynamic_pipelines.md):
// after that step's top-level step, a group's when it is in one, and the
// steps its earlier uploads inserted, and before the steps that follow
// them. The steps chain as they would at
// that place in the pipeline: those before the upload's first wait or
// block step follow the wait or block step before the uploading step,
// and the next wait or block step after it also waits for the uploaded
// steps. A step after the uploading step that is already released keeps
// its dependencies.
//
// When remove is not nil, each top-level step after the uploading step
// that remove reports, before the upload, is marked Removed, as an upload
// with replace does to the steps that haven't started.
//
// The new nodes take the IDs after g's, numbered as New numbers them, and
// Insert returns them in that order. omitted and the errors are New's: a
// step key the build already has is refused, and so is a cycle.
func Insert(g *Graph, after ID, steps []Step, omitted map[string]bool, remove func(ID) bool) (*Graph, []ID, error) {
	if int(after) < 0 || int(after) >= len(g.Nodes) {
		return nil, nil, fmt.Errorf("node %d isn't in a graph of %d", after, len(g.Nodes))
	}
	c, err := clone(g)
	if err != nil {
		return nil, nil, err
	}
	anchor := after
	for c.Nodes[anchor].Group != None {
		anchor = c.Nodes[anchor].Group
	}
	order := c.TopLevel()
	pos := slices.Index(order, anchor)
	if pos < 0 {
		return nil, nil, fmt.Errorf("node %d isn't among the graph's top-level steps", anchor)
	}
	if remove != nil {
		kept := order[: pos+1 : pos+1]
		for _, id := range order[pos+1:] {
			if remove(id) {
				c.markRemoved(id)
				continue
			}
			kept = append(kept, id)
		}
		order = kept
	}
	for pos+1 < len(order) && c.follows(order[pos+1], anchor) {
		pos++
	}
	b := builder{g: c, keys: map[string]ID{}}
	for _, n := range c.Nodes {
		if n.Key != "" && !n.Removed {
			b.keys[n.Key] = n.ID
		}
	}
	first := ID(len(c.Nodes))
	b.number(steps, None)
	if b.err != nil {
		return nil, nil, b.err
	}
	barrier := None
	start := 0
	for i := pos; i >= 0; i-- {
		if k := c.Nodes[order[i]].Kind; k == Wait || k == Block {
			barrier, start = order[i], i+1
			break
		}
	}
	var since []ID
	for _, id := range order[start : pos+1] {
		if k := c.Nodes[id].Kind; k != Input && k != Wait && k != Block {
			since = append(since, id)
		}
	}
	top := b.top(steps, first)
	last, lastSince := b.chain(steps, top, nil, omitted, barrier, since)
	if b.err != nil {
		return nil, nil, b.err
	}
	for _, id := range order[pos+1:] {
		n := &c.Nodes[id]
		if n.Kind != Wait && n.Kind != Block {
			continue
		}
		allow := false
		for _, e := range n.Deps {
			if e.Implicit {
				allow = e.AllowFailure
				break
			}
		}
		if last != barrier {
			n.Deps = append(n.Deps, Edge{To: last, AllowFailure: allow, Implicit: true})
		}
		for _, to := range lastSince {
			if to >= first {
				n.Deps = append(n.Deps, Edge{To: to, AllowFailure: allow, Implicit: true})
			}
		}
		break
	}
	c.Order = slices.Concat(order[:pos+1], top, order[pos+1:])
	if c.Inserted == nil {
		c.Inserted = map[ID]ID{}
	}
	for _, id := range top {
		c.Inserted[id] = anchor
	}
	if _, err := c.sort(); err != nil {
		return nil, nil, err
	}
	ids := make([]ID, 0, len(c.Nodes)-int(first))
	for id := first; int(id) < len(c.Nodes); id++ {
		ids = append(ids, id)
	}
	return c, ids, nil
}

// follows reports whether an upload from anchor, or from a step an upload
// from it inserted, inserted id.
func (g *Graph) follows(id, anchor ID) bool {
	for {
		from, ok := g.Inserted[id]
		if !ok {
			return false
		}
		if from == anchor {
			return true
		}
		id = from
	}
}

// markRemoved marks id Removed, with a group's steps.
func (g *Graph) markRemoved(id ID) {
	g.Nodes[id].Removed = true
	for _, m := range g.Nodes[id].Members {
		g.markRemoved(m)
	}
}

// clone deep-copies g.
func clone(g *Graph) (*Graph, error) {
	raw, err := json.Marshal(g)
	if err != nil {
		return nil, err
	}
	var c Graph
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}
