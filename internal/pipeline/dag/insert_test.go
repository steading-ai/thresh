package dag_test

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// insert uploads yaml into g from the step keyed a, removing the steps
// keyed in remove.
func insert(g *dag.Graph, yaml string, remove ...string) (*dag.Graph, error) {
	GinkgoHelper()
	p, err := pipeline.Parse(strings.NewReader(yaml))
	Expect(err).NotTo(HaveOccurred())
	var rm func(dag.ID) bool
	if len(remove) > 0 {
		rm = func(n dag.ID) bool {
			for _, k := range remove {
				if g.Nodes[n].Key == k {
					return true
				}
			}
			return false
		}
	}
	out, _, err := pipeline.Insert(g, id(g, "a"), p, func(*pipeline.Step) bool { return true }, rm)
	return out, err
}

// order returns the keys of g's top-level steps in pipeline order, or a
// step's kind when it has no key.
func order(g *dag.Graph) []string {
	var out []string
	for _, n := range g.TopLevel() {
		out = append(out, cmpKey(g.Nodes[n]))
	}
	return out
}

func cmpKey(n dag.Node) string {
	if n.Key != "" {
		return n.Key
	}
	return string(n.Kind)
}

// depKeys returns the keys, or kinds, of the steps key depends on.
func depKeys(g *dag.Graph, key string) []string {
	GinkgoHelper()
	var out []string
	for _, e := range g.Nodes[id(g, key)].Deps {
		out = append(out, cmpKey(g.Nodes[e.To]))
	}
	return out
}

var _ = Describe("Inserting an upload", Label(testsupport.Unit, testsupport.Req(8), testsupport.Op("pipeline.upload")), func() {
	It("leaves the graph it is given and its nodes' IDs as they were", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n  - wait\n  - {key: c, command: c}\n")
		before := len(g.Nodes)
		out, err := insert(g, "steps:\n  - {key: x, command: x}\n")
		Expect(err).NotTo(HaveOccurred())
		Expect(g.Nodes).To(HaveLen(before))
		Expect(g.Order).To(BeEmpty())
		Expect(id(out, "a")).To(Equal(id(g, "a")))
		Expect(id(out, "c")).To(Equal(id(g, "c")))
		Expect(id(out, "x")).To(Equal(dag.ID(before)))
		Expect(order(out)).To(Equal([]string{"a", "x", "wait", "c"}))
		Expect(depKeys(out, "x")).To(BeEmpty(), "no wait precedes a")
	})

	It("inserts an upload from a step in a group after the group", func() {
		g := graphOf("steps:\n  - group: G\n    key: g\n    steps:\n      - {key: a, command: a}\n  - wait\n  - {key: c, command: c}\n")
		out, err := insert(g, "steps:\n  - {key: x, command: x}\n")
		Expect(err).NotTo(HaveOccurred())
		Expect(order(out)).To(Equal([]string{"g", "x", "wait", "c"}))
		Expect(out.Nodes[id(out, "x")].Group).To(Equal(dag.None))
		w := out.TopLevel()[2]
		var waited []string
		for _, e := range out.Nodes[w].Deps {
			waited = append(waited, cmpKey(out.Nodes[e.To]))
		}
		Expect(waited).To(ContainElements("g", "x"))
	})

	It("chains an input step as the pipeline does, depending on nothing it doesn't name", func() {
		g := graphOf("steps:\n  - {key: p, command: p}\n  - wait\n  - {key: a, command: a}\n")
		out, err := insert(g, "steps:\n  - {key: i, input: Details}\n  - {key: x, command: x}\n")
		Expect(err).NotTo(HaveOccurred())
		Expect(depKeys(out, "i")).To(BeEmpty())
		Expect(depKeys(out, "x")).To(Equal([]string{"wait"}))
	})

	It("refuses a key the build has, and a cycle", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n")
		_, err := insert(g, "steps:\n  - {key: a, command: again}\n")
		Expect(err).To(MatchError(ContainSubstring(`key "a" is already a step's`)))
		_, err = insert(g, "steps:\n  - {key: x, command: x, depends_on: y}\n  - {key: y, command: y, depends_on: x}\n")
		Expect(err).To(MatchError(ContainSubstring("cycle")))
	})

	It("frees a removed step's key, and leaves a removed step out of the build's state", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n  - wait\n  - {key: b, command: b}\n")
		out, err := insert(g, "steps:\n  - {key: b, command: new b}\n", "b")
		Expect(err).NotTo(HaveOccurred(), "the removed b's key is free")
		Expect(order(out)).To(Equal([]string{"a", "b", "wait"}), "the new b goes before the wait, which wasn't removed")
		old := id(g, "b")
		Expect(out.Nodes[old].Removed).To(BeTrue())

		e, err := dag.Evaluate(out, dag.States{id(g, "a"): {dag.Passed}, old: {dag.Pending}, id(out, "b"): {dag.Passed}})
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Decisions).NotTo(HaveKey(old))
		bs, err := e.Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildPassed), "the removed step's pending job doesn't hold the build")
	})

	It("doesn't count a removed step's canceled jobs as failing the build", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n  - {key: b, command: b}\n  - {key: c, command: c, cancel_on_build_failing: true}\n")
		b := id(g, "b")
		g.Nodes[b].Removed = true
		e, err := dag.Evaluate(g, dag.States{id(g, "a"): {dag.Active}, b: {dag.Canceled}, id(g, "c"): {dag.Pending}})
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Cancel).To(BeEmpty())
	})

	It("keeps a removed step whose job started before the removal landed", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n  - wait\n  - {key: b, command: b}\n  - {key: c, command: c, depends_on: b}\n")
		b := id(g, "b")
		g.Nodes[b].Removed = true
		e, err := dag.Evaluate(g, dag.States{id(g, "a"): {dag.Passed}, b: {dag.Active}})
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Dropped).To(BeEmpty())
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Defer), "c waits for b, which is running")
		bs, err := e.Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildRunning))
	})

	It("counts a removed step as passed for a step that depends on it", func() {
		g := graphOf("steps:\n  - {key: a, command: a}\n  - {key: b, command: b}\n  - {key: c, command: c, depends_on: b}\n")
		g.Nodes[id(g, "b")].Removed = true
		e, err := dag.Evaluate(g, dag.States{id(g, "a"): {dag.Active}})
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Ready))
	})
})
