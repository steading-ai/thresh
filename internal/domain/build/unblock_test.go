package build_test

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func graphOf(yaml string) *dag.Graph {
	GinkgoHelper()
	p, err := pipeline.Parse(strings.NewReader(yaml))
	Expect(err).NotTo(HaveOccurred())
	Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
	g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
	Expect(err).NotTo(HaveOccurred())
	return g
}

func node(g *dag.Graph, key string) dag.Node {
	GinkgoHelper()
	for _, n := range g.Nodes {
		if n.Key == key {
			return n
		}
	}
	Fail("no step has key " + key)
	return dag.Node{}
}

var blocked = state.Versioned[state.JobState]{State: state.JobBlocked, Version: 3}

// release is block_step.md's text and select field examples together.
const release = `
steps:
  - block: Request Release
    key: release
    fields:
      - text: Code Name
        key: release-name
        hint: "What's the code name for this release?"
        format: "[a-zA-Z ]+"
      - text: Notes
        key: notes
        required: false
        default: "Release #"
      - select: Regions
        key: deploy-regions
        required: true
        multiple: true
        default: [na, eur]
        options:
          - {label: North America, value: na}
          - {label: Europe, value: eur}
          - {label: Asia, value: asia}
      - select: Stream
        key: release-stream
        required: false
        options:
          - {label: Beta, value: beta}
          - {label: Stable, value: stable}
`

var _ = Describe("Unblock", Label(testsupport.Unit, testsupport.Req(30)), func() {
	It("unblocks a blocked job, and returns the meta-data its fields set, defaults included", func() {
		n := node(graphOf(release), "release")
		res, err := build.Unblock(state.BuildBlocked, blocked, n, map[string]string{"release-name": "Flying Dolphin", "release-stream": "beta"})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Job).To(Equal(state.Versioned[state.JobState]{State: state.JobUnblocked, Version: 4}))
		Expect(res.Effects).NotTo(BeEmpty())
		Expect(res.MetaData).To(Equal(map[string]string{
			"release-name":   "Flying Dolphin",
			"notes":          "Release #",
			"deploy-regions": "na\neur",
			"release-stream": "beta",
		}))
	})

	It("refuses a missing required field, naming it, and leaves the job blocked", func() {
		n := node(graphOf(release), "release")
		_, err := build.Unblock(state.BuildBlocked, blocked, n, map[string]string{"deploy-regions": "asia"})
		var fe build.FieldErrors
		Expect(err).To(BeAssignableToTypeOf(fe))
		Expect(err).To(MatchError(ContainSubstring("release-name is required")))
	})

	It("refuses a value its format doesn't match in whole, an option no select has, a second option where one is allowed, and an unknown field", func() {
		n := node(graphOf(release), "release")
		_, err := build.Unblock(state.BuildBlocked, blocked, n, map[string]string{
			"release-name":   "Dolphin 2",
			"deploy-regions": "na\nmars",
			"release-stream": "beta\nstable",
			"colour":         "blue",
		})
		Expect(err).To(MatchError(And(
			ContainSubstring("release-name doesn't match the format [a-zA-Z ]+"),
			ContainSubstring(`deploy-regions has "mars"`),
			ContainSubstring("release-stream takes one option, not 2"),
			ContainSubstring("colour isn't one of the step's fields"),
		)))
	})

	It("normalizes a text field's line endings (block_step.md, Line endings)", func() {
		n := node(graphOf(`steps: [{block: b, key: b, fields: [{text: Notes, key: notes}]}]`), "b")
		res, err := build.Unblock(state.BuildRunning, blocked, n, map[string]string{"notes": "one\r\ntwo"})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.MetaData).To(HaveKeyWithValue("notes", "one\ntwo"))
	})

	It("never unblocks a block step after a failure: the rules stop it, and an unblock is refused", func() {
		g := graphOf(`steps: [{command: exit 1, key: a}, {block: Deploy, key: gate}]`)
		e, err := dag.Evaluate(g, dag.States{node(g, "a").ID: {dag.Failed}})
		Expect(err).NotTo(HaveOccurred())
		gate := node(g, "gate")
		Expect(e.Decisions).To(HaveKeyWithValue(gate.ID, dag.DependencyFailed))
		job, _ := state.Job.Create()
		job, _, err = state.Job.Apply(job, e.Decisions[gate.ID].Event())
		Expect(err).NotTo(HaveOccurred())
		Expect(job.State).To(Equal(state.JobSkipped))

		_, err = build.Unblock(state.BuildFailing, job, gate, nil)
		Expect(err).To(MatchError(build.ErrNotBlocked))
	})

	It("refuses a job whose build has ended or is being canceled", func() {
		n := node(graphOf(`steps: [{block: b, key: b}]`), "b")
		for _, b := range []state.BuildState{state.BuildFailed, state.BuildCanceling, state.BuildCanceled, state.BuildPassed} {
			_, err := build.Unblock(b, blocked, n, nil)
			Expect(err).To(MatchError(build.ErrBuildEnded), string(b))
		}
	})
})
