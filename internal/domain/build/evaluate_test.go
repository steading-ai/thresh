package build_test

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// snapshot builds a snapshot of a running build of yaml, with one job per
// node with jobs, named after the node's key, in the state jobs gives it
// or pending.
func snapshot(yaml string, buildState state.BuildState, jobs map[string]build.Job) build.Snapshot {
	GinkgoHelper()
	g := graphOf(yaml)
	s := build.Snapshot{BuildID: "B", State: buildState, Version: 3, Graph: g, Jobs: map[dag.ID][]build.Job{}, Limited: map[dag.ID]bool{}}
	for _, n := range g.Nodes {
		if !n.Kind.HasJobs() {
			continue
		}
		j, ok := jobs[n.Key]
		if !ok {
			j = build.Job{State: state.JobPending}
		}
		j.ID = n.Key
		if j.Version == 0 {
			j.Version = 1
		}
		s.Jobs[n.ID] = []build.Job{j}
	}
	return s
}

// moves returns each planned job's ID and the state it moves to.
func moves(p build.Plan) map[string]state.JobState {
	m := map[string]state.JobState{}
	for _, c := range p.Jobs {
		m[c.ID] = c.To
	}
	return m
}

const chain = `
steps:
  - {key: a, command: "true"}
  - wait
  - {key: b, command: "true"}
`

var _ = Describe("Deciding a build", Label(testsupport.Unit, testsupport.Req(17), testsupport.Req(30), testsupport.Op("job.finish")), func() {
	It("releases the step after a wait once the step before it passes, and keeps the build running", func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "0"},
			"b": {State: state.JobWaiting},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{"b": state.JobRunnable}))
		Expect(p.Jobs[0].From).To(Equal(state.Versioned[state.JobState]{State: state.JobWaiting, Version: 1}))
		Expect(p.Jobs[0].BecameReady).To(BeTrue())
		Expect(p.State).To(Equal(state.BuildRunning))
	})

	It("limits a ready job whose step has a concurrency group instead of releasing it", func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "0"},
			"b": {State: state.JobWaiting},
		})
		s.Limited[node(s.Graph, "b").ID] = true
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{"b": state.JobLimiting}))
	})

	It("holds a ready job that no queue matches in waiting, and moves nothing once it waits", Label(testsupport.Req(14)), func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobPending, Unplaced: true},
			"b": {State: state.JobPending},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{"a": state.JobWaiting, "b": state.JobWaiting}))
		Expect(p.Jobs).To(HaveEach(HaveField("BecameReady", BeFalse())))

		s = snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobWaiting, Unplaced: true},
			"b": {State: state.JobWaiting},
		})
		p, err = build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Empty()).To(BeTrue(), "the build keeps running and nothing moves")
	})

	It("releases a waiting job once it is placed", Label(testsupport.Req(14)), func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{"a": {State: state.JobWaiting}, "b": {State: state.JobWaiting}})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{"a": state.JobRunnable}))
	})

	It("counts a soft-failed exit the job's soft_fail allows as passed", func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "3", SoftFail: &pipeline.SoftFail{ExitStatuses: []pipeline.ExitStatus{{Codes: []int{3}}}}},
			"b": {State: state.JobWaiting},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{"b": state.JobRunnable}))
	})

	It("stops every step downstream of a failure and cancels cancel_on_build_failing jobs in one plan", func() {
		s := snapshot(`
steps:
  - {key: a, command: "false"}
  - {key: slow, command: "sleep 60", cancel_on_build_failing: true}
  - {key: b, command: "true", depends_on: a}
  - {key: c, command: "true", depends_on: b}
`, state.BuildRunning, map[string]build.Job{
			"a":    {State: state.JobFinished, ExitStatus: "1"},
			"slow": {State: state.JobRunning},
			"b":    {State: state.JobWaiting},
			"c":    {State: state.JobPending},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(moves(p)).To(Equal(map[string]state.JobState{
			"slow": state.JobCanceling,
			"b":    state.JobSkipped,
			"c":    state.JobSkipped,
		}))
		Expect(p.State).To(Equal(state.BuildFailing))
	})

	It("cancels the blocked jobs, and those waiting behind them, of a build that ends failed", func() {
		s := snapshot(`
steps:
  - {key: a, command: "false"}
  - {key: gate, block: "Release?"}
  - {key: after, command: "true"}
`, state.BuildRunning, map[string]build.Job{
			"a":     {State: state.JobFinished, ExitStatus: "1"},
			"gate":  {State: state.JobBlocked},
			"after": {State: state.JobWaiting},
		})
		s.Graph.Nodes[node(s.Graph, "gate").ID].Deps = nil
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.State).To(Equal(state.BuildFailed))
		Expect(moves(p)).To(Equal(map[string]state.JobState{"gate": state.JobCanceled, "after": state.JobCanceled}))
	})

	It("writes a blocked build's new blocked_state when nothing else changes", func() {
		s := snapshot(`
steps:
  - {key: risky, block: "Risky?", blocked_state: failed}
  - {key: safe, block: "Safe?"}
`, state.BuildBlocked, map[string]build.Job{
			"risky": {State: state.JobUnblocked},
			"safe":  {State: state.JobBlocked},
		})
		s.BlockedState = "failed"
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Jobs).To(BeEmpty())
		Expect(p.State).To(Equal(state.BuildBlocked))
		Expect(p.BlockedState).To(Equal("passed"))
		Expect(p.Empty()).To(BeFalse())
	})

	It("only settles a canceling build, once its jobs have ended", func() {
		s := snapshot(chain, state.BuildCanceling, map[string]build.Job{
			"a": {State: state.JobCanceled},
			"b": {State: state.JobCanceled},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Jobs).To(BeEmpty())
		Expect(p.State).To(Equal(state.BuildCanceled))
	})

	It("leaves an ended build as it is", func() {
		s := snapshot(chain, state.BuildPassed, map[string]build.Job{"a": {State: state.JobFinished, ExitStatus: "0"}})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Empty()).To(BeTrue())
	})

	DescribeTable("starts a scheduled build once a job has begun its command, as Buildkite's started_at", func(a, b state.JobState, want state.BuildState) {
		s := snapshot(chain, state.BuildScheduled, map[string]build.Job{
			"a": {State: a, ExitStatus: "0"},
			"b": {State: b, ExitStatus: "0"},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.State).To(Equal(want))
	},
		Entry("not while its job waits for an environment", state.JobProvisioning, state.JobWaiting, state.BuildScheduled),
		Entry("not once an agent acquired it", state.JobAcquired, state.JobWaiting, state.BuildScheduled),
		Entry("once it runs", state.JobRunning, state.JobWaiting, state.BuildRunning),
		Entry("once it finished, between evaluations", state.JobFinished, state.JobWaiting, state.BuildRunning),
		Entry("or straight to passed once every job has", state.JobFinished, state.JobFinished, state.BuildPassed),
		Entry("once it is timing out", state.JobTimingOut, state.JobWaiting, state.BuildRunning),
		Entry("once a trigger step's job creates its child", state.JobTriggering, state.JobWaiting, state.BuildRunning),
	)

	It("moves a scheduled build with a job running and another failed to failing", func() {
		s := snapshot("steps:\n  - {key: a, command: x}\n  - {key: b, command: y}\n", state.BuildScheduled, map[string]build.Job{
			"a": {State: state.JobRunning},
			"b": {State: state.JobFinished, ExitStatus: "1"},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.State).To(Equal(state.BuildFailing))
	})

	It("plans nothing for a build already as the rules leave it", func() {
		s := snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "0"},
			"b": {State: state.JobRunning},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Empty()).To(BeTrue())
	})

	It("passes a failing build whose jobs show no failure once they have all ended, as when a retry replaced its failure", func() {
		s := snapshot(chain, state.BuildFailing, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "0"},
			"b": {State: state.JobFinished, ExitStatus: "0"},
		})
		p, err := build.Decide(s)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.State).To(Equal(state.BuildPassed))
	})
})

// racingStore serves a snapshot and refuses the first writes as stale.
type racingStore struct {
	snap   build.Snapshot
	stale  int
	writes []build.Plan
}

func (r *racingStore) Snapshot(context.Context, string) (build.Snapshot, error) { return r.snap, nil }

func (r *racingStore) Write(_ context.Context, p build.Plan) error {
	if r.stale > 0 {
		r.stale--
		return build.ErrStale
	}
	r.writes = append(r.writes, p)
	return nil
}

var _ = Describe("Re-evaluating a build when a job ends or is placed", Label(testsupport.Unit, testsupport.Req(20), testsupport.Op("job.finish")), func() {
	running := func() build.Snapshot {
		return snapshot(chain, state.BuildRunning, map[string]build.Job{
			"a": {State: state.JobFinished, ExitStatus: "0"},
			"b": {State: state.JobWaiting},
		})
	}

	It("reads and decides again after losing a race", func(ctx SpecContext) {
		st := &racingStore{snap: running(), stale: 2}
		Expect((&build.Evaluator{Store: st}).Evaluate(ctx, "B")).To(Succeed())
		Expect(st.writes).To(HaveLen(1))
	})

	It("gives up after its attempts", func(ctx SpecContext) {
		st := &racingStore{snap: running(), stale: 5}
		err := (&build.Evaluator{Store: st, Attempts: 3}).Evaluate(ctx, "B")
		Expect(errors.Is(err, build.ErrStale)).To(BeTrue())
	})

	It("writes nothing when the rules change nothing", func(ctx SpecContext) {
		s := running()
		s.Jobs[node(s.Graph, "b").ID][0].State = state.JobRunning
		st := &racingStore{snap: s}
		Expect((&build.Evaluator{Store: st}).Evaluate(ctx, "B")).To(Succeed())
		Expect(st.writes).To(BeEmpty())
	})
})
