package build_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// memBuild holds one build in memory and applies the plans written to it
// as the store does: each conditioned on the build's and graph's versions,
// a retry also on its job's version and its having no retry yet, naming
// its new job its node's latest attempt and moving the graph's version on.
type memBuild struct {
	snap build.Snapshot
	// plans are the plans written, in order.
	plans []build.Plan
	// retried maps each retried job's ID to its retry's, and old holds
	// the retried jobs.
	retried map[string]string
	old     map[string]build.Job
}

func (m *memBuild) Snapshot(context.Context, string) (build.Snapshot, error) {
	s := m.snap
	s.Jobs = map[dag.ID][]build.Job{}
	for id, jobs := range m.snap.Jobs {
		s.Jobs[id] = slices.Clone(jobs)
	}
	return s, nil
}

func (m *memBuild) Job(_ context.Context, id string) (build.Job, error) {
	for _, jobs := range m.snap.Jobs {
		for _, j := range jobs {
			if j.ID == id {
				return j, nil
			}
		}
	}
	if j, ok := m.old[id]; ok {
		return j, nil
	}
	return build.Job{}, fmt.Errorf("job %s: %w", id, build.ErrNotFound)
}

func (m *memBuild) Write(_ context.Context, p build.Plan) error {
	if p.Build.Version != m.snap.Version || p.GraphVersion != m.snap.GraphVersion {
		return build.ErrStale
	}
	m.plans = append(m.plans, p)
	for _, r := range p.Retries {
		if _, ok := m.retried[r.Of.ID]; ok || m.snap.Jobs[r.Node][r.Index].Version != r.Of.Version {
			return build.ErrStale
		}
	}
	for _, c := range p.Jobs {
		for id, jobs := range m.snap.Jobs {
			for i, j := range jobs {
				if j.ID == c.ID {
					m.snap.Jobs[id][i].State, m.snap.Jobs[id][i].Version = c.To, j.Version.Next()
				}
			}
		}
	}
	for _, r := range p.Retries {
		if m.retried == nil {
			m.retried, m.old = map[string]string{}, map[string]build.Job{}
		}
		m.retried[r.Of.ID], m.old[r.Of.ID] = r.ID, r.Of
		used := slices.Clone(r.Of.AutoRetries)
		if r.Rule >= 0 {
			for len(used) <= r.Rule {
				used = append(used, 0)
			}
			used[r.Rule]++
		}
		m.snap.Jobs[r.Node][r.Index] = build.Job{
			ID: r.ID, BuildID: "B", StepID: r.Of.StepID, Attempt: r.Of.Attempt + 1, State: state.JobPending, Version: 1, AutoRetries: used,
		}
	}
	if len(p.Retries) > 0 {
		m.snap.GraphVersion++
	}
	m.snap.State, m.snap.Version = p.State, m.snap.Version.Next()
	return nil
}

// finish ends job id's latest attempt as an agent's finish or a
// server-decided outcome would.
func (m *memBuild) finish(id string, s state.JobState, exit string) {
	for n, jobs := range m.snap.Jobs {
		for i, j := range jobs {
			if j.ID == id {
				m.snap.Jobs[n][i].State, m.snap.Jobs[n][i].ExitStatus, m.snap.Jobs[n][i].Version = s, exit, j.Version.Next()
			}
		}
	}
}

// end ends job id's latest attempt as j describes.
func (m *memBuild) end(id string, j build.Job) {
	for n, jobs := range m.snap.Jobs {
		for i, cur := range jobs {
			if cur.ID == id {
				cur.State, cur.ExitStatus, cur.Signal, cur.SignalReason, cur.Version = j.State, j.ExitStatus, j.Signal, j.SignalReason, cur.Version.Next()
				m.snap.Jobs[n][i] = cur
			}
		}
	}
}

// job is the latest attempt whose ID is id.
func (m *memBuild) job(id string) build.Job {
	GinkgoHelper()
	for _, jobs := range m.snap.Jobs {
		for _, j := range jobs {
			if j.ID == id {
				return j
			}
		}
	}
	Fail("no job " + id)
	return build.Job{}
}

// latest is the latest attempt of step a's job.
func (m *memBuild) latest() build.Job {
	GinkgoHelper()
	return m.snap.Jobs[node(m.snap.Graph, "a").ID][0]
}

// retrying is a running build of yaml whose step a runs, with each
// step's retry attribute recorded as the store records it.
func retrying(yaml string) *memBuild {
	GinkgoHelper()
	s := snapshot(yaml, state.BuildRunning, map[string]build.Job{"a": {State: state.JobRunning, Attempt: 1, BuildID: "B", StepID: "sa"}})
	s.GraphVersion = 1
	p, err := pipeline.Parse(strings.NewReader(yaml))
	Expect(err).NotTo(HaveOccurred())
	s.Retry = map[dag.ID]*pipeline.Retry{}
	for _, st := range p.Steps {
		if st.Retry != nil {
			s.Retry[node(s.Graph, st.Key).ID] = st.Retry
		}
	}
	return &memBuild{snap: s}
}

// ids names new jobs a2, a3, and so on.
func ids() func() string {
	n := 1
	return func() string { n++; return fmt.Sprintf("a%d", n) }
}

var _ = Describe("Retrying a job automatically", Label(testsupport.Unit, testsupport.Req(21), testsupport.Req(1)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("creates a new attempt of a job its rule retries, the latest of its step, and releases it", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: 255\n          limit: 1\n")
		e := &build.Evaluator{Store: m, NewID: ids()}
		m.finish("a", state.JobFinished, "255")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())

		Expect(m.retried).To(Equal(map[string]string{"a": "a2"}))
		j := m.latest()
		Expect(j.ID).To(Equal("a2"))
		Expect(j.Attempt).To(Equal(uint64(2)), "BUILDKITE_RETRY_COUNT 1")
		Expect(j.State).To(Equal(state.JobRunnable))
		Expect(m.snap.State).To(Equal(state.BuildRunning), "the failure it supersedes doesn't fail the build")

		By("not retrying again once the rule's limit is reached")
		m.finish("a2", state.JobFinished, "255")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.latest().ID).To(Equal("a2"))
		Expect(m.snap.State).To(Equal(state.BuildFailed))
	})

	It("retries a lost job by an exit_status -1 rule, and not by an exit_status 1 rule", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: -1\n")
		m.finish("a", state.JobLost, "")
		Expect((&build.Evaluator{Store: m, NewID: ids()}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.latest().ID).To(Equal("a2"))

		m = retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: 1\n")
		m.finish("a", state.JobLost, "")
		Expect((&build.Evaluator{Store: m, NewID: ids()}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.latest().ID).To(Equal("a"))
		Expect(m.snap.State).To(Equal(state.BuildFailed))
	})

	It("retries at most twice under automatic: true", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic: true\n")
		e := &build.Evaluator{Store: m, NewID: ids()}
		for range 4 {
			m.finish(m.latest().ID, state.JobFinished, "1")
			Expect(e.Evaluate(ctx, "B")).To(Succeed())
		}
		Expect(m.latest().Attempt).To(Equal(uint64(3)))
		Expect(m.snap.State).To(Equal(state.BuildFailed))
	})

	It("never retries a passed job, even under a rule that names exit status 0", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: [0, 1]\n")
		m.finish("a", state.JobFinished, "0")
		Expect((&build.Evaluator{Store: m, NewID: ids()}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.retried).To(BeEmpty())
		Expect(m.snap.State).To(Equal(state.BuildPassed))
	})

	It("retries a job that timed out and that its termination grace ended under signal_reason: cancel", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: -1\n          signal_reason: cancel\n")
		m.end("a", build.Job{State: state.JobTimedOut, ExitStatus: "-1"})
		Expect((&build.Evaluator{Store: m, NewID: ids()}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.retried).To(HaveKey("a"))
	})

	It("never retries a canceled job, nor a job of a build being canceled", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - signal_reason: \"*\"\n")
		m.finish("a", state.JobCanceled, "-1")
		Expect((&build.Evaluator{Store: m, NewID: ids()}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.retried).To(BeEmpty())

		m = retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic: true\n")
		m.snap.State = state.BuildCanceling
		m.finish("a", state.JobFinished, "1")
		p, err := build.Decide(m.snap)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Retries).To(BeEmpty())
	})

	It("retries once when the same evaluation is run twice, as a redelivered record runs it (R20)", Label(testsupport.Req(20)), func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      automatic: true\n")
		m.finish("a", state.JobFinished, "1")
		stale, err := m.Snapshot(ctx, "B")
		Expect(err).NotTo(HaveOccurred())
		e := &build.Evaluator{Store: m, NewID: ids()}
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.retried).To(HaveLen(1))

		By("refusing a plan decided from the snapshot before the retry")
		p, err := build.Decide(stale)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Retries).To(HaveLen(1))
		p.Retries[0].ID = "a9"
		Expect(m.Write(ctx, p)).To(MatchError(build.ErrStale))
	})
})

var _ = Describe("Retrying a job by hand", Label(testsupport.Unit, testsupport.Req(1)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	retrier := func(m *memBuild) *build.Retrier { return &build.Retrier{Store: m, NewID: ids()} }

	It("makes a new attempt of a failed job, pending until the build's evaluation releases it, and only once", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n")
		m.finish("a", state.JobFinished, "1")
		id, err := retrier(m).Retry(ctx, "a", "flaky", "ivy", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(id).To(Equal("a2"))
		Expect(m.latest()).To(HaveField("State", state.JobPending))
		Expect((&build.Evaluator{Store: m}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.latest()).To(HaveField("State", state.JobRunnable))

		_, err = retrier(m).Retry(ctx, "a", "again", "ivy", nil)
		Expect(err).To(MatchError(build.ErrSuperseded))
	})

	It("returns a failing build to running when the retry replaces its only failure, and it passes once the retry does", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n")
		e := &build.Evaluator{Store: m}
		m.finish("b", state.JobFinished, "0")
		m.finish("a", state.JobFinished, "1")
		m.snap.State = state.BuildFailing
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildRunning))
		Expect(m.latest().State).To(Equal(state.JobRunnable))

		m.finish("a2", state.JobFinished, "0")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildPassed))
	})

	It("keeps a failing build failing when another job still fails", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n  - key: c\n    command: z\n")
		m.end("c", build.Job{State: state.JobRunning})
		m.finish("b", state.JobFinished, "1")
		m.finish("a", state.JobFinished, "1")
		m.snap.State = state.BuildFailing
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
		Expect((&build.Evaluator{Store: m}).Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildFailing))
		Expect(m.latest().State).To(Equal(state.JobRunnable))
	})

	It("refuses a job whose step sets manual.allowed: false, with the step's reason", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      manual:\n        allowed: false\n        reason: \"Deploys shouldn't be retried\"\n  - key: b\n    command: y\n")
		m.finish("a", state.JobFinished, "1")
		_, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).To(MatchError(build.ErrNotRetriable))
		Expect(err).To(MatchError(ContainSubstring("Deploys shouldn't be retried")))
	})

	It("refuses a passed job unless its step permits it on passed", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n    retry:\n      manual:\n        permit_on_passed: false\n  - key: b\n    command: y\n")
		m.finish("a", state.JobFinished, "0")
		_, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).To(MatchError(ContainSubstring("it passed")))

		m = retrying("steps:\n  - key: a\n    command: x\n    retry:\n      manual:\n        permit_on_passed: true\n  - key: b\n    command: y\n")
		m.finish("a", state.JobFinished, "0")
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
	})

	It("refuses a job that hasn't ended, and one of a build that is being canceled or ended canceled, skipped or not run", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n")
		_, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).To(MatchError(build.ErrNotRetriable))

		m.finish("a", state.JobCanceled, "-1")
		for _, s := range []state.BuildState{state.BuildCanceling, state.BuildCanceled, state.BuildSkipped, state.BuildNotRun} {
			m.snap.State = s
			_, err = retrier(m).Retry(ctx, "a", "", "ivy", nil)
			Expect(err).To(MatchError(build.ErrBuildEnded), "in a %s build", s)
			Expect(m.snap.State).To(Equal(s))
		}
	})

	It("reopens a failed build to running when a failed job is retried, and the build passes once the retry does", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n")
		e := &build.Evaluator{Store: m}
		m.finish("b", state.JobFinished, "0")
		m.finish("a", state.JobFinished, "1")
		m.snap.State, m.snap.BlockedState = state.BuildFailed, ""
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
		Expect(m.snap.State).To(Equal(state.BuildRunning), "the retry reopens the build")
		Expect(m.plans[len(m.plans)-1]).To(And(HaveField("Build.State", state.BuildFailed), HaveField("State", state.BuildRunning)))

		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildRunning))
		Expect(m.latest().State).To(Equal(state.JobRunnable))

		m.finish("a2", state.JobFinished, "0")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildPassed))
	})

	It("reopens the jobs a failed dependency skipped, so they run once the retry passes and the build passes with them", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - wait\n  - key: b\n    command: y\n  - key: c\n    command: z\n    depends_on: b\n")
		e := &build.Evaluator{Store: m}
		m.finish("a", state.JobFinished, "1")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect([]state.JobState{m.job("b").State, m.job("c").State}).To(Equal([]state.JobState{state.JobSkipped, state.JobSkipped}))
		Expect(m.snap.State).To(Equal(state.BuildFailed))

		id, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect([]state.JobState{m.job("b").State, m.job("c").State}).To(Equal([]state.JobState{state.JobPending, state.JobPending}))
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.job(id).State).To(Equal(state.JobRunnable))
		Expect([]state.JobState{m.job("b").State, m.job("c").State}).To(Equal([]state.JobState{state.JobWaiting, state.JobWaiting}))

		for _, j := range []string{id, "b", "c"} {
			if j != id {
				Expect(m.job(j).State).To(Equal(state.JobRunnable), "job %s", j)
			}
			m.finish(j, state.JobFinished, "0")
			Expect(e.Evaluate(ctx, "B")).To(Succeed())
		}
		Expect(m.snap.State).To(Equal(state.BuildPassed))
	})

	It("skips the reopened jobs again when the retry fails too", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n    depends_on: a\n")
		e := &build.Evaluator{Store: m}
		m.finish("a", state.JobFinished, "1")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		id, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		m.finish(id, state.JobFinished, "1")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.job("b").State).To(Equal(state.JobSkipped))
		Expect(m.snap.State).To(Equal(state.BuildFailed))
	})

	It("fails a reopened build again when its end canceled a block step beside the failure, until that job is retried too", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n  - block: ok\n    key: gate\n")
		m.snap.Graph.Nodes[node(m.snap.Graph, "gate").ID].Deps = nil
		e := &build.Evaluator{Store: m}
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.job("gate").State).To(Equal(state.JobBlocked))
		m.finish("a", state.JobFinished, "1")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildFailed))
		Expect(m.job("gate").State).To(Equal(state.JobCanceled))

		id, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		m.finish(id, state.JobFinished, "0")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildFailed), "the canceled block step still fails it")
	})

	It("decides a reopened build failed again when the retry fails too", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n")
		e := &build.Evaluator{Store: m}
		m.finish("a", state.JobFinished, "1")
		m.snap.State = state.BuildFailed
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		m.finish("a2", state.JobFinished, "1")
		Expect(e.Evaluate(ctx, "B")).To(Succeed())
		Expect(m.snap.State).To(Equal(state.BuildFailed))
	})

	// Buildkite returns an ended build to a state that isn't terminal when
	// one of its jobs is retried (pipelines/configure/defining_steps.md
	// "Build timestamps"), and retries a passed job only under
	// permit_on_passed (pipelines/configure/retry.md "Manual retry
	// attributes"), so a passed build runs again only for such a job.
	It("refuses a passed build's passed job unless its step permits it on passed, leaving the build passed, and otherwise reopens the build", func(ctx SpecContext) {
		for _, permit := range []bool{false, true} {
			m := retrying(fmt.Sprintf("steps:\n  - key: a\n    command: x\n    retry:\n      manual:\n        permit_on_passed: %t\n", permit))
			m.finish("a", state.JobFinished, "0")
			m.snap.State = state.BuildPassed
			id, err := retrier(m).Retry(ctx, "a", "", "ivy", nil)
			if !permit {
				Expect(err).To(MatchError(build.ErrNotRetriable))
				Expect(m.snap.State).To(Equal(state.BuildPassed))
				continue
			}
			Expect(err).NotTo(HaveOccurred())
			Expect(m.snap.State).To(Equal(state.BuildRunning))
			e := &build.Evaluator{Store: m}
			Expect(e.Evaluate(ctx, "B")).To(Succeed())
			m.finish(id, state.JobFinished, "0")
			Expect(e.Evaluate(ctx, "B")).To(Succeed())
			Expect(m.snap.State).To(Equal(state.BuildPassed))
		}
	})

	It("refuses any job of a build past its lifetime, counted from its creation", func(ctx SpecContext) {
		created := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		m := retrying("steps:\n  - key: a\n    command: x\n")
		m.finish("a", state.JobFinished, "1")
		m.snap.State, m.snap.CreatedAt = state.BuildFailed, created
		r := retrier(m)
		r.Lifetime, r.Now = time.Hour, func() time.Time { return created.Add(time.Hour) }
		_, err := r.Retry(ctx, "a", "", "ivy", nil)
		Expect(err).To(MatchError(build.ErrLifetimeReached))
		Expect(err).To(MatchError(build.ErrBuildEnded))
		Expect(m.snap.State).To(Equal(state.BuildFailed))

		m.snap.State = state.BuildFailing
		_, err = r.Retry(ctx, "a", "", "ivy", nil)
		Expect(err).To(MatchError(build.ErrLifetimeReached), "a live build too")
		m.snap.State = state.BuildFailed

		r.Now = func() time.Time { return created.Add(59 * time.Minute) }
		Expect(r.Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
		Expect(m.plans[len(m.plans)-1].CreatedAt).To(Equal(created), "the plan arms the lifetime from the build's creation")
	})

	It("checks no lifetime when the deployment configures none", func(ctx SpecContext) {
		m := retrying("steps:\n  - key: a\n    command: x\n")
		m.finish("a", state.JobFinished, "1")
		m.snap.State, m.snap.CreatedAt = state.BuildFailed, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		Expect(retrier(m).Retry(ctx, "a", "", "ivy", nil)).To(Equal("a2"))
	})
})
