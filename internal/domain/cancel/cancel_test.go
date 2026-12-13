package cancel_test

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// builds is one build in memory: Write applies a plan whose versions
// match and records it, and the first stale writes fail as another
// writer's would.
type builds struct {
	snap   build.Snapshot
	plans  []build.Plan
	stale  int
	moveOn func(*build.Snapshot)
}

func (b *builds) Snapshot(_ context.Context, id string) (build.Snapshot, error) {
	if id != b.snap.BuildID {
		return build.Snapshot{}, build.ErrNotFound
	}
	s := b.snap
	s.Jobs = map[dag.ID][]build.Job{}
	for k, v := range b.snap.Jobs {
		s.Jobs[k] = append([]build.Job(nil), v...)
	}
	return s, nil
}

func (b *builds) Job(_ context.Context, id string) (build.Job, error) {
	for _, jobs := range b.snap.Jobs {
		for _, j := range jobs {
			if j.ID == id {
				return j, nil
			}
		}
	}
	return build.Job{}, fmt.Errorf("job %s: %w", id, build.ErrNotFound)
}

func (b *builds) Write(_ context.Context, p build.Plan) error {
	if b.stale > 0 {
		b.stale--
		b.moveOn(&b.snap)
		return build.ErrStale
	}
	Expect(p.Build.Version).To(Equal(b.snap.Version))
	b.plans = append(b.plans, p)
	b.snap.State, b.snap.Version = p.State, b.snap.Version.Next()
	for _, c := range p.Jobs {
		for id, jobs := range b.snap.Jobs {
			for i, j := range jobs {
				if j.ID == c.ID {
					Expect(c.From.Version).To(Equal(j.Version))
					b.snap.Jobs[id][i].State, b.snap.Jobs[id][i].Version = c.To, j.Version.Next()
				}
			}
		}
	}
	return nil
}

// changes renders a plan's job transitions as "id: from -> to".
func changes(p build.Plan) []string {
	var out []string
	for _, c := range p.Jobs {
		out = append(out, fmt.Sprintf("%s: %s -> %s", c.ID, c.From.State, c.To))
	}
	return out
}

var _ = Describe("Canceling", Label(testsupport.Unit, testsupport.Req(22)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	by := build.Cancel{Reason: "superseded", Actor: "ivy"}
	var (
		b *builds
		s *cancel.Service
	)

	// One job in each state a cancel treats differently, across two
	// steps.
	BeforeEach(func() {
		job := func(id, step string, st state.JobState) build.Job {
			return build.Job{ID: id, BuildID: "B", StepID: step, State: st, Version: 3}
		}
		b = &builds{snap: build.Snapshot{
			BuildID: "B", State: state.BuildRunning, Version: 7, GraphVersion: 1,
			Jobs: map[dag.ID][]build.Job{
				0: {job("pending", "s1", state.JobPending), job("runnable", "s1", state.JobRunnable), job("provisioning", "s1", state.JobProvisioning)},
				1: {job("running", "s2", state.JobRunning), job("finished", "s2", state.JobFinished), job("canceling", "s2", state.JobCanceling), job("blocked", "s2", state.JobBlocked)},
			},
		}}
		s = &cancel.Service{Store: b}
	})

	It("ends a job no agent holds at once, recording who and why", func(ctx SpecContext) {
		Expect(s.CancelJob(ctx, "provisioning", by)).To(Succeed())
		Expect(b.plans).To(HaveLen(1))
		Expect(changes(b.plans[0])).To(Equal([]string{"provisioning: provisioning -> canceled"}))
		Expect(b.plans[0].Cancel).To(Equal(&by))
		Expect(b.plans[0].State).To(Equal(state.BuildRunning), "the build's own evaluation decides what the job's end means for it")
	})

	It("moves a job an agent holds to canceling, which the agent reads from job.state", func(ctx SpecContext) {
		Expect(s.CancelJob(ctx, "running", by)).To(Succeed())
		Expect(changes(b.plans[0])).To(Equal([]string{"running: running -> canceling"}))
	})

	It("succeeds without writing for a job that has ended or is already being stopped", func(ctx SpecContext) {
		Expect(s.CancelJob(ctx, "finished", by)).To(Succeed())
		Expect(s.CancelJob(ctx, "canceling", by)).To(Succeed())
		Expect(b.plans).To(BeEmpty())
	})

	It("refuses a job that doesn't exist", func(ctx SpecContext) {
		Expect(s.CancelJob(ctx, "nope", by)).To(MatchError(build.ErrNotFound))
	})

	It("cancels only the step's jobs that haven't ended", func(ctx SpecContext) {
		Expect(s.CancelStep(ctx, "B", "s2", by)).To(Succeed())
		Expect(changes(b.plans[0])).To(ConsistOf("running: running -> canceling", "blocked: blocked -> canceled"))
	})

	It("moves a live build to canceling and leaves its jobs to its CancelJobs effect", func(ctx SpecContext) {
		Expect(s.CancelBuild(ctx, "B", by, nil)).To(Succeed())
		Expect(b.plans).To(HaveLen(1))
		Expect(b.plans[0].State).To(Equal(state.BuildCanceling))
		Expect(b.plans[0].Jobs).To(BeEmpty())
		Expect(b.plans[0].Cancel).To(Equal(&by))

		By("its effect cancelling every job that hasn't ended")
		Expect(s.CancelJobs(ctx, "B", by)).To(Succeed())
		Expect(changes(b.plans[1])).To(ConsistOf(
			"pending: pending -> canceled", "runnable: runnable -> canceled", "provisioning: provisioning -> canceled",
			"running: running -> canceling", "blocked: blocked -> canceled",
		))
		Expect(b.plans[1].State).To(Equal(state.BuildCanceling))
		Expect(b.plans[1].Cancel).To(Equal(&by), "the build's cancellation, recorded on each job")

		By("changing nothing when the effect runs again, or the build is canceled again")
		Expect(s.CancelJobs(ctx, "B", by)).To(Succeed())
		Expect(s.CancelBuild(ctx, "B", by, nil)).To(Succeed())
		Expect(b.plans).To(HaveLen(2))
	})

	It("cancels a build still being created outright, with its jobs", func(ctx SpecContext) {
		b.snap.State = state.BuildCreating
		Expect(s.CancelBuild(ctx, "B", by, nil)).To(Succeed())
		Expect(b.plans[0].State).To(Equal(state.BuildCanceled))
		Expect(b.plans[0].Jobs).To(HaveLen(5))
	})

	It("leaves an ended build, and the jobs of a build that isn't canceling, as they are", func(ctx SpecContext) {
		Expect(s.CancelJobs(ctx, "B", by)).To(Succeed())
		b.snap.State = state.BuildPassed
		Expect(s.CancelBuild(ctx, "B", by, nil)).To(Succeed())
		Expect(b.plans).To(BeEmpty())
	})

	It("moves a live build past its lifetime to canceling, recording why, and leaves one the lifetime doesn't apply to", Label(testsupport.Req(23)), func(ctx SpecContext) {
		Expect(s.Expire(ctx, "B")).To(Succeed())
		Expect(b.plans).To(HaveLen(1))
		Expect(b.plans[0].State).To(Equal(state.BuildCanceling))
		Expect(b.plans[0].Jobs).To(BeEmpty(), "its CancelJobs effect cancels the jobs")
		Expect(b.plans[0].Cancel).To(Equal(&build.Cancel{Reason: "the build's lifetime passed"}))

		for _, st := range []state.BuildState{state.BuildCanceling, state.BuildPassed, state.BuildCreating} {
			b.snap.State = st
			Expect(s.Expire(ctx, "B")).To(Succeed())
		}
		Expect(b.plans).To(HaveLen(1), "a second delivery, an ended build and one still being created change nothing")
		Expect(s.Expire(ctx, "gone")).To(Succeed(), "a build that's gone")
	})

	It("decides again from a fresh read when another write got to the build first", func(ctx SpecContext) {
		b.stale = 1
		b.moveOn = func(snap *build.Snapshot) {
			snap.Version = snap.Version.Next()
			snap.Jobs[1][0].State, snap.Jobs[1][0].Version = state.JobFinished, 4
		}
		Expect(s.CancelStep(ctx, "B", "s2", by)).To(Succeed())
		Expect(changes(b.plans[0])).To(Equal([]string{"blocked: blocked -> canceled"}), "the running job finished meanwhile")
	})
})
