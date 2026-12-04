package handlers_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// oneBuild is a build of one step in memory, whose plans apply as written.
type oneBuild struct {
	snap  build.Snapshot
	plans []build.Plan
}

func (b *oneBuild) Snapshot(context.Context, string) (build.Snapshot, error) {
	s := b.snap
	s.Jobs = map[dag.ID][]build.Job{0: append([]build.Job(nil), b.snap.Jobs[0]...)}
	return s, nil
}

func (b *oneBuild) Job(context.Context, string) (build.Job, error) { return b.snap.Jobs[0][0], nil }

func (b *oneBuild) Write(_ context.Context, p build.Plan) error {
	b.plans = append(b.plans, p)
	b.snap.State, b.snap.Version = p.State, b.snap.Version.Next()
	for _, c := range p.Jobs {
		for i, j := range b.snap.Jobs[0] {
			if j.ID == c.ID {
				b.snap.Jobs[0][i].State, b.snap.Jobs[0][i].Version = c.To, j.Version.Next()
			}
		}
	}
	return nil
}

var _ = Describe("the cancel trigger on builds", Label(testsupport.Unit, testsupport.Req(22)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	newBuild := func(jobs ...state.JobState) *oneBuild {
		b := &oneBuild{snap: build.Snapshot{
			BuildID: "b1", State: state.BuildCanceling, Version: 2, GraphVersion: 1,
			Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0, Kind: dag.Command, Group: dag.None}}},
			Jobs:  map[dag.ID][]build.Job{},
		}}
		for i, s := range jobs {
			b.snap.Jobs[0] = append(b.snap.Jobs[0], build.Job{ID: string(rune('a' + i)), BuildID: "b1", State: s, Version: 1})
		}
		return b
	}
	register := func(b *oneBuild) *reactor.Registry {
		reg := &reactor.Registry{}
		handlers.Cancel(reg, &cancel.Service{Store: b}, &build.Evaluator{Store: b})
		return reg
	}
	entered := func(from state.BuildState) reactor.Change {
		return reactor.Change{
			Entity: reactor.EntityBuild, Key: reactor.Key{PK: "BUILD#b1", SK: "BUILD"}, Sequence: "1",
			Old: build.View{ID: "b1", State: from}, New: build.View{ID: "b1", State: state.BuildCanceling, Cancel: build.Cancel{Reason: "r", Actor: "a"}},
		}
	}

	It("cancels the jobs of a build entering canceling, and ends it once none is left to stop", func(ctx SpecContext) {
		b := newBuild(state.JobPending, state.JobFinished)
		Expect(register(b).Dispatch(ctx, entered(state.BuildRunning))).To(Succeed())
		Expect(b.plans).To(HaveLen(2))
		Expect(b.plans[0].Jobs).To(ConsistOf(HaveField("To", state.JobCanceled)))
		Expect(b.plans[0].Cancel).To(Equal(&build.Cancel{Reason: "r", Actor: "a"}), "the build's cancellation")
		Expect(b.snap.State).To(Equal(state.BuildCanceled))
	})

	It("leaves a build canceling while an agent still stops one of its jobs", func(ctx SpecContext) {
		b := newBuild(state.JobRunning)
		Expect(register(b).Dispatch(ctx, entered(state.BuildRunning))).To(Succeed())
		Expect(b.snap.Jobs[0][0].State).To(Equal(state.JobCanceling))
		Expect(b.snap.State).To(Equal(state.BuildCanceling))
	})

	It("does nothing for a change that leaves a build canceling", func(ctx SpecContext) {
		b := newBuild(state.JobPending)
		Expect(register(b).Dispatch(ctx, entered(state.BuildCanceling))).To(Succeed())
		Expect(b.plans).To(BeEmpty())
	})
})
