package cancel_test

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// branchBuilds is a pipeline's builds in memory, by ID, each with its
// branch: Unfinished lists those of a branch below a number that haven't
// ended, and Write applies a cancel's plan.
type branchBuilds struct {
	builds map[string]*cancel.Earlier
	branch map[string]string
	plans  map[string][]build.Plan
}

func newBranchBuilds() *branchBuilds {
	return &branchBuilds{builds: map[string]*cancel.Earlier{}, branch: map[string]string{}, plans: map[string][]build.Plan{}}
}

func (b *branchBuilds) add(id, branch string, n uint64, s state.BuildState, blocked string) {
	b.builds[id] = &cancel.Earlier{ID: id, Number: n, State: s, BlockedState: blocked}
	b.branch[id] = branch
}

func (b *branchBuilds) Unfinished(_ context.Context, of build.View, scan int) ([]cancel.Earlier, error) {
	Expect(scan).To(Equal(cancel.IntermediateScan))
	var out []cancel.Earlier
	for id, e := range b.builds {
		if b.branch[id] == of.Branch && e.Number < of.Number && !state.Build.Terminal(e.State) && e.State != state.BuildCanceling {
			out = append(out, *e)
		}
	}
	slices.SortFunc(out, func(x, y cancel.Earlier) int { return int(y.Number) - int(x.Number) })
	return out, nil
}

func (b *branchBuilds) Snapshot(_ context.Context, id string) (build.Snapshot, error) {
	e, ok := b.builds[id]
	if !ok {
		return build.Snapshot{}, build.ErrNotFound
	}
	return build.Snapshot{BuildID: id, State: e.State, BlockedState: e.BlockedState, Graph: &dag.Graph{}, Jobs: map[dag.ID][]build.Job{}}, nil
}

func (b *branchBuilds) Write(_ context.Context, p build.Plan) error {
	b.plans[p.BuildID] = append(b.plans[p.BuildID], p)
	b.builds[p.BuildID].State = p.State
	return nil
}

func (b *branchBuilds) Job(context.Context, string) (build.Job, error) {
	return build.Job{}, build.ErrNotFound
}

// onePipeline is a pipeline store holding p alone.
type onePipeline struct{ p config.Pipeline }

func (o onePipeline) Pipeline(_ context.Context, id string) (config.Pipeline, error) {
	if id != o.p.ID {
		return config.Pipeline{}, config.ErrNotFound
	}
	return o.p, nil
}

var _ = Describe("superseding a branch's intermediate builds", Label(testsupport.Unit, testsupport.Req(22)), func() {
	// fixture is pipeline p's builds 1 to 7 of feature, one of each state
	// a build may be in, and build 8 of main, under pipeline settings p.
	fixture := func(p config.Pipeline) (*branchBuilds, *cancel.Intermediate) {
		b := newBranchBuilds()
		b.add("creating", "feature", 1, state.BuildCreating, "")
		b.add("scheduled", "feature", 2, state.BuildScheduled, "")
		b.add("running", "feature", 3, state.BuildRunning, "")
		b.add("failing", "feature", 4, state.BuildFailing, "")
		b.add("blocked-running", "feature", 5, state.BuildBlocked, "running")
		b.add("blocked-passed", "feature", 6, state.BuildBlocked, "passed")
		b.add("passed", "feature", 7, state.BuildPassed, "")
		b.add("main", "main", 8, state.BuildRunning, "")
		p.ID = "p"
		return b, &cancel.Intermediate{Cancel: &cancel.Service{Store: b}, Branches: b, Pipelines: onePipeline{p}}
	}
	newer := build.View{ID: "new", PipelineID: "p", Branch: "feature", Number: 9}
	canceled := func(b *branchBuilds) []string {
		var ids []string
		for id := range b.plans {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		return ids
	}

	DescribeTable("cancels the earlier builds of the branch its settings name, and leaves other branches and finished builds",
		func(ctx SpecContext, p config.Pipeline, want []string) {
			b, i := fixture(p)
			Expect(i.Supersede(ctx, newer)).To(Succeed())
			Expect(canceled(b)).To(Equal(want))
			for _, id := range want {
				Expect(b.plans[id][0].Cancel).To(Equal(&build.Cancel{Reason: "build #9 of branch feature superseded it"}), id)
			}
		},
		Entry("neither set", config.Pipeline{}, []string(nil)),
		Entry("skip queued: those not started", config.Pipeline{SkipQueuedBranchBuilds: true}, []string{"creating", "scheduled"}),
		Entry("cancel running: running, failing, and blocked with a running blocked_state",
			config.Pipeline{CancelRunningBranchBuilds: true}, []string{"blocked-running", "failing", "running"}),
		Entry("both", config.Pipeline{SkipQueuedBranchBuilds: true, CancelRunningBranchBuilds: true},
			[]string{"blocked-running", "creating", "failing", "running", "scheduled"}),
		Entry("a filter the branch passes", config.Pipeline{CancelRunningBranchBuilds: true, CancelRunningBranchBuildsFilter: "main feat*"},
			[]string{"blocked-running", "failing", "running"}),
		Entry("a filter the branch fails", config.Pipeline{CancelRunningBranchBuilds: true, CancelRunningBranchBuildsFilter: "!feature"}, []string(nil)),
		Entry("each setting under its own filter",
			config.Pipeline{SkipQueuedBranchBuilds: true, SkipQueuedBranchBuildsFilter: "!feature", CancelRunningBranchBuilds: true},
			[]string{"blocked-running", "failing", "running"}),
	)

	It("cancels nothing twice when the new build's creation is delivered again", func(ctx SpecContext) {
		b, i := fixture(config.Pipeline{SkipQueuedBranchBuilds: true, CancelRunningBranchBuilds: true})
		Expect(i.Supersede(ctx, newer)).To(Succeed())
		Expect(i.Supersede(ctx, newer)).To(Succeed())
		for id, plans := range b.plans {
			Expect(plans).To(HaveLen(1), id)
		}
	})

	It("leaves every build when the new one has no branch, is its pipeline's first, or its pipeline is gone", func(ctx SpecContext) {
		b, i := fixture(config.Pipeline{SkipQueuedBranchBuilds: true, CancelRunningBranchBuilds: true})
		for _, v := range []build.View{
			{ID: "new", PipelineID: "p", Number: 9},
			{ID: "new", PipelineID: "p", Branch: "feature", Number: 1},
			{ID: "new", PipelineID: "gone", Branch: "feature", Number: 9},
		} {
			Expect(i.Supersede(ctx, v)).To(Succeed())
		}
		Expect(b.plans).To(BeEmpty())
	})
})
