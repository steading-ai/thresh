package handlers_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// earlierBuilds lists one running build, b1, as every branch's earlier
// build, and records which builds it was asked about.
type earlierBuilds struct{ asked []string }

func (e *earlierBuilds) Unfinished(_ context.Context, b build.View, _ int) ([]cancel.Earlier, error) {
	e.asked = append(e.asked, b.ID)
	return []cancel.Earlier{{ID: "b1", Number: 1, State: state.BuildRunning}}, nil
}

// cancelingPipeline is every pipeline, with cancel_running_branch_builds
// set.
type cancelingPipeline struct{}

func (cancelingPipeline) Pipeline(_ context.Context, id string) (config.Pipeline, error) {
	return config.Pipeline{ID: id, CancelRunningBranchBuilds: true}, nil
}

var _ = Describe("the intermediate-build trigger on builds", Label(testsupport.Unit, testsupport.Req(22)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	setup := func() (*reactor.Registry, *earlierBuilds, *oneBuild) {
		b := &oneBuild{snap: build.Snapshot{
			BuildID: "b1", State: state.BuildRunning, Version: 2, GraphVersion: 1,
			Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0, Kind: dag.Command, Group: dag.None}}},
			Jobs:  map[dag.ID][]build.Job{},
		}}
		e := &earlierBuilds{}
		reg := &reactor.Registry{}
		handlers.Intermediate(reg, &cancel.Intermediate{Cancel: &cancel.Service{Store: b}, Branches: e, Pipelines: cancelingPipeline{}})
		return reg, e, b
	}
	newer := build.View{ID: "b2", PipelineID: "p", Branch: "feature", Number: 2, State: state.BuildScheduled}
	change := func(old any) reactor.Change {
		return reactor.Change{Entity: reactor.EntityBuild, Key: reactor.Key{PK: "BUILD#b2", SK: "BUILD"}, Sequence: "1", Old: old, New: newer}
	}

	It("has a created build supersede its branch's earlier builds", func(ctx SpecContext) {
		reg, e, b := setup()
		Expect(reg.Dispatch(ctx, change(nil))).To(Succeed())
		Expect(e.asked).To(Equal([]string{"b2"}))
		Expect(b.plans).To(HaveLen(1))
		Expect(b.plans[0].Cancel).To(Equal(&build.Cancel{Reason: "build #2 of branch feature superseded it"}))
	})

	It("does nothing for a change to a build that already exists", func(ctx SpecContext) {
		reg, e, b := setup()
		Expect(reg.Dispatch(ctx, change(newer))).To(Succeed())
		Expect(e.asked).To(BeEmpty())
		Expect(b.plans).To(BeEmpty())
	})
})
