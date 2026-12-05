package build_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// blockedBuild is a build whose block step's job waits to be unblocked;
// its first write is stale when stale is set.
type blockedBuild struct {
	state build.Snapshot
	plans []build.Plan
	stale bool
}

func (b *blockedBuild) Snapshot(context.Context, string) (build.Snapshot, error) { return b.state, nil }

func (b *blockedBuild) Job(_ context.Context, id string) (build.Job, error) {
	if id != "blk" {
		return build.Job{}, build.ErrNotFound
	}
	return b.state.Jobs[0][0], nil
}

func (b *blockedBuild) Write(_ context.Context, p build.Plan) error {
	if b.stale {
		b.stale = false
		return build.ErrStale
	}
	b.plans = append(b.plans, p)
	return nil
}

var _ = Describe("Unblocking a job on the store", Label(testsupport.Unit, testsupport.Req(30)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	newBuild := func(b state.BuildState, j state.JobState) *blockedBuild {
		return &blockedBuild{state: build.Snapshot{
			BuildID: "B", State: b, Version: 5, GraphVersion: 2,
			Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0, Kind: dag.Block, Group: dag.None, Fields: []dag.Field{
				{Key: "release", Kind: dag.TextField, Required: true},
			}}}},
			Jobs: map[dag.ID][]build.Job{0: {{ID: "blk", BuildID: "B", State: j, Version: 3}}},
		}}
	}

	It("unblocks the job and sets the meta-data its fields make, in one plan", func(ctx SpecContext) {
		b := newBuild(state.BuildBlocked, state.JobBlocked)
		b.stale = true
		u := &build.Unblocker{Store: b}
		Expect(u.Unblock(ctx, "blk", map[string]string{"release": "v1"}, nil)).To(Succeed())
		Expect(b.plans).To(HaveLen(1))
		Expect(b.plans[0].Jobs).To(Equal([]build.JobChange{{ID: "blk", Job: build.Job{ID: "blk", BuildID: "B", State: state.JobBlocked, Version: 3}, From: state.Versioned[state.JobState]{State: state.JobBlocked, Version: 3}, To: state.JobUnblocked}}))
		Expect(b.plans[0].MetaData).To(Equal(map[string]string{"release": "v1"}))
		Expect(b.plans[0].State).To(Equal(state.BuildBlocked), "the job's end re-evaluates the build")
	})

	It("refuses a job that isn't blocked, missing fields and an ended build, writing nothing", func(ctx SpecContext) {
		b := newBuild(state.BuildBlocked, state.JobBlocked)
		u := &build.Unblocker{Store: b}
		err := u.Unblock(ctx, "blk", nil, nil)
		Expect(err).To(BeAssignableToTypeOf(build.FieldErrors{}))
		Expect(err).To(MatchError("release is required"))
		Expect(u.Unblock(ctx, "nope", nil, nil)).To(MatchError(build.ErrNotFound))
		b.state.Jobs[0][0].State = state.JobFinished
		Expect(u.Unblock(ctx, "blk", map[string]string{"release": "v1"}, nil)).To(MatchError(build.ErrNotBlocked))
		b.state.State = state.BuildCanceled
		Expect(u.Unblock(ctx, "blk", map[string]string{"release": "v1"}, nil)).To(MatchError(build.ErrBuildEnded))
		Expect(b.plans).To(BeEmpty())
	})
})
