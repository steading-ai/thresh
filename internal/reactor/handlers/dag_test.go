package handlers_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// evaluated records the builds an evaluator was asked to evaluate, and
// finds none of them.
type evaluated struct{ ids []string }

func (e *evaluated) Snapshot(_ context.Context, id string) (build.Snapshot, error) {
	e.ids = append(e.ids, id)
	return build.Snapshot{}, build.ErrNotFound
}

func (e *evaluated) Write(context.Context, build.Plan) error { return nil }

var _ = Describe("the DAG trigger on builds", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	It("evaluates a build when it is created, and not when it changes", func(ctx SpecContext) {
		reg, e := &reactor.Registry{}, &evaluated{}
		handlers.DAG(reg, &build.Evaluator{Store: e, Attempts: 1})
		created := reactor.Change{Entity: reactor.EntityBuild, Key: reactor.Key{PK: "BUILD#b1", SK: "BUILD"}, Sequence: "1", New: struct{}{}}
		Expect(reg.Dispatch(ctx, created)).To(MatchError(build.ErrNotFound))
		changed := created
		changed.Old = struct{}{}
		Expect(reg.Dispatch(ctx, changed)).To(Succeed())
		Expect(e.ids).To(Equal([]string{"b1"}))
	})

	It("evaluates a job's build when the job starts running, so the build starts, and not on its next ping", Label(testsupport.Op("job.start")), func(ctx SpecContext) {
		reg, e := &reactor.Registry{}, &evaluated{}
		handlers.DAG(reg, &build.Evaluator{Store: e, Attempts: 1})
		key := reactor.Key{PK: "JOB#j1", SK: "JOB"}
		start := reactor.Change{
			Entity: reactor.EntityJob, Key: key, Sequence: "1",
			Old: provision.Job{ID: "j1", BuildID: "b1", State: state.JobAcquired}, New: provision.Job{ID: "j1", BuildID: "b1", State: state.JobRunning},
		}
		Expect(reg.Dispatch(ctx, start)).To(MatchError(build.ErrNotFound))
		ping := start
		ping.Old = start.New
		Expect(reg.Dispatch(ctx, ping)).To(Succeed())
		trigger := start
		trigger.Old, trigger.New = provision.Job{ID: "j1", BuildID: "b2", State: state.JobRunnable}, provision.Job{ID: "j1", BuildID: "b2", State: state.JobTriggering}
		Expect(reg.Dispatch(ctx, trigger)).To(MatchError(build.ErrNotFound), "a trigger step's job creating its child starts the build too")
		Expect(e.ids).To(Equal([]string{"b1", "b2"}))
	})
})
