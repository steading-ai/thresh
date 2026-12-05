package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Trigger registers trigger steps' runs (docs/state-machines.md, Job):
//   - a job entering triggering has its child build created, which moves
//     it to triggered, or finishes it when the step is asynchronous or the
//     child can't be created;
//   - a triggered build ending resolves its synchronous parent job with
//     its outcome;
//   - a triggered job canceled cancels its child build, with the parent's
//     cancellation recorded on it.
//
// Each use case conditions its write on the job's state, so a record
// delivered twice creates no second child and resolves nothing twice.
func Trigger(reg *reactor.Registry, t *build.Triggerer, c *cancel.Service) {
	reg.Register(reactor.EntityJob, func(ch reactor.Change) bool {
		old, hadOld, cur, ok := jobs(ch)
		return ok && cur.State == state.JobTriggering && (!hadOld || old.State != cur.State)
	}, func(ctx context.Context, ch reactor.Change) error {
		return t.Trigger(ctx, ch.New.(provision.Job).ID)
	})
	reg.Register(reactor.EntityBuild, func(ch reactor.Change) bool {
		old, hadOld := ch.Old.(build.View)
		cur, ok := ch.New.(build.View)
		return ok && cur.ParentJob != "" && state.Build.Terminal(cur.State) && (!hadOld || !state.Build.Terminal(old.State))
	}, func(ctx context.Context, ch reactor.Change) error {
		b := ch.New.(build.View)
		return t.Resolve(ctx, b.ParentJob, b.State)
	})
	reg.Register(reactor.EntityJob, func(ch reactor.Change) bool {
		old, hadOld, cur, ok := jobs(ch)
		return ok && hadOld && old.State == state.JobTriggered && cur.State == state.JobCanceled
	}, func(ctx context.Context, ch reactor.Change) error {
		j := ch.New.(provision.Job)
		child, err := t.Child(ctx, j.ID)
		if err != nil || child == "" {
			return err
		}
		return c.CancelBuild(ctx, child, build.Cancel{Reason: "its trigger step's job " + j.ID + " was canceled"}, nil)
	})
}
