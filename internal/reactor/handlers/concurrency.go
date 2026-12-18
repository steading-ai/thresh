package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Concurrency registers the concurrency groups' admissions (R15;
// docs/data-model.md "Concurrency slot"):
//   - a job of a group entering limiting offers the group's free slots,
//     which may admit it or move it to limited;
//   - one entering limited offers them again, so a slot freed while it
//     was moving there is not left unoffered;
//   - one reaching a terminal state releases its slot, or its place in the
//     queue, and offers what that frees;
//   - one made unplaced, as its queue was found gone, gave its slot back,
//     which is offered.
//
// A job the offer admits becomes runnable, which enqueues its queue's
// scheduling pass (Scheduling). Offers and releases are idempotent, so a
// record delivered twice changes nothing more.
func Concurrency(reg *reactor.Registry, s *concurrency.Service) {
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		queued := cur.State == state.JobLimiting || cur.State == state.JobLimited
		return ok && cur.Group != "" && queued && (!hadOld || old.State != cur.State)
	}, func(ctx context.Context, c reactor.Change) error {
		return s.Offer(ctx, c.New.(provision.Job).Group)
	})
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && hadOld && cur.Group != "" && cur.Unplaced && !old.Unplaced && old.State == state.JobRunnable
	}, func(ctx context.Context, c reactor.Change) error {
		return s.Offer(ctx, c.New.(provision.Job).Group)
	})
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.Group != "" && state.Job.Terminal(cur.State) && (!hadOld || !state.Job.Terminal(old.State))
	}, func(ctx context.Context, c reactor.Change) error {
		j := c.New.(provision.Job)
		return s.Ended(ctx, j.Group, j.ID)
	})
}
