package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/scheduler"
)

// Recovery registers what an environment's end means for its job and its
// teardown (internal/domain/recovery):
//   - an environment that starts draining, or ends, loses the job it holds
//     acquired or running;
//   - a draining environment whose teardown grace fired is terminated
//     again, and ended once its backend no longer knows it.
func Recovery(reg *reactor.Registry, r *recovery.Service, p *provision.Provisioner) {
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		gone := cur.State == state.EnvDraining || state.Env.Terminal(cur.State)
		was := hadOld && (old.State == state.EnvDraining || state.Env.Terminal(old.State))
		return ok && gone && !was
	}, func(ctx context.Context, c reactor.Change) error {
		return r.EnvGone(ctx, c.New.(provision.Env).ID)
	})
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && hadOld && old.State == state.EnvDraining && cur.State == state.EnvDraining && old.Version != cur.Version
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.TerminateDraining(ctx, c.New.(provision.Env).ID)
	}))
}

// Activity enqueues an activity check for each record of an activity
// shard whose count changed, on the scheduling queue in the message group
// scheduler.ActivityGroup, deduplicated by the record
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"). The check reads
// every shard when it runs, never the record, so a record replayed late
// leaves the reconciler's schedule as the shards are.
func Activity(reg *reactor.Registry, enq scheduler.Enqueuer) {
	reg.Register(reactor.EntityActivity, func(c reactor.Change) bool {
		cur, ok := c.New.(int)
		old, hadOld := c.Old.(int)
		return ok && (!hadOld || old != cur)
	}, func(ctx context.Context, c reactor.Change) error {
		return enq.Enqueue(ctx, scheduler.ActivityGroup, scheduler.Dedup(c.Key.PK, c.Key.SK, c.Sequence, scheduler.ActivityGroup))
	})
}
