package handlers

import (
	"context"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/timers"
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

// Reconciler keeps the reconciler's schedule in step with the global
// environment counter (docs/adr/0003-events-and-deadlines.md,
// "Reconciler"): on a record that takes the counter across zero, it reads
// how many environments are live now, through inUse, and arms the
// schedule to run every interval when any is, or deletes it when none is,
// so an idle deployment runs no reconciler (R17, R23). It acts on the
// counter as it is when the handler runs, never on the record's image, so
// a record replayed late leaves the schedule as the counter is; arming and
// disarming are idempotent, so a redelivered record changes nothing.
func Reconciler(reg *reactor.Registry, s timers.Schedules, inUse func(context.Context) (int, error), every time.Duration) {
	reg.Register(reactor.EntityCapacity, func(c reactor.Change) bool {
		cur, ok := c.New.(capacity.Global)
		if !ok {
			return false
		}
		old, hadOld := c.Old.(capacity.Global)
		return !hadOld || (old.InUse > 0) != (cur.InUse > 0)
	}, func(ctx context.Context, _ reactor.Change) error {
		n, err := inUse(ctx)
		if err != nil {
			return err
		}
		if n > 0 {
			return timers.ArmReconciler(ctx, s, every)
		}
		return timers.DisarmReconciler(ctx, s)
	})
}
