// Package handlers registers the domain's use cases with the reactor: each
// registration names the change it reacts to and the use case it calls.
package handlers

import (
	"context"
	"errors"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// stale reports a write another delivery got to first.
func stale(err error) bool { return errors.Is(err, provision.ErrStale) }

// jobs returns the change's old and new job views; either is false when
// the change created or removed the job.
func jobs(c reactor.Change) (old provision.Job, hadOld bool, cur provision.Job, hasNew bool) {
	old, hadOld = c.Old.(provision.Job)
	cur, hasNew = c.New.(provision.Job)
	return old, hadOld, cur, hasNew
}

// envs returns the change's old and new environment views.
func envs(c reactor.Change) (old provision.Env, hadOld bool, cur provision.Env, hasNew bool) {
	old, hadOld = c.Old.(provision.Env)
	cur, hasNew = c.New.(provision.Env)
	return old, hadOld, cur, hasNew
}

// Provision registers the provisioner's use cases:
//   - a job entering runnable is reserved an environment;
//   - a job entering a terminal state drains its environment;
//   - an environment created requested is launched;
//   - an environment entering draining is terminated;
//   - an environment that failed after the backend accepted it is
//     terminated;
//   - an environment ending lets the next runnable job take the slot it
//     released;
//   - an environment whose agent registered withdraws its acquisition
//     token;
//   - an environment ending withdraws its acquisition token and revokes
//     every token it holds.
func Provision(reg *reactor.Registry, p *provision.Provisioner) {
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.State == state.JobRunnable && (!hadOld || old.State != state.JobRunnable)
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.Reserve(ctx, c.New.(provision.Job).ID)
	}))
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && state.Job.Terminal(cur.State) && (!hadOld || !state.Job.Terminal(old.State))
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.JobEnded(ctx, c.New.(provision.Job).ID)
	}))
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		_, hadOld, cur, ok := envs(c)
		return ok && !hadOld && cur.State == state.EnvRequested
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.Launch(ctx, c.New.(provision.Env).ID)
	}))
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && cur.State == state.EnvDraining && (!hadOld || old.State != state.EnvDraining)
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.Teardown(ctx, c.New.(provision.Env).ID)
	}))
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && cur.State == state.EnvFailed && hadOld && old.State != state.EnvRequested && old.State != state.EnvFailed
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.Reclaim(ctx, c.New.(provision.Env).ID)
	}))
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && state.Env.Terminal(cur.State) && hadOld && !state.Env.Terminal(old.State)
	}, reactor.Conditional(stale, func(ctx context.Context, c reactor.Change) error {
		return p.Fill(ctx, c.New.(provision.Env).QueueID)
	}))
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && cur.State == state.EnvBound && (!hadOld || old.State != state.EnvBound)
	}, func(ctx context.Context, c reactor.Change) error {
		return p.Registered(ctx, c.New.(provision.Env).ID)
	})
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && state.Env.Terminal(cur.State) && (!hadOld || !state.Env.Terminal(old.State))
	}, func(ctx context.Context, c reactor.Change) error {
		return p.Gone(ctx, c.New.(provision.Env).ID)
	})
}
