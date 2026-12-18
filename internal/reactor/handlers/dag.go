package handlers

import (
	"context"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// DAG registers the step graph's evaluation: a build created, which
// releases its first steps, or a job of a build entering a terminal
// state, an unblock included, starting to run, placed on a queue after
// waiting for one, or created as a retry, re-evaluates the build's steps and its state
// (docs/dependencies.md). The evaluator re-reads after a lost race
// itself, so a record that still fails is retried.
func DAG(reg *reactor.Registry, e *build.Evaluator) {
	reg.Register(reactor.EntityBuild, func(c reactor.Change) bool {
		return c.Old == nil && c.New != nil
	}, func(ctx context.Context, c reactor.Change) error {
		return e.Evaluate(ctx, strings.TrimPrefix(c.Key.PK, "BUILD#"))
	})
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		if !ok || cur.BuildID == "" {
			return false
		}
		ended := state.Job.Terminal(cur.State) && (!hadOld || !state.Job.Terminal(old.State))
		placed := hadOld && old.Unplaced && !cur.Unplaced
		retry := !hadOld && cur.RetryOf != ""
		started := (cur.State == state.JobRunning || cur.State == state.JobTriggering) && (!hadOld || old.State != cur.State)
		return ended || placed || retry || started
	}, func(ctx context.Context, c reactor.Change) error {
		return e.Evaluate(ctx, c.New.(provision.Job).BuildID)
	})
}
