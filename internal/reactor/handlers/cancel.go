package handlers

import (
	"context"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Cancel registers a canceling build's CancelJobs effect: a build that
// enters canceling has every job that hasn't ended canceled, with the
// build's cancellation recorded on each, and is then
// evaluated, which ends it canceled once all its jobs have ended. A job's
// end re-evaluates its build too (DAG), so the build ends with its last
// job; the evaluation here ends a build that had no job left to cancel.
func Cancel(reg *reactor.Registry, c *cancel.Service, e *build.Evaluator) {
	reg.Register(reactor.EntityBuild, func(ch reactor.Change) bool {
		old, hadOld := ch.Old.(build.View)
		cur, ok := ch.New.(build.View)
		return ok && cur.State == state.BuildCanceling && (!hadOld || old.State != state.BuildCanceling)
	}, func(ctx context.Context, ch reactor.Change) error {
		id := strings.TrimPrefix(ch.Key.PK, "BUILD#")
		if err := c.CancelJobs(ctx, id, ch.New.(build.View).Cancel); err != nil {
			return err
		}
		return e.Evaluate(ctx, id)
	})
}
