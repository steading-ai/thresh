package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// DAG registers the step graph's re-evaluation: a job of a build entering
// a terminal state, an unblock included, re-evaluates the build's steps
// and its state (docs/dependencies.md). The evaluator re-reads after a
// lost race itself, so a record that still fails is retried.
func DAG(reg *reactor.Registry, e *build.Evaluator) {
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.BuildID != "" && state.Job.Terminal(cur.State) && (!hadOld || !state.Job.Terminal(old.State))
	}, func(ctx context.Context, c reactor.Change) error {
		return e.JobEnded(ctx, c.New.(provision.Job).BuildID)
	})
}
