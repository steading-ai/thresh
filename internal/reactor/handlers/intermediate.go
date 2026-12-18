package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Intermediate registers a build's creation superseding its branch's
// earlier builds, under its pipeline's skip_queued_branch_builds and
// cancel_running_branch_builds (cancel.Intermediate). It runs for every
// build created, however it was submitted. A redelivered record cancels
// nothing twice, since a build already canceling is left as it is.
func Intermediate(reg *reactor.Registry, i *cancel.Intermediate) {
	reg.Register(reactor.EntityBuild, func(c reactor.Change) bool {
		_, ok := c.New.(build.View)
		return c.Old == nil && ok
	}, func(ctx context.Context, c reactor.Change) error {
		return i.Supersede(ctx, c.New.(build.View))
	})
}
