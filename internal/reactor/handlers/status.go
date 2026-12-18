package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Status reports a webhook build's state to GitHub when it is created and
// whenever the commit state GitHub shows for it changes: pending, then
// success, failure or error, and pending again for a build a retry
// reopens. Its effect isn't a write: posting a status twice only repeats
// what GitHub shows, so a record delivered twice is harmless.
func Status(reg *reactor.Registry, s *status.Service) {
	reg.Register(reactor.EntityBuild, func(ch reactor.Change) bool {
		old, hadOld := ch.Old.(build.View)
		cur, ok := ch.New.(build.View)
		return ok && status.Changed(old, hadOld, cur)
	}, func(ctx context.Context, ch reactor.Change) error {
		return s.Report(ctx, ch.New.(build.View))
	})
}
