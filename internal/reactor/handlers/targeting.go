package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Targeting registers the placement of waiting jobs (R14): a queue
// created or changed resolves its cluster's unplaced jobs again, and a job
// created unplaced, or made unplaced when its queue was found gone,
// resolves itself again, each placing what a queue now matches. Placing is idempotent, so a redelivered record finds those
// jobs placed already.
func Targeting(reg *reactor.Registry, s *targeting.Service) {
	reg.Register(reactor.EntityQueue, func(c reactor.Change) bool {
		_, ok := c.New.(config.Queue)
		return ok
	}, func(ctx context.Context, c reactor.Change) error {
		return s.QueueChanged(ctx, c.New.(config.Queue))
	})
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		j, ok := c.New.(provision.Job)
		if !ok || !j.Unplaced {
			return false
		}
		old, ok := c.Old.(provision.Job)
		return c.Old == nil || ok && !old.Unplaced
	}, func(ctx context.Context, c reactor.Change) error {
		j := c.New.(provision.Job)
		return s.JobCreated(ctx, j.ClusterID, j.ID)
	})
}
