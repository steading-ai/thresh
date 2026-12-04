package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Targeting registers the placement of waiting jobs: a queue created or
// changed resolves its cluster's unplaced jobs again, and places each one
// a queue now matches (R14). Placing is idempotent, so a redelivered
// record finds those jobs placed already.
func Targeting(reg *reactor.Registry, s *targeting.Service) {
	reg.Register(reactor.EntityQueue, func(c reactor.Change) bool {
		_, ok := c.New.(config.Queue)
		return ok
	}, func(ctx context.Context, c reactor.Change) error {
		return s.QueueChanged(ctx, c.New.(config.Queue))
	})
}
