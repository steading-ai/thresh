package targeting

import (
	"context"
	"errors"
	"slices"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// ErrStale is a placement whose job moved since it was read.
var ErrStale = errors.New("targeting: changed")

// Placement is where a new job goes: its queue, or why it has none, and
// the rules it was resolved from, which a later attempt resolves again.
type Placement struct {
	QueueID string
	Rules   Rules
	// Reason says why no queue matched; empty when QueueID is set.
	Reason string
}

// Place resolves a new job's rules against c. A job no queue matches is
// still created, waiting with the reason, and never refused (R14).
func Place(c Cluster, stepAgents, pipelineAgents map[string]string) Placement {
	rules := Merge(stepAgents, pipelineAgents)
	q, err := ResolveRules(c, rules)
	if err != nil {
		return Placement{Rules: rules, Reason: err.Error()}
	}
	return Placement{QueueID: q.ID, Rules: rules}
}

// Unplaced is a job no queue matched when it was last resolved.
type Unplaced struct {
	JobID   string
	Rules   Rules
	Version state.Version
}

// Store reads a cluster's queues and its unplaced jobs, and places one.
type Store interface {
	// Cluster returns cluster id with its queues, which it may list from
	// an index that lags their writes.
	Cluster(ctx context.Context, id string) (Cluster, error)
	// Unplaced lists clusterID's unplaced jobs, strongly consistent.
	Unplaced(ctx context.Context, clusterID string) ([]Unplaced, error)
	// Place records queueID as u's queue and forgets that it was
	// unplaced, in one write conditioned on u's version. It fails with
	// ErrStale when u moved.
	Place(ctx context.Context, clusterID string, u Unplaced, queueID string) error
}

// Service places jobs that waited for a queue.
type Service struct {
	Store Store
}

// QueueChanged resolves again every unplaced job of changed's cluster,
// with changed as its write left it unless the cluster lists a later
// version, and places each one a queue now matches. Placing a job is a
// write to it, whose own change re-evaluates its build. A job that moved
// meanwhile is left to the write that moved it; any other failure is
// returned, for the record to be redelivered.
func (s *Service) QueueChanged(ctx context.Context, changed config.Queue) error {
	c, err := s.Store.Cluster(ctx, changed.ClusterID)
	if err != nil {
		return err
	}
	if i := slices.IndexFunc(c.Queues, func(q config.Queue) bool { return q.ID == changed.ID }); i >= 0 && c.Queues[i].Version > changed.Version {
		changed = c.Queues[i]
	}
	c.Queues = slices.DeleteFunc(slices.Clone(c.Queues), func(q config.Queue) bool { return q.ID == changed.ID })
	c.Queues = append(c.Queues, changed)
	if changed.Default {
		// The queue just made default may still be listed with the flag
		// it took from another.
		for i := range c.Queues[:len(c.Queues)-1] {
			c.Queues[i].Default = false
		}
	}
	waiting, err := s.Store.Unplaced(ctx, c.ID)
	if err != nil {
		return err
	}
	for _, u := range waiting {
		q, err := ResolveRules(c, u.Rules)
		if err != nil {
			continue
		}
		if err := s.Store.Place(ctx, c.ID, u, q.ID); err != nil && !errors.Is(err, ErrStale) {
			return err
		}
	}
	return nil
}
