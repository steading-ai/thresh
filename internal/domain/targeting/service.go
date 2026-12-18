package targeting

import (
	"context"
	"errors"
	"fmt"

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
	return PlaceRules(c, Merge(stepAgents, pipelineAgents))
}

// PlaceRules is Place for rules already merged, such as those a job
// records, which its retry resolves again against the queues as they are
// then.
func PlaceRules(c Cluster, rules Rules) Placement {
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
	// Cluster returns cluster id with its queues as they are now, read
	// strongly consistent, so it holds every queue written before it was
	// called.
	Cluster(ctx context.Context, id string) (Cluster, error)
	// Unplaced lists clusterID's unplaced jobs, strongly consistent.
	Unplaced(ctx context.Context, clusterID string) ([]Unplaced, error)
	// Waiting returns job id when it is still unplaced and hasn't ended,
	// strongly consistent, and false otherwise.
	Waiting(ctx context.Context, id string) (Unplaced, bool, error)
	// Place records queueID as u's queue and forgets that it was
	// unplaced, in one write conditioned on u's version. It fails with
	// ErrStale when u moved.
	Place(ctx context.Context, clusterID string, u Unplaced, queueID string) error
}

// Service places jobs that waited for a queue. A queue's change places
// the unplaced jobs written before it; a new unplaced job places itself
// against the queues written before it. Each reads what the other wrote
// strongly consistent, so a job created while a queue it matches is
// written is placed by one of the two.
type Service struct {
	Store Store
}

// QueueChanged resolves again every unplaced job of the cluster of the
// queue changed, against the cluster as it is now, and places each one a
// queue now matches. Placing a job is a write to it, whose own change
// re-evaluates its build. A job that fails is passed over for the rest,
// and its failure returned once they are placed, for the record to be
// redelivered.
func (s *Service) QueueChanged(ctx context.Context, changed config.Queue) error {
	c, err := s.Store.Cluster(ctx, changed.ClusterID)
	if err != nil {
		return err
	}
	waiting, err := s.Store.Unplaced(ctx, c.ID)
	if err != nil {
		return err
	}
	var errs []error
	for _, u := range waiting {
		if err := s.place(ctx, c, u); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// JobCreated resolves a job created unplaced in clusterID again, against
// the cluster as it is now, and places it when a queue matches: a queue
// written after the job's creator read the cluster, and whose change read
// the cluster's unplaced jobs before the job was written, is found here.
func (s *Service) JobCreated(ctx context.Context, clusterID, jobID string) error {
	u, ok, err := s.Store.Waiting(ctx, jobID)
	if err != nil || !ok {
		return err
	}
	c, err := s.Store.Cluster(ctx, clusterID)
	if err != nil {
		return err
	}
	return s.place(ctx, c, u)
}

// placeAttempts is how many times place reads a job that moved under it
// and tries again.
const placeAttempts = 5

// place places u in the queue of c its rules resolve to, if any. A job
// that moved since it was read, such as a pending job its build's
// evaluation made waiting, is read again and placed while it still
// waits: no later write to it is a queue change or its creation, so
// nothing else would. A job that keeps moving fails with ErrStale, for
// the record to be redelivered.
func (s *Service) place(ctx context.Context, c Cluster, u Unplaced) error {
	for range placeAttempts {
		q, err := ResolveRules(c, u.Rules)
		if err != nil {
			return nil
		}
		err = s.Store.Place(ctx, c.ID, u, q.ID)
		if !errors.Is(err, ErrStale) {
			return err
		}
		var ok bool
		if u, ok, err = s.Store.Waiting(ctx, u.JobID); err != nil || !ok {
			return err
		}
	}
	return fmt.Errorf("job %s: %w", u.JobID, ErrStale)
}
