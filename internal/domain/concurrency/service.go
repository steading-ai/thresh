package concurrency

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// ErrLost reports a write whose condition failed: the group was full when
// the job tried to take its slot, or the job had moved on since it was
// read.
var ErrLost = errors.New("concurrency: lost the race")

// Store reads and writes concurrency groups (docs/data-model.md
// "Concurrency slot").
type Store interface {
	// Group returns the group's holders and its queued members, read
	// strongly consistent; the set of members may lag by the index's
	// propagation. A holder whose job has ended or is gone is released,
	// not returned.
	Group(ctx context.Context, name string) (Group, error)
	// Groups lists up to limit groups by name, after the name after, and
	// the name to list from next, or "" at the end.
	Groups(ctx context.Context, after string, limit int) (names []string, next string, err error)
	// Acquire gives the job a slot in its group and makes it runnable, in
	// one transaction, conditioned on the job still being m's version and
	// the group holding fewer than m.Limit; ErrLost when either fails.
	Acquire(ctx context.Context, group string, m Member) error
	// Wait moves a limiting job to limited, conditioned on m's version;
	// ErrLost when it fails.
	Wait(ctx context.Context, m Member) error
	// Release takes the job out of its group, holding a slot or queued.
	// Releasing a job twice changes nothing.
	Release(ctx context.Context, group, jobID string) error
}

// Service admits a group's jobs as its slots free.
type Service struct {
	Store Store
}

// offerAttempts bounds the re-reads an offer makes after losing races.
const offerAttempts = 3

// Offer offers group's free slots to its queued members as Admit decides,
// and moves each limiting member that didn't get one to limited. A member
// another offer admitted first, or that was canceled, is a lost race: the
// offer reads the group again, and returns ErrLost when it is still
// losing after offerAttempts reads, so that its trigger is retried.
func (s *Service) Offer(ctx context.Context, group string) error {
	for range offerAttempts {
		g, err := s.Store.Group(ctx, group)
		if err != nil {
			return fmt.Errorf("concurrency group %q: %w", group, err)
		}
		members := map[string]Member{}
		for _, m := range g.Members {
			members[m.JobID] = m
		}
		admitted := map[string]bool{}
		lost := false
		for _, id := range Admit(g) {
			err := s.Store.Acquire(ctx, group, members[id])
			switch {
			case errors.Is(err, ErrLost):
				lost = true
			case err != nil:
				return fmt.Errorf("concurrency group %q: job %s: %w", group, id, err)
			default:
				admitted[id] = true
			}
		}
		for _, m := range g.Members {
			if m.State != state.JobLimiting || admitted[m.JobID] {
				continue
			}
			if err := s.Store.Wait(ctx, m); err != nil && !errors.Is(err, ErrLost) {
				return fmt.Errorf("concurrency group %q: job %s: %w", group, m.JobID, err)
			}
		}
		if !lost {
			return nil
		}
	}
	return fmt.Errorf("concurrency group %q: still contended after %d reads: %w", group, offerAttempts, ErrLost)
}

// Ended releases a job that reached a terminal state from its group and
// offers what that frees: its slot if it held one, or its place in the
// queue if it didn't.
func (s *Service) Ended(ctx context.Context, group, jobID string) error {
	if err := s.Store.Release(ctx, group, jobID); err != nil {
		return fmt.Errorf("concurrency group %q: releasing job %s: %w", group, jobID, err)
	}
	return s.Offer(ctx, group)
}

// Sweep is the reconciler's concurrency step
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"): it offers every
// group's slots, which releases a holder whose job ended without the
// stream's release reaching it and admits the jobs that frees, so a
// record the reactor lost wedges a group only until the reconciler
// reaches it.
type Sweep struct {
	Service *Service
}

// Name implements timers.Step.
func (s *Sweep) Name() string { return "concurrency" }

// Sweep implements timers.Step: it offers the slots of up to limit
// groups after cursor. A group whose offer fails is reported after the
// rest are tried; the cursor moves past it all the same, and the next
// round of the sweep reaches it again.
func (s *Sweep) Sweep(ctx context.Context, cursor string, limit int) (string, int, error) {
	names, next, err := s.Service.Store.Groups(ctx, cursor, limit)
	if err != nil {
		return cursor, 0, err
	}
	var errs []error
	for _, name := range names {
		if err := s.Service.Offer(ctx, name); err != nil && !errors.Is(err, ErrLost) {
			errs = append(errs, err)
		}
	}
	return next, len(names), errors.Join(errs...)
}
