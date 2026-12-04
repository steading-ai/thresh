package recovery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Due is a deadline whose due time is still set: its kind, the ID of the
// item it guards, its epoch and its due time.
type Due struct {
	Kind   state.TimerKind
	Entity string
	Epoch  int64
	At     time.Time
}

// Live is a live environment and every deadline still due on it and on
// its job.
type Live struct {
	EnvID string
	Due   []Due
}

// Sweeps reads live environments for the sweep.
type Sweeps interface {
	// Stalest returns up to limit live environments, those the sweep
	// visited least recently first.
	Stalest(ctx context.Context, limit int) ([]Live, error)
	// Reconciled records that the sweep visited environment envID at at.
	Reconciled(ctx context.Context, envID string, at time.Time) error
}

// Sweep is the reconciler's deadline step (docs/adr/0003-events-and-deadlines.md,
// "Reconciler"): it fires every deadline of a live environment, or of its
// job, that is due more than Tolerance ago, by the handler a timer
// invokes, so a timer that was never armed, or never arrived, still has
// its consequence. The handler checks the epoch and writes on it, so a
// deadline a transition has since moved on changes nothing. Each sweep
// visits the environments it visited least recently, so every live
// environment is reached within ⌈count / limit⌉ passes.
type Sweep struct {
	Store Sweeps
	// Fire applies a due deadline's consequence: the timers Dispatcher.
	Fire func(ctx context.Context, d Due) error
	// Kinds are the kinds Fire has a consequence for; the sweep leaves
	// the others to the nodes that add them.
	Kinds map[state.TimerKind]bool
	// Tolerance is how late a deadline's timer may be before the sweep
	// fires it instead.
	Tolerance time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Name implements timers.Step.
func (s *Sweep) Name() string { return "deadlines" }

// Sweep implements timers.Step. It visits up to limit environments and
// ignores the cursor: the visits themselves order the next sweep, so each
// pass's step ends with an empty cursor. A consequence that fails is
// reported after the rest are tried, and its environment isn't marked
// visited, so the next pass tries it first.
func (s *Sweep) Sweep(ctx context.Context, _ string, limit int) (string, int, error) {
	lives, err := s.Store.Stalest(ctx, limit)
	if err != nil {
		return "", 0, err
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	at := now()
	var errs []error
	for _, l := range lives {
		var failed bool
		for _, d := range l.Due {
			if !s.Kinds[d.Kind] || at.Sub(d.At) <= s.Tolerance {
				continue
			}
			if err := s.Fire(ctx, d); err != nil {
				failed = true
				errs = append(errs, fmt.Errorf("%s of %s: %w", d.Kind, d.Entity, err))
			}
		}
		if failed {
			continue
		}
		if err := s.Store.Reconciled(ctx, l.EnvID, at); err != nil {
			errs = append(errs, err)
		}
	}
	return "", len(lives), errors.Join(errs...)
}
