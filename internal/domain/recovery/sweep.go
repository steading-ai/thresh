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

// Guarded is an item a deadline guards, a job, environment or build, and
// every deadline still due on it.
type Guarded struct {
	Entity state.Entity
	ID     string
	Due    []Due
}

// Sweeps reads the items whose deadlines may be overdue for the sweep.
type Sweeps interface {
	// Overdue returns up to limit items whose next_due is at or before
	// before, earliest first. Every item with a deadline due by then is
	// among them, once they are fewer than limit (docs/data-model.md,
	// "timer epoch"). It may return some items and an error for others
	// it couldn't read.
	Overdue(ctx context.Context, before time.Time, limit int) ([]Guarded, error)
	// Settle reads the item of entity and id again and sets its next_due
	// to the earliest of its due deadlines keep keeps, or removes it when
	// keep keeps none, unless a write has changed its deadlines since
	// Settle read them.
	Settle(ctx context.Context, entity state.Entity, id string, keep func(Due) bool) error
}

// Sweep is the reconciler's deadline step (docs/adr/0003-events-and-deadlines.md,
// "Reconciler"): it fires every deadline due more than Tolerance ago, by
// the handler a timer invokes, so a timer that was never armed, or never
// arrived, still has its consequence. The handler checks the epoch and
// writes on it, so a deadline a transition has since moved on changes
// nothing. It finds them through the due index, earliest next_due first,
// and then sets each item's next_due to its earliest deadline it hasn't
// dealt with, so the next sweep passes over it until then.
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

// Sweep implements timers.Step. It visits up to limit items and ignores
// the cursor: settling an item takes it out of the next sweep's reach, so
// each pass's step ends with an empty cursor. A consequence that fails is
// reported after the rest are tried, and its item isn't settled, so the
// next pass tries it first. An item's next_due keeps every deadline still
// to come, and every overdue one the pass didn't fire at the epoch the
// item now holds, such as one the index's lagging copy showed at an
// earlier epoch; an overdue deadline whose kind has no consequence is
// passed over, and left out of next_due.
func (s *Sweep) Sweep(ctx context.Context, _ string, limit int) (string, int, error) {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	// Every deadline due by late is overdue past the tolerance.
	late := now().Add(-s.Tolerance)
	guarded, err := s.Store.Overdue(ctx, late, limit)
	if err != nil && len(guarded) == 0 {
		return "", 0, err
	}
	errs := []error{err}
	type firing struct {
		kind  state.TimerKind
		epoch int64
	}
	for _, g := range guarded {
		var failed bool
		fired := map[firing]bool{}
		for _, d := range g.Due {
			if !s.Kinds[d.Kind] || d.At.After(late) {
				continue
			}
			if err := s.Fire(ctx, d); err != nil {
				failed = true
				errs = append(errs, fmt.Errorf("%s of %s: %w", d.Kind, d.Entity, err))
				continue
			}
			fired[firing{d.Kind, d.Epoch}] = true
		}
		if failed {
			continue
		}
		keep := func(d Due) bool {
			return d.At.After(late) || s.Kinds[d.Kind] && !fired[firing{d.Kind, d.Epoch}]
		}
		if err := s.Store.Settle(ctx, g.Entity, g.ID, keep); err != nil {
			errs = append(errs, err)
		}
	}
	return "", len(guarded), errors.Join(errs...)
}
