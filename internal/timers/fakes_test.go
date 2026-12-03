package timers_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/timers"
)

// entities holds each entity's epoch for one deadline kind, and records
// each deadline applied, as a conditional write on the epoch would.
type entities struct {
	mu      sync.Mutex
	epochs  map[string]int64
	applied []timers.Fired
}

func newEntities() *entities { return &entities{epochs: map[string]int64{}} }

func (e *entities) arm(entity string) int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.epochs[entity]++
	return e.epochs[entity]
}

func (e *entities) handler() timers.Handler {
	return timers.Handler{
		Epoch: func(_ context.Context, entity string) (int64, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.epochs[entity], nil
		},
		Fire: func(_ context.Context, f timers.Fired) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			// The write is conditioned on the epoch, and moves it on.
			if e.epochs[f.Entity] != f.Epoch {
				return nil
			}
			e.epochs[f.Entity]++
			e.applied = append(e.applied, f)
			return nil
		},
	}
}

func (e *entities) Applied() []timers.Fired {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.applied)
}

// armed records what a Timers was asked to do.
type armed struct{ calls []string }

func (a *armed) Arm(_ context.Context, kind timers.Kind, entityID string, epoch int64, at time.Time) error {
	a.calls = append(a.calls, fmt.Sprintf("arm %s %s %d %s", kind, entityID, epoch, at.Format(time.TimeOnly)))
	return nil
}

func (a *armed) Disarm(_ context.Context, kind timers.Kind, entityID string) error {
	a.calls = append(a.calls, fmt.Sprintf("disarm %s %s", kind, entityID))
	return nil
}

// stuck is a reconciler step that never moves past its cursor.
type stuck struct{ calls int }

func (s *stuck) Name() string { return "stuck" }

func (s *stuck) Sweep(_ context.Context, cursor string, _ int) (string, int, error) {
	s.calls++
	return cursor, 0, nil
}

// schedules keeps schedules by name, as Scheduler does.
type schedules struct {
	byName  map[string]string
	created int
}

func (s *schedules) EnsureRate(_ context.Context, name string, every time.Duration, input string) error {
	if _, ok := s.byName[name]; !ok {
		s.created++
	}
	s.byName[name] = fmt.Sprintf("rate %s %s", every, input)
	return nil
}

func (s *schedules) Delete(_ context.Context, name string) error {
	delete(s.byName, name)
	return nil
}

// clock is a test clock that only moves when told to.
type clock struct{ now time.Time }

func (c *clock) Now() time.Time          { return c.now }
func (c *clock) Advance(d time.Duration) { c.now = c.now.Add(d) }

// items is a reconciler step over a sorted list of keys, which takes
// cost of the clock per item. A key in healthy is read but needs no
// repair, so it isn't counted as handled, as a filtered index page isn't;
// a sweep whose page starts at failAt fails.
type items struct {
	name    string
	keys    []string
	clock   *clock
	cost    time.Duration
	healthy map[string]bool
	failAt  string
	seen    []string
	calls   int
}

func (it *items) Name() string {
	if it.name == "" {
		return "items"
	}
	return it.name
}

func (it *items) Sweep(_ context.Context, cursor string, limit int) (string, int, error) {
	it.calls++
	start := 0
	if cursor != "" {
		start = slices.Index(it.keys, cursor) + 1
	}
	// One page of the underlying index holds at most 2 items, so a sweep
	// takes several calls to fill the reconciler's page.
	if start < len(it.keys) && it.keys[start] == it.failAt {
		return "", 0, errors.New("a poison item")
	}
	end := min(start+limit, start+2, len(it.keys))
	handled := 0
	for _, k := range it.keys[start:end] {
		it.clock.Advance(it.cost)
		if it.healthy[k] {
			continue
		}
		it.seen = append(it.seen, k)
		handled++
	}
	if end == len(it.keys) {
		return "", handled, nil
	}
	return it.keys[end-1], handled, nil
}
