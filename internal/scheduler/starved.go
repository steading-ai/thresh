package scheduler

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/timers"
)

// StarvedStore is what Starved reads.
type StarvedStore interface {
	// QueueIDs lists every queue's ID.
	QueueIDs(ctx context.Context) ([]string, error)
	// OldestRunnable returns when queue's longest-waiting runnable job
	// became runnable, whatever its priority, and false when queue has
	// none. It reads an index that lags its writes.
	OldestRunnable(ctx context.Context, queue string) (time.Time, bool, error)
}

// DefaultStarvedAfter is how long a queue's oldest runnable job may wait
// before the reconciler schedules a pass for the queue: twice the
// scheduler function's 60-second timeout. A job's becoming runnable
// enqueues a pass for its queue at once, and a pass ends within that
// timeout; a failed or lagging pass is retried within seconds, MaxRetries
// times. So a job that waited a whole pass beyond the one its own event
// asked for is waiting on a pass that was lost or dropped, or on capacity,
// for which one more pass is a cheap no-op.
const DefaultStarvedAfter = 2 * time.Minute

// Starved is the reconciler's step that enqueues a scheduling pass for
// every queue whose oldest runnable job has waited longer than After
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"; R16). It reads one
// item per queue, from the runnable_age index, and visits the queues in
// order of their IDs, limit at a time.
type Starved struct {
	Store    StarvedStore
	Enqueuer Enqueuer
	// After is the bound; DefaultStarvedAfter when zero.
	After time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	Log *slog.Logger
}

var _ timers.Step = (*Starved)(nil)

// Name implements timers.Step.
func (s *Starved) Name() string { return "starved_queues" }

// Sweep implements timers.Step: it visits up to limit queues whose IDs
// sort after cursor, and enqueues a pass, deduplicated by the queue and
// the sweep's time, for each whose oldest runnable job became runnable
// more than After ago.
func (s *Starved) Sweep(ctx context.Context, cursor string, limit int) (string, int, error) {
	ids, err := s.Store.QueueIDs(ctx)
	if err != nil {
		return cursor, 0, err
	}
	slices.Sort(ids)
	i, _ := slices.BinarySearch(ids, cursor)
	if i < len(ids) && ids[i] == cursor {
		i++
	}
	ids = ids[i:]
	more := len(ids) > limit
	if more {
		ids = ids[:limit]
	}
	now := s.now()
	after := s.After
	if after <= 0 {
		after = DefaultStarvedAfter
	}
	for n, q := range ids {
		since, ok, err := s.Store.OldestRunnable(ctx, q)
		if err != nil {
			return cursor, n, err
		}
		if !ok || now.Sub(since) <= after {
			continue
		}
		if err := s.Enqueuer.Enqueue(ctx, q, Dedup("starved", q, now.UTC().Format(time.RFC3339Nano))); err != nil {
			return cursor, n, err
		}
		s.log().WarnContext(ctx, "scheduling a pass for a starved queue", "queue", q, "runnable_since", since, "waited", now.Sub(since).String())
	}
	if !more || len(ids) == 0 {
		return "", len(ids), nil
	}
	return ids[len(ids)-1], len(ids), nil
}

func (s *Starved) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

func (s *Starved) log() *slog.Logger {
	if s.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return s.Log
}
