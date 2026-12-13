package scheduler

import (
	"context"
	"time"

	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/timers"
)

// MonthTimer is the timer a pass the spending limit stopped arms for the
// start of the next calendar month in UTC, when that month's ledger
// starts from nothing (docs/capacity.md, "Spending"). Its entity is the
// month, yyyy-mm, and its epoch the month's start in Unix seconds, so
// every refusal in a month arms the same timer. Like BackoffTimer it
// guards no item's deadline, so the reconciler doesn't sweep it.
const MonthTimer timers.Kind = "spending_month"

// NextMonth is the month after the one now falls in, yyyy-mm, and its
// start.
func NextMonth(now time.Time) (string, time.Time) {
	y, m, _ := now.UTC().Date()
	start := time.Date(y, m+1, 1, 0, 0, 0, 0, time.UTC)
	return spending.Month(start), start
}

// Waiters lists the queues a limit turned away: items.Provisioning's
// Waiting.
type Waiters interface {
	Waiting(ctx context.Context) ([]string, error)
}

// MonthStart is the handler of MonthTimer: it enqueues a pass for every
// waiting queue, deduplicated by the month and the queue, so a firing
// delivered again schedules nothing new. A month's epoch is its start,
// so every firing of a readable month is current; an unreadable one is
// dropped.
func MonthStart(waiters Waiters, enq Enqueuer) timers.Handler {
	return timers.Handler{
		Epoch: func(_ context.Context, month string) (int64, error) {
			start, err := time.Parse("2006-01", month)
			if err != nil {
				return 0, nil //nolint:nilerr // a month that can't be read is never current
			}
			return start.Unix(), nil
		},
		Fire: func(ctx context.Context, f timers.Fired) error {
			queues, err := waiters.Waiting(ctx)
			if err != nil {
				return err
			}
			for _, q := range queues {
				if err := enq.Enqueue(ctx, q, Dedup(string(MonthTimer), f.Entity, q)); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
