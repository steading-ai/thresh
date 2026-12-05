package scheduler

import (
	"context"
	"strconv"

	"github.com/steading-ai/thresh/internal/timers"
)

// BackoffTimer is the timer a pass arms for a queue whose backend refuses
// new environments, due when the queue's backoff ends
// (docs/adr/0005-capacity-and-scheduling.md, "Fairness", check 4). Its
// epoch is the backoff's end in Unix seconds. It guards no item's
// deadline, so the reconciler doesn't sweep it: a firing that is lost
// leaves the queue waiting until another event schedules a pass for it,
// such as an environment ending or a job becoming runnable.
const BackoffTimer timers.Kind = "queue_backoff"

// Counters reads a queue's counters: Store's Queue.
type Counters interface {
	Queue(ctx context.Context, queue string) (Queue, error)
}

// Backoff is the handler of BackoffTimer: it enqueues a pass for the
// queue, deduplicated by the queue and the backoff's end, while that is
// still the queue's backoff. A firing for a backoff a later refusal
// replaced is stale, and the later backoff's own timer schedules the pass.
func Backoff(counters Counters, enq Enqueuer) timers.Handler {
	return timers.Handler{
		Epoch: func(ctx context.Context, queue string) (int64, error) {
			q, err := counters.Queue(ctx, queue)
			if err != nil || q.BackoffUntil.IsZero() {
				return 0, err
			}
			return q.BackoffUntil.Unix(), nil
		},
		Fire: func(ctx context.Context, f timers.Fired) error {
			return enq.Enqueue(ctx, f.Entity, Dedup(string(BackoffTimer), f.Entity, strconv.FormatInt(f.Epoch, 10)))
		},
	}
}
