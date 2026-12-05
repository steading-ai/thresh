package scheduler

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/timers"
)

// Waiting keeps the set of queues with runnable jobs that a limit turned
// away, which the end of an environment schedules again: Wait adds queue
// and Settle removes it (provision.Store).
type Waiting interface {
	Wait(ctx context.Context, queue string) error
	Settle(ctx context.Context, queue string) error
}

// Handler is the scheduler function: it runs passes for the "schedule
// queue Q" messages the scheduling queue delivers
// (docs/adr/0003-events-and-deadlines.md, "Scheduling serialization").
type Handler struct {
	Scheduler *Scheduler
	// Enqueuer schedules another pass for a queue whose pass stopped at
	// the Burst cap.
	Enqueuer Enqueuer
	Waiting  Waiting
	// Timers arms BackoffTimer for a queue whose pass its backend's
	// backoff stopped.
	Timers timers.Timers
	Log    *slog.Logger
}

// Handle runs one pass for each queue the batch names, in the order the
// batch first names it, however many of its messages name that queue. A
// queue whose pass fails, or ends with pipelines the runnable index still
// didn't show, reports its messages as batch item failures, and so does
// every message after them: a FIFO queue's messages must be retried in
// order (https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html).
// A message that names no queue is logged and dropped, since retrying it
// can't succeed.
func (h *Handler) Handle(ctx context.Context, ev events.SQSEvent) (events.SQSEventResponse, error) {
	var (
		order []string
		ids   = map[string][]string{}
	)
	for _, r := range ev.Records {
		m, err := Decode(r.Body)
		if err != nil {
			h.log().ErrorContext(ctx, "dropping a scheduling message", "message", r.MessageId, "error", err.Error())
			continue
		}
		if _, ok := ids[m.QueueID]; !ok {
			order = append(order, m.QueueID)
		}
		ids[m.QueueID] = append(ids[m.QueueID], r.MessageId)
	}
	var resp events.SQSEventResponse
	failed := false
	for _, q := range order {
		if !failed {
			if err := h.run(ctx, q, ids[q][0]); err != nil {
				h.log().WarnContext(ctx, "scheduling pass to be retried", "queue", q, "error", err.Error())
				failed = true
			}
		}
		if failed {
			for _, id := range ids[q] {
				resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: id})
			}
		}
	}
	return resp, nil
}

// run runs one pass for queue, as message id asked. It marks queue
// waiting before the pass reads anything, so an environment ending while
// the pass runs schedules queue again, and settles it only after a pass
// that left nothing a limit, the backend or the index turned away. A pass
// the backend's backoff stopped arms BackoffTimer for when it ends.
func (h *Handler) run(ctx context.Context, queue, id string) error {
	if err := h.Waiting.Wait(ctx, queue); err != nil {
		return err
	}
	res, err := h.Scheduler.Pass(ctx, queue)
	if err != nil {
		return err
	}
	h.log().InfoContext(ctx, "scheduling pass", "queue", queue, "reserved", res.Reserved, "limit", string(res.Limit),
		"capped", res.Capped, "blocked", res.Blocked, "backoff_until", res.BackoffUntil, "lagging", len(res.Lagging))
	if res.Limit == "" && !res.Blocked && res.BackoffUntil.IsZero() && !res.Capped {
		if err := h.Waiting.Settle(ctx, queue); err != nil {
			return err
		}
	}
	if !res.BackoffUntil.IsZero() {
		if err := h.Timers.Arm(ctx, BackoffTimer, queue, res.BackoffUntil.Unix(), res.BackoffUntil); err != nil {
			return err
		}
	}
	if res.Capped {
		if err := h.Enqueuer.Enqueue(ctx, queue, Dedup(id, "capped")); err != nil {
			return err
		}
	}
	if len(res.Lagging) > 0 {
		return fmt.Errorf("the runnable index didn't show pipelines %v", res.Lagging)
	}
	return nil
}

func (h *Handler) log() *slog.Logger {
	if h.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Log
}
