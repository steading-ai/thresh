package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/domain/capacity"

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
	// Retrier sends the retry of a pass that failed or ended lagging.
	Retrier Retrier
	Waiting Waiting
	// Timers arms BackoffTimer for a queue whose pass its backend's
	// backoff stopped, and MonthTimer for the next month when the
	// spending limit stopped one.
	Timers timers.Timers
	// Activity sums the activity shards, strongly consistent, for an
	// activity check, which arms the reconciler's schedule, every
	// ReconcileEvery, through Schedules while it is positive, and deletes
	// the schedule once it is zero, arming one final pass ReconcileEvery
	// later through Timers.
	Activity       func(context.Context) (int, error)
	Schedules      timers.Schedules
	ReconcileEvery time.Duration
	// DeadLetterQueue is the name of the scheduling queue's dead-letter
	// queue, whose messages the handler also receives: an activity check
	// there is sent to the scheduling queue again with a new
	// deduplication ID, since one lost could leave the reconciler
	// disarmed with nothing to arm it, and a scheduling pass is dropped,
	// since the queue's next event, or the reconciler's sweep of starved
	// queues (Starved), schedules it again
	// (docs/adr/0003-events-and-deadlines.md, "Scheduling
	// serialization").
	DeadLetterQueue string
	Log             *slog.Logger
}

// MaxRetries bounds the retries in a row of a queue's pass that fails or
// ends lagging: with the first, a pass runs as many times as the
// scheduling queue's redrive policy receives a message,
// defs.Scheduling.MaxReceives.
const MaxRetries = 4

// Handle runs one pass for each queue the batch names, in the order the
// batch first names it, however many of its messages name that queue.
//
// A pass that fails, or ends with pipelines the runnable index still
// didn't show, is acknowledged and retried with a new message for its
// queue, deduplicated by its first message's ID, which no other send
// uses, so the queue's deduplication interval doesn't drop it. Reporting
// it as a batch item failure instead would hold the queue's message
// group, and every later pass for the queue, for the queue's visibility
// timeout (docs/adr/0003-events-and-deadlines.md, "Scheduling
// serialization"). The retry carries how many passes in a row it
// retries, from the fewest any of the queue's messages carry, so an
// event's own message starts the count again; past MaxRetries it is
// dropped, and the reconciler's sweep of starved queues schedules the
// queue again.
//
// An activity check that fails, or a retry that can't be sent, reports
// its messages as batch item failures, and so does every message after
// them: a FIFO queue's messages must be retried in order
// (https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html).
// A message that names no queue is logged and dropped, since retrying it
// can't succeed.
func (h *Handler) Handle(ctx context.Context, ev events.SQSEvent) (events.SQSEventResponse, error) {
	if len(ev.Records) > 0 && h.deadLetter(ev.Records[0]) {
		return h.redrive(ctx, ev), nil
	}
	var (
		order []string
		ids   = map[string][]string{}
		retry = map[string]int{}
	)
	for _, r := range ev.Records {
		m, err := Decode(r.Body)
		if err != nil {
			h.log().ErrorContext(ctx, "dropping a scheduling message", "message", r.MessageId, "error", err.Error())
			continue
		}
		if n, ok := retry[m.QueueID]; !ok || m.Retry < n {
			retry[m.QueueID] = m.Retry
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
				failed = h.fail(ctx, Message{QueueID: q, Retry: retry[q]}, ids[q][0], err)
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

// fail handles m's pass, run for message id, ending with err. It reports
// whether m's messages must be reported as batch item failures: those of
// an activity check, and those of a pass whose retry can't be sent or, with
// no Retrier, isn't.
func (h *Handler) fail(ctx context.Context, m Message, id string, err error) bool {
	if m.QueueID == ActivityGroup {
		h.log().WarnContext(ctx, "activity check to be retried", "error", err.Error())
		return true
	}
	if h.Retrier == nil {
		h.log().WarnContext(ctx, "scheduling pass to be retried", "queue", m.QueueID, "error", err.Error())
		return true
	}
	if m.Retry >= MaxRetries {
		h.log().WarnContext(ctx, "scheduling pass dropped after its retries; the reconciler's sweep schedules the queue again",
			"queue", m.QueueID, "retries", m.Retry, "error", err.Error())
		return false
	}
	h.log().WarnContext(ctx, "scheduling pass to be retried", "queue", m.QueueID, "retry", m.Retry+1, "error", err.Error())
	next := Message{QueueID: m.QueueID, Retry: m.Retry + 1}
	if err := h.Retrier.Retry(ctx, next, Dedup(id, "retry")); err != nil {
		h.log().WarnContext(ctx, "scheduling pass retry not sent; its messages return to the queue", "queue", m.QueueID, "error", err.Error())
		return true
	}
	return false
}

// run runs one pass for queue, as message id asked. It marks queue
// waiting before the pass reads anything, so an environment ending while
// the pass runs schedules queue again, and settles it only after a pass
// that left nothing a limit, the backend or the index turned away. A pass
// the backend's backoff stopped arms BackoffTimer for when it ends, and
// one the spending limit stopped arms MonthTimer for the next month,
// whose ledger starts from nothing.
func (h *Handler) run(ctx context.Context, queue, id string) error {
	if queue == ActivityGroup {
		return h.check(ctx)
	}
	if err := h.Waiting.Wait(ctx, queue); err != nil {
		return err
	}
	// Read before the pass, so a refusal by the month the pass began in
	// arms the month after it, even when the pass ends after midnight.
	began := h.Scheduler.now()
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
	if res.Limit == capacity.ScopeSpending {
		month, start := NextMonth(began)
		if err := h.Timers.Arm(ctx, MonthTimer, month, start.Unix(), start); err != nil {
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

// check is an activity check: it arms the reconciler while any build or
// environment hasn't ended, and disarms it once none is left, after one
// final pass. Both are idempotent, so a check repeated changes nothing
// but when the final pass runs.
func (h *Handler) check(ctx context.Context) error {
	if h.Activity == nil || h.Schedules == nil || h.Timers == nil {
		return fmt.Errorf("scheduler: an activity check needs the activity shards, the schedules and the timers")
	}
	n, err := h.Activity(ctx)
	if err != nil {
		return err
	}
	h.log().InfoContext(ctx, "activity check", "activity", n)
	if n > 0 {
		return timers.ArmReconciler(ctx, h.Schedules, h.ReconcileEvery)
	}
	return timers.DisarmReconciler(ctx, h.Schedules, h.Timers, h.now().Add(h.ReconcileEvery))
}

// deadLetter reports whether r came from the dead-letter queue: an
// event-source mapping delivers one queue's messages in a batch, named by
// the queue's ARN, whose last part is its name.
func (h *Handler) deadLetter(r events.SQSMessage) bool {
	return h.DeadLetterQueue != "" && strings.HasSuffix(r.EventSourceARN, ":"+h.DeadLetterQueue)
}

// redrive handles a batch of dead letters: each activity check is sent
// again, deduplicated by its dead letter's message ID, which is new each
// time a check dead-letters, and reported as a failure if that send
// fails; any other message is logged and dropped.
func (h *Handler) redrive(ctx context.Context, ev events.SQSEvent) events.SQSEventResponse {
	var resp events.SQSEventResponse
	for _, r := range ev.Records {
		m, err := Decode(r.Body)
		if err != nil || m.QueueID != ActivityGroup {
			h.log().ErrorContext(ctx, "dropping a dead-lettered scheduling message", "message", r.MessageId, "body", r.Body)
			continue
		}
		if err := h.Enqueuer.Enqueue(ctx, ActivityGroup, Dedup(r.MessageId, "redrive")); err != nil {
			h.log().WarnContext(ctx, "activity check to be sent again", "message", r.MessageId, "error", err.Error())
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: r.MessageId})
		}
	}
	return resp
}

func (h *Handler) log() *slog.Logger {
	if h.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Log
}

// now is the scheduler's clock, or time.Now without a scheduler.
func (h *Handler) now() time.Time {
	if h.Scheduler == nil {
		return time.Now()
	}
	return h.Scheduler.now()
}
