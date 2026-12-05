package handlers

import (
	"context"
	"errors"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/scheduler"
)

// WaitingQueues lists the queues with runnable jobs a limit turned away
// (provision.Store).
type WaitingQueues interface {
	Waiting(ctx context.Context) ([]string, error)
}

// Scheduling registers the events that can change a queue's
// schedulability, each of which enqueues a scheduling pass for the queues
// it concerns (docs/adr/0003-events-and-deadlines.md, "Scheduling
// serialization"):
//   - a job entering runnable, for its queue;
//   - an environment ending, which releases its capacity, for its queue
//     and every waiting queue, since the global limit it released may
//     admit any of them;
//   - a queue created, or its limit changed, for the queue;
//   - a pipeline's limit changed, for every waiting queue;
//   - the global environment limit or the spending limit raised, for
//     every waiting queue. A lowered limit admits nothing new, and the
//     counter's other writes, every reservation and release, change no
//     limit, so neither enqueues a pass.
//
// Each pass's deduplication ID is derived from the record and the queue,
// so a record delivered twice enqueues each pass once.
func Scheduling(reg *reactor.Registry, enq scheduler.Enqueuer, waiting WaitingQueues) {
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.QueueID != "" && cur.State == state.JobRunnable && (!hadOld || old.State != state.JobRunnable)
	}, func(ctx context.Context, c reactor.Change) error {
		return enqueue(ctx, enq, c, c.New.(provision.Job).QueueID)
	})
	reg.Register(reactor.EntityEnvironment, func(c reactor.Change) bool {
		old, hadOld, cur, ok := envs(c)
		return ok && state.Env.Terminal(cur.State) && hadOld && !state.Env.Terminal(old.State)
	}, func(ctx context.Context, c reactor.Change) error {
		qs, err := waiting.Waiting(ctx)
		if err != nil {
			return err
		}
		return enqueue(ctx, enq, c, append([]string{c.New.(provision.Env).QueueID}, qs...)...)
	})
	reg.Register(reactor.EntityQueue, func(c reactor.Change) bool {
		old, hadOld := c.Old.(config.Queue)
		cur, ok := c.New.(config.Queue)
		return ok && (!hadOld || old.Limit != cur.Limit)
	}, func(ctx context.Context, c reactor.Change) error {
		return enqueue(ctx, enq, c, c.New.(config.Queue).ID)
	})
	everyWaiting := func(ctx context.Context, c reactor.Change) error {
		qs, err := waiting.Waiting(ctx)
		if err != nil {
			return err
		}
		return enqueue(ctx, enq, c, qs...)
	}
	reg.Register(reactor.EntityPipeline, func(c reactor.Change) bool {
		old, hadOld := c.Old.(config.Pipeline)
		cur, ok := c.New.(config.Pipeline)
		return ok && hadOld && old.Limit != cur.Limit
	}, everyWaiting)
	reg.Register(reactor.EntityCapacity, func(c reactor.Change) bool {
		// An absent limit refuses every reservation, so any limit
		// raises it.
		old, _ := c.Old.(capacity.Global)
		cur, ok := c.New.(capacity.Global)
		return ok && cur.Limit > old.Limit
	}, everyWaiting)
	reg.Register(reactor.EntityOrgConfig, func(c reactor.Change) bool {
		old, hadOld := c.Old.(config.OrgConfig)
		cur, ok := c.New.(config.OrgConfig)
		return ok && hadOld && config.SpendingRaised(old.SpendingMicros, cur.SpendingMicros)
	}, everyWaiting)
}

// enqueue enqueues a pass for each distinct non-empty queue, deduplicated
// by c's record.
func enqueue(ctx context.Context, enq scheduler.Enqueuer, c reactor.Change, queues ...string) error {
	seen := map[string]bool{}
	var errs []error
	for _, q := range queues {
		if q == "" || seen[q] {
			continue
		}
		seen[q] = true
		errs = append(errs, enq.Enqueue(ctx, q, scheduler.Dedup(c.Key.PK, c.Key.SK, c.Sequence, q)))
	}
	return errors.Join(errs...)
}
