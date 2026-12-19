package items

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/store"
)

// runnablePipelineIndex lists a queue's runnable jobs by pipeline, in
// dispatch order.
const runnablePipelineIndex = "runnable_pipeline"

// Scheduling implements scheduler.Store on the table.
type Scheduling struct {
	Table *store.Table
}

var _ scheduler.Store = Scheduling{}

var _ scheduler.StarvedStore = Scheduling{}

// runnableAgeIndex lists a queue's runnable jobs by when each became
// runnable (docs/data-model.md, "runnable_age").
const runnableAgeIndex = "runnable_age"

// QueueIDs implements scheduler.StarvedStore: the queues of every cluster,
// from the by_parent index.
func (s Scheduling) QueueIDs(ctx context.Context) ([]string, error) {
	c := Config{Table: s.Table}
	clusters, err := c.Clusters(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, cl := range clusters {
		qs, err := c.Queues(ctx, cl.ID)
		if err != nil {
			return nil, err
		}
		for _, q := range qs {
			out = append(out, q.ID)
		}
	}
	return out, nil
}

// OldestRunnable implements scheduler.StarvedStore with a one-item query
// of the runnable_age index.
func (s Scheduling) OldestRunnable(ctx context.Context, queue string) (time.Time, bool, error) {
	its, err := s.Table.Index(ctx, runnableAgeIndex, "runnable_pk", RunnablePartition(queue), 1)
	if err != nil || len(its) == 0 {
		return time.Time{}, false, err
	}
	j, err := Decode[Job](its[0])
	if err != nil {
		return time.Time{}, false, err
	}
	at, err := parseTime(j.RunnableAt)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("items: job %s: runnable_at: %w", j.ID, err)
	}
	return at, true, nil
}

// capacityCounter is what a pass reads of a capacity counter: its in_use,
// its limit, zero for none, its rounds, and when its backend stops
// refusing new environments.
type capacityCounter struct {
	InUse        int    `dynamodbav:"in_use"`
	Limit        int    `dynamodbav:"limit"`
	Rounds       uint64 `dynamodbav:"rounds"`
	BackoffUntil string `dynamodbav:"backoff_until"`
}

// counter reads the counter at k, strongly consistent. A counter that
// doesn't exist reads as zeros.
func (s Scheduling) counter(ctx context.Context, k capacity.Key) (capacityCounter, error) {
	it, err := s.Table.Get(ctx, CapacityKey(k), true)
	if errors.Is(err, store.ErrNotFound) {
		return capacityCounter{}, nil
	}
	if err != nil {
		return capacityCounter{}, err
	}
	c, err := Decode[capacityCounter](it)
	return c, err
}

var _ capacity.UsageStore = Scheduling{}

// Counter implements capacity.UsageStore.
func (s Scheduling) Counter(ctx context.Context, k capacity.Key) (int, int, error) {
	c, err := s.counter(ctx, k)
	return c.InUse, c.Limit, err
}

// Waiting implements capacity.UsageStore, from the queue's fair-share
// items, read strongly consistent.
func (s Scheduling) Waiting(ctx context.Context, queue string) (map[string]int, error) {
	shares, err := s.Shares(ctx, queue)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(shares))
	for _, sh := range shares {
		out[sh.PipelineID] = sh.Runnable
	}
	return out, nil
}

// Queue implements scheduler.Store.
func (s Scheduling) Queue(ctx context.Context, queue string) (scheduler.Queue, error) {
	qc, err := s.counter(ctx, capacity.Key{Scope: capacity.ScopeQueue, ID: queue})
	if err != nil {
		return scheduler.Queue{}, err
	}
	gc, err := s.counter(ctx, capacity.Key{Scope: capacity.ScopeGlobal})
	if err != nil {
		return scheduler.Queue{}, err
	}
	q := scheduler.Queue{Rounds: qc.Rounds, InUse: qc.InUse, Limit: qc.Limit, GlobalInUse: gc.InUse, GlobalLimit: gc.Limit}
	if qc.BackoffUntil != "" {
		if q.BackoffUntil, err = time.Parse(time.RFC3339Nano, qc.BackoffUntil); err != nil {
			return q, fmt.Errorf("queue %s: backoff_until: %w", queue, err)
		}
	}
	return q, nil
}

// Shares implements scheduler.Store.
func (s Scheduling) Shares(ctx context.Context, queue string) ([]scheduler.Share, error) {
	its, err := s.Table.Range(ctx, SharePartition(queue), sharePrefix)
	if err != nil {
		return nil, err
	}
	out := make([]scheduler.Share, 0, len(its))
	for _, it := range its {
		k, err := store.KeyOf(it)
		if err != nil {
			return nil, err
		}
		sh, err := Decode[Share](it)
		if err != nil {
			return nil, err
		}
		pipeline, _ := strings.CutPrefix(k.SK, sharePrefix)
		out = append(out, scheduler.Share{PipelineID: pipeline, Envs: sh.Envs, Runnable: sh.Runnable, Since: sh.Since, Eligible: sh.Eligible})
	}
	return out, nil
}

// Heads implements scheduler.Store, from the runnable_pipeline index.
func (s Scheduling) Heads(ctx context.Context, queue, pipeline string, n int) ([]scheduler.Head, error) {
	its, err := s.Table.Index(ctx, runnablePipelineIndex, "runnable_ppk", RunnablePipelinePartition(queue, pipeline), int32(n))
	if err != nil {
		return nil, err
	}
	out := make([]scheduler.Head, 0, len(its))
	for _, it := range its {
		j, err := Decode[Job](it)
		if err != nil {
			return nil, err
		}
		out = append(out, scheduler.Head{Job: ProvisionJob(j), Priority: j.Priority, ScheduledAt: j.ScheduledAt, UploadOrder: j.UploadOrder})
	}
	return out, nil
}

// PipelineFull implements scheduler.Store.
func (s Scheduling) PipelineFull(ctx context.Context, pipeline string) (bool, error) {
	c, err := s.counter(ctx, capacity.Key{Scope: capacity.ScopePipeline, ID: pipeline})
	return c.Limit > 0 && c.InUse >= c.Limit, err
}

// Mark implements scheduler.Store with the plain updates of
// docs/adr/0005-capacity-and-scheduling.md, "since": each is conditioned
// on the flag it changes, and marking eligible also on no later round
// having served the pipeline, so it never moves since back.
func (s Scheduling) Mark(ctx context.Context, queue, pipeline string, eligible bool, round uint64) error {
	flag := expression.Name("eligible")
	var upd expression.UpdateBuilder
	var cond expression.ConditionBuilder
	if eligible {
		upd = expression.Set(flag, expression.Value(true)).Set(expression.Name("since"), expression.Value(round))
		cond = expression.AttributeNotExists(flag).Or(flag.Equal(expression.Value(false))).
			And(expression.AttributeNotExists(expression.Name("since")).Or(expression.Name("since").LessThanEqual(expression.Value(round))))
	} else {
		upd = expression.Set(flag, expression.Value(false))
		cond = flag.Equal(expression.Value(true))
	}
	_, err := s.Table.Update(ctx, ShareKey(queue, pipeline), upd, cond)
	return ignoreUnchanged(err)
}

// Forget implements scheduler.Store.
func (s Scheduling) Forget(ctx context.Context, queue, pipeline string) error {
	zero := func(n string) expression.ConditionBuilder {
		return expression.AttributeNotExists(expression.Name(n)).Or(expression.Name(n).Equal(expression.Value(0)))
	}
	var tx store.Tx
	tx.Delete(ShareKey(queue, pipeline), zero("envs").And(zero("runnable")))
	return ignoreUnchanged(s.Table.Write(ctx, &tx))
}

// ignoreUnchanged treats a failed condition, or an item that's gone, as
// the success of a write another writer made unnecessary.
func ignoreUnchanged(err error) error {
	var cond *store.ConditionError
	var tx *store.TxError
	switch {
	case errors.As(err, &cond), errors.Is(err, store.ErrNotFound):
		return nil
	case errors.As(err, &tx) && tx.Code == store.CodeConditionalCheckFailed:
		return nil
	}
	return err
}
