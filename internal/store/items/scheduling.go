package items

import (
	"context"
	"errors"
	"strings"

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

// capacityCounter reads the counter at k, strongly consistent: its in_use,
// its limit, zero for none, and its rounds. A counter that doesn't exist
// reads as zeros.
func (s Scheduling) capacityCounter(ctx context.Context, k capacity.Key) (inUse, limit int, rounds uint64, err error) {
	it, err := s.Table.Get(ctx, CapacityKey(k), true)
	if errors.Is(err, store.ErrNotFound) {
		return 0, 0, 0, nil
	}
	if err != nil {
		return 0, 0, 0, err
	}
	c, err := Decode[struct {
		InUse  int    `dynamodbav:"in_use"`
		Limit  int    `dynamodbav:"limit"`
		Rounds uint64 `dynamodbav:"rounds"`
	}](it)
	return c.InUse, c.Limit, c.Rounds, err
}

// Queue implements scheduler.Store.
func (s Scheduling) Queue(ctx context.Context, queue string) (scheduler.Queue, error) {
	var q scheduler.Queue
	var err error
	if q.InUse, q.Limit, q.Rounds, err = s.capacityCounter(ctx, capacity.Key{Scope: capacity.ScopeQueue, ID: queue}); err != nil {
		return q, err
	}
	q.GlobalInUse, q.GlobalLimit, _, err = s.capacityCounter(ctx, capacity.Key{Scope: capacity.ScopeGlobal})
	return q, err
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
	inUse, limit, _, err := s.capacityCounter(ctx, capacity.Key{Scope: capacity.ScopePipeline, ID: pipeline})
	return limit > 0 && inUse >= limit, err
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
