package scheduler_test

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/scheduler"
)

// queue is an in-memory queue with its counters, share items and runnable
// jobs, implementing scheduler.Store and scheduler.Reserver with the
// reservation's conditions.
type queue struct {
	mu          sync.Mutex
	id          string
	rounds      uint64
	inUse       int
	limit       int
	globalInUse int
	globalLimit int
	// spendable is how many more reservations the spending limit admits,
	// or none left once it reaches zero; negative for no spending limit.
	spendable int
	// pipeLimit and pipeInUse are the pipelines' counters.
	pipeLimit map[string]int
	pipeInUse map[string]int
	shares    map[string]*scheduler.Share
	// runnable holds each pipeline's runnable jobs, first served first.
	runnable map[string][]scheduler.Head
	// served lists the reserved jobs in order, with the round of each.
	served []served
	// hidden is how many of each pipeline's newest heads the index
	// doesn't show yet, and ghosts are heads it still shows after they
	// were taken.
	hidden map[string]int
	ghosts map[string][]scheduler.Head
	// seq numbers the jobs added, in scheduled_at order.
	seq int
	// marks records each Mark that changed a share item.
	marks []mark
	// backoff is the queue's backoff_until.
	backoff time.Time
}

type mark struct {
	Pipeline string
	Eligible bool
	Since    uint64
}

type served struct {
	Job      string
	Pipeline string
	Round    uint64
}

func newQueue(limit, global int) *queue {
	return &queue{
		id: "q", limit: limit, globalLimit: global, spendable: -1,
		pipeLimit: map[string]int{}, pipeInUse: map[string]int{},
		shares: map[string]*scheduler.Share{}, runnable: map[string][]scheduler.Head{},
		hidden: map[string]int{}, ghosts: map[string][]scheduler.Head{},
	}
}

// add makes n jobs of pipeline runnable at priority, scheduled after every
// job added before.
func (q *queue) add(pipeline string, n int, priority int32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	sh := q.share(pipeline)
	for range n {
		q.seq++
		seq := q.seq
		id := fmt.Sprintf("%s-%06d", pipeline, seq)
		q.runnable[pipeline] = append(q.runnable[pipeline], scheduler.Head{
			Job:         provision.Job{ID: id, QueueID: q.id, PipelineID: pipeline, State: state.JobRunnable, Version: state.First},
			Priority:    priority,
			ScheduledAt: fmt.Sprintf("2026-01-01T00:00:00.%06d", seq),
		})
		sh.Runnable++
	}
	slices.SortStableFunc(q.runnable[pipeline], func(a, b scheduler.Head) int { return int(b.Priority - a.Priority) })
}

func (q *queue) share(pipeline string) *scheduler.Share {
	sh, ok := q.shares[pipeline]
	if !ok {
		sh = &scheduler.Share{PipelineID: pipeline}
		q.shares[pipeline] = sh
	}
	return sh
}

// release ends one environment of pipeline, as the release transaction
// does.
func (q *queue) release(pipeline string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inUse--
	q.globalInUse--
	q.pipeInUse[pipeline]--
	q.share(pipeline).Envs--
}

func (q *queue) Queue(context.Context, string) (scheduler.Queue, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return scheduler.Queue{Rounds: q.rounds, InUse: q.inUse, Limit: q.limit, GlobalInUse: q.globalInUse, GlobalLimit: q.globalLimit, BackoffUntil: q.backoff}, nil
}

func (q *queue) Shares(context.Context, string) ([]scheduler.Share, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]scheduler.Share, 0, len(q.shares))
	for _, sh := range q.shares {
		out = append(out, *sh)
	}
	slices.SortFunc(out, func(a, b scheduler.Share) int { return cmp.Compare(a.PipelineID, b.PipelineID) })
	return out, nil
}

func (q *queue) Heads(_ context.Context, _, pipeline string, n int) ([]scheduler.Head, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	visible := q.runnable[pipeline][:max(0, len(q.runnable[pipeline])-q.hidden[pipeline])]
	all := append(slices.Clone(q.ghosts[pipeline]), visible...)
	return all[:min(n, len(all))], nil
}

func (q *queue) PipelineFull(_ context.Context, pipeline string) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	l := q.pipeLimit[pipeline]
	return l > 0 && q.pipeInUse[pipeline] >= l, nil
}

func (q *queue) Mark(_ context.Context, _, pipeline string, eligible bool, round uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	sh, ok := q.shares[pipeline]
	switch {
	case !ok:
	case eligible && !sh.Eligible && sh.Since <= round:
		sh.Eligible, sh.Since = true, round
		q.marks = append(q.marks, mark{pipeline, true, round})
	case !eligible && sh.Eligible:
		sh.Eligible = false
		q.marks = append(q.marks, mark{pipeline, false, sh.Since})
	}
	return nil
}

func (q *queue) Forget(_ context.Context, _, pipeline string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if sh, ok := q.shares[pipeline]; ok && sh.Envs == 0 && sh.Runnable == 0 {
		delete(q.shares, pipeline)
	}
	return nil
}

// ReserveRound checks the reservation's conditions in the transaction's
// order and applies its effects.
func (q *queue) ReserveRound(_ context.Context, j provision.Job, round uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	limit := func(k capacity.Key) error {
		return fmt.Errorf("%w: %w", provision.ErrLimit, &capacity.LimitReached{Key: k})
	}
	switch {
	case q.globalInUse >= q.globalLimit:
		return limit(capacity.Key{Scope: capacity.ScopeGlobal})
	case q.spendable == 0:
		return limit(capacity.Key{Scope: capacity.ScopeSpending})
	case q.limit > 0 && q.inUse >= q.limit:
		return limit(capacity.Key{Scope: capacity.ScopeQueue, ID: q.id})
	case q.pipeLimit[j.PipelineID] > 0 && q.pipeInUse[j.PipelineID] >= q.pipeLimit[j.PipelineID]:
		return limit(capacity.Key{Scope: capacity.ScopePipeline, ID: j.PipelineID})
	}
	jobs := q.runnable[j.PipelineID]
	i := slices.IndexFunc(jobs, func(h scheduler.Head) bool { return h.Job.ID == j.ID && h.Job.Version == j.Version })
	if i < 0 {
		return provision.ErrStale
	}
	sh := q.share(j.PipelineID)
	if sh.Since > round {
		return provision.ErrRound
	}
	q.runnable[j.PipelineID] = slices.Delete(jobs, i, i+1)
	q.inUse++
	q.globalInUse++
	if q.spendable > 0 {
		q.spendable--
	}
	q.pipeInUse[j.PipelineID]++
	q.rounds++
	sh.Envs++
	sh.Runnable--
	sh.Since = round
	q.served = append(q.served, served{Job: j.ID, Pipeline: j.PipelineID, Round: round})
	return nil
}

func (q *queue) servedPipelines() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]string, len(q.served))
	for i, s := range q.served {
		out[i] = s.Pipeline
	}
	return out
}
