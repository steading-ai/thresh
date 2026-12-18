package items

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Jobs keeps job attempts in the table: job.Store.
type Jobs struct {
	Table *store.Table
}

var _ job.Store = Jobs{}

// get reads the item at key into a T, strongly consistent.
func get[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		var zero T
		return zero, fmt.Errorf("%s: %w", key, job.ErrNotFound)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return Decode[T](it)
}

// Job implements job.Store.
func (s Jobs) Job(ctx context.Context, id string) (job.Job, error) {
	j, err := get[Job](ctx, s.Table, JobKey(id))
	if err != nil {
		return job.Job{}, err
	}
	out := job.Job{
		ID: j.ID, BuildID: j.BuildID, StepID: j.StepID, PipelineID: j.PipelineID, QueueID: j.QueueID, EnvID: j.EnvID,
		Attempt: j.Attempt, Priority: j.Priority, State: j.State, Version: j.Version, StartedAt: j.StartedAt,
		TimeoutMinutes: j.TimeoutMinutes, TimeoutCapMinutes: j.TimeoutCapMinutes,
	}
	if j.StartReceivedAt != "" {
		if out.StartReceivedAt, err = parseTime(j.StartReceivedAt); err != nil {
			return job.Job{}, fmt.Errorf("job %s: start_received_at: %w", id, err)
		}
	}
	if p := j.Promise; p != nil {
		out.Promise = &job.Promise{ExitStatus: p.ExitStatus, Reason: p.Reason}
	}
	if f := j.Finish; f != nil {
		out.Finish = &job.Finish{
			ExitStatus: f.ExitStatus, Signal: f.Signal, SignalReason: f.SignalReason,
			FinishedAt: f.FinishedAt, ChunksFailedCount: f.ChunksFailedCount,
		}
	}
	return out, nil
}

// Env implements job.Store.
func (s Jobs) Env(ctx context.Context, id string) (job.Env, error) {
	e, err := get[Environment](ctx, s.Table, EnvironmentKey(id))
	if err != nil {
		return job.Env{}, err
	}
	return job.Env{ID: e.ID, JobID: e.JobID, State: e.State, AgentID: e.AgentID}, nil
}

// Context implements job.Store.
func (s Jobs) Context(ctx context.Context, j job.Job, env job.Env) (job.Context, error) {
	b, err := get[Build](ctx, s.Table, BuildKey(j.BuildID))
	if err != nil {
		return job.Context{}, err
	}
	p, err := get[Pipeline](ctx, s.Table, PipelineKey(b.PipelineID))
	if err != nil {
		return job.Context{}, err
	}
	st, err := get[Step](ctx, s.Table, StepKey(j.BuildID, j.StepID))
	if err != nil {
		return job.Context{}, err
	}
	c := job.Context{
		Pipeline: job.Pipeline{
			ID: p.ID, Slug: p.Slug, Repository: p.Repository, Provider: p.Provider, DefaultBranch: p.DefaultBranch,
			Timeouts: job.Timeouts{DefaultMinutes: p.DefaultTimeout, MaximumMinutes: p.MaximumTimeout},
		},
		Build: job.Build{ID: b.ID, Number: b.Number, Commit: b.Commit, Branch: b.Branch, Message: b.Message},
	}
	if err := json.Unmarshal([]byte(st.Definition), &c.Step); err != nil {
		return job.Context{}, fmt.Errorf("step %s of build %s: %w", j.StepID, j.BuildID, err)
	}
	if j.QueueID != "" {
		q, err := get[Queue](ctx, s.Table, QueueKey(j.QueueID))
		if err != nil {
			return job.Context{}, err
		}
		c.Queue = q.domain()
	}
	if env.AgentID != "" {
		a, err := get[Agent](ctx, s.Table, AgentKey(env.AgentID))
		if err != nil {
			return job.Context{}, err
		}
		c.AgentName = a.Name
	}
	return c, nil
}

// Acquire implements job.Store in one transaction: the job's move,
// conditioned on its version and environment, the environment's update
// that ends its acquire window, conditioned on its being bound, and the
// increment of its queue's and pipeline's
// executing counters, which the first one creates.
func (s Jobs) Acquire(ctx context.Context, j job.Job, f job.Fields) error {
	version := expression.Name(store.VersionAttribute)
	timers := state.Job.Timers(j.State, state.JobAcquired)
	u := expression.Set(expression.Name("state"), expression.Value(state.JobAcquired)).
		Set(expression.Name("acquired_at"), expression.Value(Time(f.AcquiredAt))).
		Set(version, expression.Value(j.Version.Next()))
	if f.TimeoutMinutes > 0 {
		u = u.Set(expression.Name("timeout_minutes"), expression.Value(f.TimeoutMinutes))
	}
	if f.TimeoutCapMinutes > 0 {
		u = u.Set(expression.Name("timeout_cap_minutes"), expression.Value(f.TimeoutCapMinutes))
	}
	tx := new(store.Tx).
		Update(JobKey(j.ID), s.Table.Deadlines(u, state.EntityJob, timers),
			version.Equal(expression.Value(j.Version)).And(expression.Name("env_id").Equal(expression.Value(j.EnvID))))
	tx.Update(EnvironmentKey(j.EnvID), s.Table.Deadlines(expression.UpdateBuilder{}, state.EntityEnvironment, timers),
		expression.Name("state").Equal(expression.Value(state.EnvBound)))
	for _, k := range executingScopes(j.QueueID, j.PipelineID) {
		tx.Update(ExecutingKey(k), counted(expression.Add(expression.Name(inUse), expression.Value(1))), expression.ConditionBuilder{})
	}
	err := s.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && (txErr.Code == store.CodeConditionalCheckFailed || txErr.Retryable()) {
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	}
	return err
}

// Transition implements job.Store. A move from acquired, running,
// canceling or timing out into a terminal state decrements the job's
// queue's and pipeline's executing counters in the same transaction, and
// a move out of runnable takes the job out of the runnable indexes and
// its pipeline's runnable count in its queue.
func (s Jobs) Transition(ctx context.Context, j job.Job, to state.JobState, f job.Fields) error {
	version := expression.Name(store.VersionAttribute)
	timers := state.Job.Timers(j.State, to)
	var at map[state.TimerKind]time.Time
	if !f.TimeoutDue.IsZero() {
		at = map[state.TimerKind]time.Time{state.JobTimeoutTimer: f.TimeoutDue}
	}
	u := s.Table.DeadlinesAt(expression.Set(expression.Name("state"), expression.Value(to)).
		Set(version, expression.Value(j.Version.Next())), state.EntityJob, timers, at)
	if state.Job.Terminal(to) {
		u = u.Set(expression.Name("ended_at"), expression.Value(Time(time.Now())))
	}
	leaving := j.State == state.JobRunnable && to != state.JobRunnable
	if leaving {
		u = runnableRemove(u)
	}
	if f.StartedAt != "" {
		u = u.Set(expression.Name("started_at"), expression.Value(f.StartedAt)).
			Set(expression.Name("start_received_at"), expression.Value(Time(f.StartReceivedAt)))
	}
	if f.Finish != nil {
		u = u.Set(expression.Name("finish"), expression.Value(JobFinish{
			ExitStatus: f.Finish.ExitStatus, Signal: f.Finish.Signal, SignalReason: f.Finish.SignalReason,
			FinishedAt: f.Finish.FinishedAt, ChunksFailedCount: f.Finish.ChunksFailedCount,
		})).Set(expression.Name("finish_received_at"), expression.Value(Time(f.FinishReceivedAt)))
	}
	tx := new(store.Tx).Update(JobKey(j.ID), u,
		expression.AttributeExists(expression.Name("pk")).And(version.Equal(expression.Value(j.Version))))
	if leaving && j.PipelineID != "" {
		tx.Update(ShareKey(j.QueueID, j.PipelineID), shareRunnable(-1), expression.ConditionBuilder{})
	}
	if executing(j.State) && state.Job.Terminal(to) {
		for _, k := range executingScopes(j.QueueID, j.PipelineID) {
			// Unconditional: the counter limits nothing, so a count off by
			// one must not hold the job back; the job's version makes the
			// decrement happen once, and capacity.Audit reports drift.
			tx.Update(ExecutingKey(k), counted(expression.Add(expression.Name(inUse), expression.Value(-1))), expression.ConditionBuilder{})
		}
	}
	err := s.Table.Write(ctx, tx)
	var txErr *store.TxError
	switch {
	case errors.As(err, &txErr) && txErr.Index == 0 && txErr.Code == store.CodeConditionalCheckFailed && len(txErr.Current) == 0:
		return fmt.Errorf("job %s: %w", j.ID, job.ErrNotFound)
	case errors.As(err, &txErr) && (txErr.Index == 0 && txErr.Code == store.CodeConditionalCheckFailed || txErr.Retryable()):
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	}
	return err
}

// Retime implements job.Store: the job's timeout_minutes, and, with a due
// time, its job_timeout deadline armed again at it, conditioned on the
// job's version.
func (s Jobs) Retime(ctx context.Context, j job.Job, minutes int, due time.Time) error {
	_, err := s.Table.Transition(ctx, JobKey(j.ID), j.Version, func(m *store.Mutation) {
		m.Update = expression.Set(expression.Name("timeout_minutes"), expression.Value(minutes))
		if !due.IsZero() {
			m.Update = s.Table.ArmAt(m.Update, state.JobTimeoutTimer, due)
		}
	})
	var stale store.ErrStale
	switch {
	case errors.As(err, &stale):
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	case errors.Is(err, store.ErrNotFound):
		return fmt.Errorf("job %s: %w", j.ID, job.ErrNotFound)
	}
	return err
}

// Promise implements job.Store: the job's promise, conditioned on its
// version.
func (s Jobs) Promise(ctx context.Context, j job.Job, p job.Promise) error {
	_, err := s.Table.Transition(ctx, JobKey(j.ID), j.Version, func(m *store.Mutation) {
		m.Update = expression.Set(expression.Name("promise"), expression.Value(JobPromise{ExitStatus: p.ExitStatus, Reason: p.Reason}))
	})
	var stale store.ErrStale
	switch {
	case errors.As(err, &stale):
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	case errors.Is(err, store.ErrNotFound):
		return fmt.Errorf("job %s: %w", j.ID, job.ErrNotFound)
	}
	return err
}

// CaptureError implements job.Store: the report, created only if the job
// has none with its key, and the job's count of reports, raised only while
// it is under quota, in one transaction.
func (s Jobs) CaptureError(ctx context.Context, jobID string, e job.CapturedError, quota int) error {
	item := CapturedError{
		JobID: jobID, ReportKey: e.Key, Code: e.Code, Message: e.Message, ReceivedAt: Time(e.ReceivedAt),
	}
	if !e.Timestamp.IsZero() {
		item.Timestamp = Time(e.Timestamp)
	}
	it, err := Encode(item)
	if err != nil {
		return err
	}
	count := expression.Name("captured_errors")
	tx := new(store.Tx).
		Put(it, expression.AttributeNotExists(expression.Name("pk"))).
		Update(JobKey(jobID), expression.Add(count, expression.Value(1)),
			expression.AttributeExists(expression.Name("pk")).
				And(expression.Or(expression.AttributeNotExists(count), count.LessThan(expression.Value(quota)))))
	err = s.Table.Write(ctx, tx)
	var txErr *store.TxError
	switch {
	case errors.As(err, &txErr) && txErr.Index == 0 && txErr.Code == store.CodeConditionalCheckFailed:
		return nil
	case errors.As(err, &txErr) && txErr.Index == 1 && txErr.Code == store.CodeConditionalCheckFailed && len(txErr.Current) == 0:
		return fmt.Errorf("job %s: %w", jobID, job.ErrNotFound)
	case errors.As(err, &txErr) && txErr.Index == 1 && txErr.Code == store.CodeConditionalCheckFailed:
		return fmt.Errorf("job %s: %w", jobID, job.ErrQuota)
	case errors.As(err, &txErr) && txErr.Retryable():
		return fmt.Errorf("job %s: %w", jobID, job.ErrStale)
	}
	return err
}

// CapturedErrors implements job.Store.
func (s Jobs) CapturedErrors(ctx context.Context, jobID string) ([]job.CapturedError, error) {
	its, err := s.Table.Range(ctx, JobKey(jobID).PK, "ERROR#")
	if err != nil {
		return nil, err
	}
	out := make([]job.CapturedError, 0, len(its))
	for _, it := range its {
		e, err := Decode[CapturedError](it)
		if err != nil {
			return nil, err
		}
		c := job.CapturedError{Key: e.ReportKey, Code: e.Code, Message: e.Message}
		if c.ReceivedAt, err = parseTime(e.ReceivedAt); err != nil {
			return nil, fmt.Errorf("job %s: report %s: %w", jobID, e.ReportKey, err)
		}
		if e.Timestamp != "" {
			if c.Timestamp, err = parseTime(e.Timestamp); err != nil {
				return nil, fmt.Errorf("job %s: report %s: %w", jobID, e.ReportKey, err)
			}
		}
		out = append(out, c)
	}
	// Reports received in the same millisecond, the stored times'
	// resolution, are ordered by key.
	slices.SortStableFunc(out, func(a, b job.CapturedError) int {
		return cmp.Or(a.ReceivedAt.Compare(b.ReceivedAt), cmp.Compare(a.Key, b.Key))
	})
	return out, nil
}
