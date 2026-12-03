package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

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
		ID: j.ID, BuildID: j.BuildID, StepID: j.StepID, PipelineID: j.PipelineID, EnvID: j.EnvID,
		Attempt: j.Attempt, Priority: j.Priority, State: j.State, Version: j.Version, StartedAt: j.StartedAt,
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
		Pipeline: job.Pipeline{ID: p.ID, Slug: p.Slug, Repository: p.Repository, Provider: p.Provider, DefaultBranch: p.DefaultBranch},
		Build:    job.Build{ID: b.ID, Number: b.Number, Commit: b.Commit, Branch: b.Branch, Message: b.Message},
	}
	if err := json.Unmarshal([]byte(st.Definition), &c.Step); err != nil {
		return job.Context{}, fmt.Errorf("step %s of build %s: %w", j.StepID, j.BuildID, err)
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
// conditioned on its version and environment, and a check that the
// environment is bound.
func (s Jobs) Acquire(ctx context.Context, j job.Job, f job.Fields) error {
	version := expression.Name(store.VersionAttribute)
	tx := new(store.Tx).
		Update(JobKey(j.ID),
			expression.Set(expression.Name("state"), expression.Value(state.JobAcquired)).
				Set(expression.Name("acquired_at"), expression.Value(Time(f.AcquiredAt))).
				Set(version, expression.Value(j.Version.Next())),
			version.Equal(expression.Value(j.Version)).And(expression.Name("env_id").Equal(expression.Value(j.EnvID)))).
		ConditionCheck(EnvironmentKey(j.EnvID), expression.Name("state").Equal(expression.Value(state.EnvBound)))
	err := s.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && (txErr.Code == store.CodeConditionalCheckFailed || txErr.Retryable()) {
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	}
	return err
}

// Transition implements job.Store.
func (s Jobs) Transition(ctx context.Context, j job.Job, to state.JobState, f job.Fields) error {
	_, err := s.Table.Transition(ctx, JobKey(j.ID), j.Version, func(m *store.Mutation) {
		u := expression.Set(expression.Name("state"), expression.Value(to))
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
		m.Update = u
	})
	var stale store.ErrStale
	if errors.As(err, &stale) {
		return fmt.Errorf("job %s: %w", j.ID, job.ErrStale)
	}
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("job %s: %w", j.ID, job.ErrNotFound)
	}
	return err
}
