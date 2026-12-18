package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// Triggers runs trigger steps' jobs on the table: build.TriggerStore.
type Triggers struct {
	Submissions
}

var _ build.TriggerStore = Triggers{}

// TriggerJob implements build.TriggerStore: the job, its step's trigger
// attributes, its build, and its build's pipeline's slug, each read
// strongly.
func (t Triggers) TriggerJob(ctx context.Context, id string) (build.TriggerJob, error) {
	j, err := get[Job](ctx, t.Table, JobKey(id))
	if err != nil {
		return build.TriggerJob{}, notFound(fmt.Errorf("job %s", id), err)
	}
	st, err := get[Step](ctx, t.Table, StepKey(j.BuildID, j.StepID))
	if err != nil {
		return build.TriggerJob{}, notFound(fmt.Errorf("job %s's step %s", id, j.StepID), err)
	}
	var step pipeline.Step
	if err := json.Unmarshal([]byte(st.Definition), &step); err != nil {
		return build.TriggerJob{}, fmt.Errorf("job %s's step %s: %w", id, j.StepID, err)
	}
	if step.Trigger == nil {
		return build.TriggerJob{}, fmt.Errorf("job %s's step %s is a %s step, not a trigger step", id, j.StepID, step.Kind)
	}
	b, err := get[Build](ctx, t.Table, BuildKey(j.BuildID))
	if err != nil {
		return build.TriggerJob{}, notFound(fmt.Errorf("job %s's build %s", id, j.BuildID), err)
	}
	p, err := get[Pipeline](ctx, t.Table, PipelineKey(b.PipelineID))
	if err != nil {
		return build.TriggerJob{}, notFound(fmt.Errorf("build %s's pipeline %s", b.ID, b.PipelineID), err)
	}
	return build.TriggerJob{
		ID: j.ID, State: j.State, Version: j.Version, Trigger: *step.Trigger, Label: step.Label,
		Build: build.TriggerBuild{ID: b.ID, Number: b.Number, PipelineSlug: p.Slug, Message: b.Message, Depth: b.TriggerDepth, Origin: b.Origin()},
	}, nil
}

// CreateChild implements build.TriggerStore: the child build's
// transaction ends with the job's move, so the child exists only if the
// job moved.
//
// The job's update takes the place of the receipt Create writes, so the
// transaction has as many actions as a submission of the same steps and
// meta-data, which the submission's own bounds keep within DynamoDB's
// 100.
func (t Triggers) CreateChild(ctx context.Context, child build.NewBuild, j build.TriggerJob, ev state.JobEvent) error {
	u, cond, err := t.move(j.State, j.Version, ev, "0")
	if err != nil {
		return fmt.Errorf("job %s: %w", j.ID, err)
	}
	at := 0
	_, err = t.create(ctx, child, nil, func(tx *store.Tx) {
		at = tx.Len()
		tx.Update(JobKey(j.ID), u.Set(expression.Name("triggered_build_id"), expression.Value(child.ID)), cond)
	})
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Index == at && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("job %s: %w", j.ID, build.ErrStale)
	}
	return err
}

// FailTrigger implements build.TriggerStore.
func (t Triggers) FailTrigger(ctx context.Context, j build.TriggerJob, reason string) error {
	u, cond, err := t.move(j.State, j.Version, state.JobTriggerFailed, "1")
	if err != nil {
		return fmt.Errorf("job %s: %w", j.ID, err)
	}
	return t.write(ctx, j.ID, u.Set(expression.Name("trigger_error"), expression.Value(reason)), cond)
}

// ResolveTrigger implements build.TriggerStore.
func (t Triggers) ResolveTrigger(ctx context.Context, id string, passed bool) error {
	j, err := get[Job](ctx, t.Table, JobKey(id))
	if err != nil {
		return notFound(fmt.Errorf("job %s", id), err)
	}
	if j.State != state.JobTriggered {
		return nil
	}
	exit := "1"
	if passed {
		exit = "0"
	}
	u, cond, err := t.move(j.State, j.Version, state.JobChildEnded, exit)
	if err != nil {
		return fmt.Errorf("job %s: %w", id, err)
	}
	return t.write(ctx, id, u, cond)
}

// ChildOf implements build.TriggerStore.
func (t Triggers) ChildOf(ctx context.Context, id string) (string, error) {
	j, err := get[Job](ctx, t.Table, JobKey(id))
	if err != nil {
		return "", notFound(fmt.Errorf("job %s", id), err)
	}
	return j.TriggeredBuild, nil
}

// move is a job's transition from `from` at version on ev, as the job
// machine gives it, finishing it with exit status exit when it ends, and
// the condition that it is still at version.
func (t Triggers) move(from state.JobState, version state.Version, ev state.JobEvent, exit string) (expression.UpdateBuilder, expression.ConditionBuilder, error) {
	to, _, err := state.Job.Next(from, ev)
	if err != nil {
		return expression.UpdateBuilder{}, expression.ConditionBuilder{}, err
	}
	u := t.Table.DeadlinesAt(expression.Set(expression.Name("state"), expression.Value(to)).
		Set(expression.Name(store.VersionAttribute), expression.Value(version.Next())), state.EntityJob, state.Job.Timers(from, to), nil)
	if state.Job.Terminal(to) {
		now := Time(time.Now())
		u = u.Set(expression.Name("ended_at"), expression.Value(now)).
			Set(expression.Name("finish"), expression.Value(JobFinish{ExitStatus: exit, FinishedAt: now}))
	}
	return u, expression.Name("state").Equal(expression.Value(from)).
		And(expression.Name(store.VersionAttribute).Equal(expression.Value(version))), nil
}

// write writes job id's update u under cond, as build.ErrStale when the
// job moved on.
func (t Triggers) write(ctx context.Context, id string, u expression.UpdateBuilder, cond expression.ConditionBuilder) error {
	err := t.Table.Write(ctx, new(store.Tx).Update(JobKey(id), u, cond))
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("job %s: %w", id, build.ErrStale)
	}
	return err
}

// notFound returns what as build.ErrNotFound when err is store.ErrNotFound,
// and wraps err otherwise.
func notFound(what, err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%w: %w", what, build.ErrNotFound)
	}
	return fmt.Errorf("%w: %w", what, err)
}
