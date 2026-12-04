package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// Observe reads what the native API's read procedures show: observe.Store.
type Observe struct {
	Table *store.Table
}

var _ observe.Store = Observe{}

// observeGet reads the item at key into a T, strongly consistent,
// wrapping observe.ErrNotFound when there is none.
func observeGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("items: %s: %w", key, observe.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// Job implements observe.Store.
func (s Observe) Job(ctx context.Context, id string) (observe.Job, error) {
	j, err := observeGet[Job](ctx, s.Table, JobKey(id))
	if err != nil {
		return observe.Job{}, err
	}
	out := observe.Job{
		ID: j.ID, BuildID: j.BuildID, PipelineID: j.PipelineID, State: j.State, Attempt: j.Attempt,
		RetryOf: j.RetryOf, QueueID: j.QueueID, EnvID: j.EnvID,
	}
	st, err := observeGet[Step](ctx, s.Table, StepKey(j.BuildID, j.StepID))
	if err != nil {
		return observe.Job{}, err
	}
	var def pipeline.Step
	if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
		return observe.Job{}, fmt.Errorf("items: step %s: %w", st.ID, err)
	}
	out.StepKey, out.Label, out.Type = def.Key, def.Label, string(def.Kind)
	if out.StartedAt, err = agentTime(j.StartedAt); err != nil {
		return observe.Job{}, err
	}
	if out.FinishReceivedAt, err = parseTime(j.FinishReceivedAt); err != nil {
		return observe.Job{}, err
	}
	if out.EndedAt, err = parseTime(j.EndedAt); err != nil {
		return observe.Job{}, err
	}
	if f := j.Finish; f != nil {
		if out.FinishedAt, err = agentTime(f.FinishedAt); err != nil {
			return observe.Job{}, err
		}
		if n, err := strconv.Atoi(f.ExitStatus); err == nil {
			out.ExitStatus = &n
		}
	}
	return out, nil
}

// agentTime parses a time the agent reported, in RFC 3339 with any
// precision.
func agentTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("items: time %q: %w", s, err)
	}
	return t, nil
}

// Build implements observe.Store.
func (s Observe) Build(ctx context.Context, id string) (observe.Build, error) {
	b, err := observeGet[Build](ctx, s.Table, BuildKey(id))
	if err != nil {
		return observe.Build{}, err
	}
	created, err := parseTime(b.CreatedAt)
	if err != nil {
		return observe.Build{}, err
	}
	return observe.Build{
		ID: b.ID, PipelineID: b.PipelineID, Number: b.Number, State: b.State,
		Commit: b.Commit, Branch: b.Branch, Message: b.Message, CreatedAt: created,
	}, nil
}

// Pipeline implements observe.Store.
func (s Observe) Pipeline(ctx context.Context, id string) (observe.Pipeline, error) {
	p, err := observeGet[Pipeline](ctx, s.Table, PipelineKey(id))
	return observe.Pipeline{ID: p.ID, Slug: p.Slug}, err
}

// PipelineBySlug implements observe.Store.
func (s Observe) PipelineBySlug(ctx context.Context, slug string) (observe.Pipeline, error) {
	g, err := observeGet[struct {
		ID string `dynamodbav:"id"`
	}](ctx, s.Table, pipelineSlugKey(slug))
	if err != nil {
		return observe.Pipeline{}, err
	}
	return s.Pipeline(ctx, g.ID)
}
