package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
)

// Observe reads what the native API's read procedures show: observe.Store.
type Observe struct {
	Table *store.Table
	// Blobs keeps the graphs past GraphInline.
	Blobs Blobs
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
	return s.job(ctx, j, map[string]pipeline.Step{})
}

// job is j as a reader sees it, with its step's key, label and kind read
// once into steps, by step ID.
func (s Observe) job(ctx context.Context, j Job, steps map[string]pipeline.Step) (observe.Job, error) {
	out := observe.Job{
		ID: j.ID, BuildID: j.BuildID, PipelineID: j.PipelineID, State: j.State, Attempt: j.Attempt,
		RetryOf: j.RetryOf, QueueID: j.QueueID, EnvID: j.EnvID, WaitReason: j.WaitReason, ConcurrencyGroup: j.ConcurrencyGroup,
		TriggeredBuild: j.TriggeredBuild, TriggerError: j.TriggerError,
	}
	def, ok := steps[j.StepID]
	if !ok {
		st, err := observeGet[Step](ctx, s.Table, StepKey(j.BuildID, j.StepID))
		if err != nil {
			return observe.Job{}, err
		}
		if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
			return observe.Job{}, fmt.Errorf("items: step %s: %w", st.ID, err)
		}
		steps[j.StepID] = def
	}
	out.StepKey, out.Label, out.Type = def.Key, def.Label, string(def.Kind)
	var err error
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
	return observeBuild(b)
}

func observeBuild(b Build) (observe.Build, error) {
	created, err := parseTime(b.CreatedAt)
	if err != nil {
		return observe.Build{}, err
	}
	started, err := parseTime(b.StartedAt)
	if err != nil {
		return observe.Build{}, err
	}
	finished, err := parseTime(b.FinishedAt)
	if err != nil {
		return observe.Build{}, err
	}
	return observe.Build{
		ID: b.ID, PipelineID: b.PipelineID, Number: b.Number, State: b.State,
		Commit: b.Commit, Branch: b.Branch, Message: b.Message, CreatedAt: created, Env: b.Env,
		StartedAt: started, FinishedAt: finished,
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

var _ observe.Lister = Observe{}

// Builds implements observe.Lister through the by_parent index, which
// lists a pipeline's builds by number. Its cursor is a build's number and
// ID.
func (s Observe) Builds(ctx context.Context, pipelineID, cursor string, limit int) ([]observe.BuildEntry, bool, error) {
	parent := "PIPELINE#" + pipelineID
	var start store.Item
	if cursor != "" {
		n, id, ok := strings.Cut(cursor, ".")
		if !ok || len(n) != 10 || id == "" {
			return nil, false, fmt.Errorf("%w: a build cursor", observe.ErrBadCursor)
		}
		start = store.Item{
			"pk": &types.AttributeValueMemberS{Value: BuildKey(id).PK}, "sk": &types.AttributeValueMemberS{Value: BuildKey(id).SK},
			parentPK: &types.AttributeValueMemberS{Value: parent}, parentSK: &types.AttributeValueMemberS{Value: "BUILD#" + n},
		}
	}
	page, next, err := s.Table.IndexPage(ctx, byParent, parentPK, parent, int32(limit), true, start)
	if err != nil {
		return nil, false, err
	}
	out := make([]observe.BuildEntry, 0, len(page))
	for _, it := range page {
		b, err := Decode[Build](it)
		if err != nil {
			return nil, false, err
		}
		ob, err := observeBuild(b)
		if err != nil {
			return nil, false, err
		}
		out = append(out, observe.BuildEntry{Build: ob, Cursor: N10(b.Number) + "." + b.ID})
	}
	return out, next != nil, nil
}

// Jobs implements observe.Lister through the by_parent index, which lists
// a build's jobs by step and attempt. Its cursor is a job's ID and its
// sort key there.
func (s Observe) Jobs(ctx context.Context, buildID, cursor string, limit int) ([]observe.JobEntry, bool, error) {
	parent := "BUILD#" + buildID
	var start store.Item
	if cursor != "" {
		id, sk, ok := strings.Cut(cursor, " ")
		if !ok || id == "" || !strings.HasPrefix(sk, "JOB#") {
			return nil, false, fmt.Errorf("%w: a job cursor", observe.ErrBadCursor)
		}
		start = store.Item{
			"pk": &types.AttributeValueMemberS{Value: JobKey(id).PK}, "sk": &types.AttributeValueMemberS{Value: JobKey(id).SK},
			parentPK: &types.AttributeValueMemberS{Value: parent}, parentSK: &types.AttributeValueMemberS{Value: sk},
		}
	}
	page, next, err := s.Table.IndexPage(ctx, byParent, parentPK, parent, int32(limit), false, start)
	if err != nil {
		return nil, false, err
	}
	steps := map[string]pipeline.Step{}
	out := make([]observe.JobEntry, 0, len(page))
	for _, it := range page {
		j, err := Decode[Job](it)
		if err != nil {
			return nil, false, err
		}
		oj, err := s.job(ctx, j, steps)
		if err != nil {
			return nil, false, err
		}
		out = append(out, observe.JobEntry{Job: oj, Cursor: j.ID + " " + j.Parent().SK})
	}
	return out, next != nil, nil
}

// Graph implements observe.Lister from the build's graph item.
func (s Observe) Graph(ctx context.Context, buildID string) (observe.Graph, error) {
	gi, err := observeGet[BuildGraph](ctx, s.Table, BuildGraphKey(buildID))
	if err != nil {
		return observe.Graph{}, err
	}
	raw, err := gi.graph(ctx, s.Blobs)
	if err != nil {
		return observe.Graph{}, err
	}
	out := observe.Graph{Graph: &dag.Graph{}, Latest: map[dag.ID][]string{}}
	if err := json.Unmarshal(raw, out.Graph); err != nil {
		return observe.Graph{}, fmt.Errorf("items: graph of build %s: %w", buildID, err)
	}
	for i, n := range gi.Nodes {
		for _, j := range n.Jobs {
			out.Latest[dag.ID(i)] = append(out.Latest[dag.ID(i)], j.ID)
		}
	}
	return out, nil
}
