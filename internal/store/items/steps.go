package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
)

// Steps reads and changes a build's steps on the table: step.Store.
type Steps struct {
	Table *store.Table
	// Blobs keeps the graphs past GraphInline.
	Blobs Blobs
}

var _ step.Store = Steps{}

// stepGet reads the item at key into a T, strongly consistent, wrapping
// step.ErrNotFound when there is none.
func stepGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("items: %s: %w", key, step.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// Job implements step.Store.
func (s Steps) Job(ctx context.Context, id string) (step.Job, error) {
	j, err := stepGet[Job](ctx, s.Table, JobKey(id))
	return step.Job{ID: j.ID, BuildID: j.BuildID}, err
}

// EnvJob implements step.Store.
func (s Steps) EnvJob(ctx context.Context, envID string) (string, error) {
	e, err := stepGet[Environment](ctx, s.Table, EnvironmentKey(envID))
	if err != nil {
		return "", err
	}
	if e.JobID == "" {
		return "", fmt.Errorf("items: environment %s holds no job: %w", envID, step.ErrNotFound)
	}
	return e.JobID, nil
}

// Steps implements step.Store: the step whose ID is idOrKey, read
// directly, or else every step of the build whose key is.
func (s Steps) Steps(ctx context.Context, buildID, idOrKey string) ([]step.Step, error) {
	var found []Step
	it, err := s.Table.Get(ctx, StepKey(buildID, idOrKey), true)
	switch {
	case err == nil:
		st, err := Decode[Step](it)
		if err != nil {
			return nil, err
		}
		found = append(found, st)
	case !errors.Is(err, store.ErrNotFound):
		return nil, err
	default:
		its, err := s.Table.Range(ctx, BuildKey(buildID).PK, StepKey(buildID, "").SK)
		if err != nil {
			return nil, err
		}
		for _, it := range its {
			st, err := Decode[Step](it)
			if err != nil {
				return nil, err
			}
			var def pipeline.Step
			if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
				return nil, fmt.Errorf("items: step %s: %w", st.ID, err)
			}
			if def.Key == idOrKey {
				found = append(found, st)
			}
		}
	}
	if len(found) == 0 {
		return nil, nil
	}
	nodes, err := s.stepNodes(ctx, buildID, found)
	if err != nil {
		return nil, err
	}
	out := make([]step.Step, 0, len(found))
	for _, st := range found {
		var def pipeline.Step
		if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
			return nil, fmt.Errorf("items: step %s: %w", st.ID, err)
		}
		var jobs []build.Job
		for _, js := range nodes {
			for _, j := range js {
				if j.StepID == st.ID {
					jobs = append(jobs, j)
				}
			}
		}
		out = append(out, step.Step{ID: st.ID, BuildID: buildID, Def: def, Definition: st.Definition, Jobs: jobs})
	}
	return out, nil
}

// stepNodes reads the latest attempts of the jobs of the graph nodes
// steps name, by node: the graph item and those nodes' jobs alone, a
// matrix or parallel step's siblings with it, or,
// when a step names no node, every job of the build's snapshot.
func (s Steps) stepNodes(ctx context.Context, buildID string, steps []Step) (map[dag.ID][]build.Job, error) {
	if slices.ContainsFunc(steps, func(st Step) bool { return st.Node == nil }) {
		snap, err := Builds{Table: s.Table, Blobs: s.Blobs}.Snapshot(ctx, buildID)
		return snap.Jobs, err
	}
	gi, err := buildGet[BuildGraph](ctx, s.Table, BuildGraphKey(buildID))
	if err != nil {
		return nil, err
	}
	var named []GraphNode
	var ids []dag.ID
	for _, st := range steps {
		switch {
		case *st.Node < 0:
			return nil, fmt.Errorf("items: step %s names node %d", st.ID, *st.Node)
		case *st.Node >= len(gi.Nodes):
			// An upload writes its steps before the graph that adds their
			// nodes commits: such a step isn't the build's yet, and has
			// no jobs.
			continue
		}
		if !slices.Contains(ids, dag.ID(*st.Node)) {
			ids = append(ids, dag.ID(*st.Node))
			named = append(named, gi.Nodes[*st.Node])
		}
	}
	jobs, err := Builds{Table: s.Table}.jobs(ctx, named)
	if err != nil {
		return nil, fmt.Errorf("build %s: %w", buildID, err)
	}
	out := make(map[dag.ID][]build.Job, len(ids))
	for i, id := range ids {
		if out[id], err = nodeJobs(named[i], jobs); err != nil {
			return nil, fmt.Errorf("build %s: %w", buildID, err)
		}
	}
	return out, nil
}

// rescheduled are the states of a job no environment was reserved for
// yet, which a priority change reschedules.
var rescheduled = []state.JobState{state.JobPending, state.JobWaiting, state.JobBlocked, state.JobLimiting, state.JobLimited, state.JobRunnable}

// Update implements step.Store: the step's definition, conditioned on the
// one read, the receipt, and, for a priority, each of its latest
// attempts' jobs. A job no environment was reserved for is conditioned on
// its state and version and moves its version on, with a runnable one's
// place in the runnable indexes moved too; any other job's priority is
// set alone, for a retry of it to copy.
func (s Steps) Update(ctx context.Context, c step.Change) error {
	def, err := json.Marshal(c.Def)
	if err != nil {
		return err
	}
	tx := new(store.Tx).Update(StepKey(c.Step.BuildID, c.Step.ID),
		expression.Set(expression.Name("definition"), expression.Value(string(def))),
		expression.Name("definition").Equal(expression.Value(c.Step.Definition)))
	if c.Priority != nil {
		priority := int32(*c.Priority)
		for _, bj := range c.Step.Jobs {
			if !slices.Contains(rescheduled, bj.State) {
				tx.Update(JobKey(bj.ID), expression.Set(expression.Name("priority"), expression.Value(priority)),
					expression.AttributeExists(expression.Name("id")))
				continue
			}
			j, err := stepGet[Job](ctx, s.Table, JobKey(bj.ID))
			if err != nil {
				return err
			}
			if j.State != bj.State {
				return fmt.Errorf("items: job %s: %w", j.ID, step.ErrStale)
			}
			j.Priority = priority
			// The version moves on, so a write that read the job before
			// this one, such as a plan making it runnable from its old
			// priority, fails and reads it again.
			u := expression.Set(expression.Name("priority"), expression.Value(j.Priority)).
				Set(expression.Name(store.VersionAttribute), expression.Value(j.Version.Next()))
			if j.State == state.JobRunnable {
				u = u.Set(expression.Name("runnable_sk"), expression.Value(j.runnableSK()))
			}
			tx.Update(JobKey(j.ID), u, expression.Name("state").Equal(expression.Value(j.State)).
				And(expression.Name(store.VersionAttribute).Equal(expression.Value(j.Version))))
		}
	}
	if c.Receipt != nil {
		tx.Receipt(c.Receipt)
	}
	err = s.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && (txErr.Code == store.CodeConditionalCheckFailed || txErr.Retryable()) {
		return fmt.Errorf("items: step %s: %w", c.Step.ID, step.ErrStale)
	}
	return err
}
