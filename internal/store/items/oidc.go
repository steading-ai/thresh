package items

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// BuildSource is the build_source of a build its record names no source
// for: one submitted through the API.
const BuildSource = "api"

// OIDC implements oidc.Jobs on the table.
type OIDC struct {
	Table *store.Table
}

var _ oidc.Jobs = OIDC{}

// Job implements oidc.Jobs: the job, its build, pipeline, step, queue and
// cluster, and the agent its environment registered, read strongly
// consistent. Only a missing job wraps oidc.ErrNotFound; a job whose
// records are missing is an error.
func (s OIDC) Job(ctx context.Context, id string) (oidc.Job, error) {
	it, err := s.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return oidc.Job{}, fmt.Errorf("items: job %s: %w", id, oidc.ErrNotFound)
	}
	if err != nil {
		return oidc.Job{}, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return oidc.Job{}, err
	}
	b, err := get[Build](ctx, s.Table, BuildKey(j.BuildID))
	if err != nil {
		return oidc.Job{}, err
	}
	p, err := get[Pipeline](ctx, s.Table, PipelineKey(j.PipelineID))
	if err != nil {
		return oidc.Job{}, err
	}
	st, err := get[Step](ctx, s.Table, StepKey(j.BuildID, j.StepID))
	if err != nil {
		return oidc.Job{}, err
	}
	var def pipeline.Step
	if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
		return oidc.Job{}, fmt.Errorf("items: step %s of build %s: %w", j.StepID, j.BuildID, err)
	}
	out := oidc.Job{
		ID: j.ID, PipelineID: p.ID, PipelineSlug: p.Slug,
		BuildID: b.ID, BuildNumber: b.Number, BuildBranch: b.Branch, BuildCommit: b.Commit, BuildSource: cmp.Or(b.Source, BuildSource),
		StepKey: def.Key, ClusterID: j.ClusterID, QueueID: j.QueueID, Audiences: p.OIDCAudiences,
	}
	if j.ClusterID != "" {
		c, err := get[Cluster](ctx, s.Table, ClusterKey(j.ClusterID))
		if err != nil {
			return oidc.Job{}, err
		}
		out.ClusterName = c.Name
	}
	if j.QueueID != "" {
		q, err := get[Queue](ctx, s.Table, QueueKey(j.QueueID))
		if err != nil {
			return oidc.Job{}, err
		}
		out.QueueKey = q.QueueKey
	}
	if j.EnvID != "" {
		e, err := get[Environment](ctx, s.Table, EnvironmentKey(j.EnvID))
		if err != nil {
			return oidc.Job{}, err
		}
		if e.AgentID != "" {
			a, err := get[Agent](ctx, s.Table, AgentKey(e.AgentID))
			if err != nil {
				return oidc.Job{}, err
			}
			out.AgentID = a.ID
			out.AgentTags = tags(a.MetaData)
		}
	}
	return out, nil
}

// tags are an agent's `name=value` meta-data by name.
func tags(md []string) map[string]string {
	out := map[string]string{}
	for _, t := range md {
		if name, value, ok := strings.Cut(t, "="); ok && name != "" {
			out[name] = value
		}
	}
	return out
}
