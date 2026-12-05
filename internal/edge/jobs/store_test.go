package jobs_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// memStore is job.Store in memory, enforcing versions as the table does.
type memStore struct {
	mu          sync.Mutex
	jobs        map[string]job.Job
	envs        map[string]job.Env
	ctx         job.Context
	transitions map[string]int
	reports     map[string][]job.CapturedError
}

func newMemStore() *memStore {
	return &memStore{
		jobs: map[string]job.Job{}, envs: map[string]job.Env{}, transitions: map[string]int{}, reports: map[string][]job.CapturedError{},
		ctx: job.Context{
			Pipeline: job.Pipeline{ID: "p1", Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "main"},
			Build:    job.Build{ID: "b1", Number: 42, Commit: "abc123", Branch: "main", Message: "Fix it"},
			Step: pipeline.Step{
				Kind: pipeline.KindCommand, Key: "test", Label: ":test:",
				Command: &pipeline.Command{Command: "make test"}, Env: map[string]string{"FOO": "bar", "BUILDKITE_REPO": "overridden"},
				Agents: map[string]string{"queue": "linux"}, ArtifactPaths: []string{"out/*.log"},
				Plugins: []any{map[string]any{"docker#v5.0.0": map[string]any{"image": "golang"}}},
			},
			Queue:     config.Queue{ID: "q1", Key: "linux"},
			AgentName: "thresh-%hostname",
		},
	}
}

// seed adds job jobID in js, bound to environment envID in es.
func (m *memStore) seed(envID string, es state.EnvState, jobID string, js state.JobState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.envs[envID] = job.Env{ID: envID, JobID: jobID, State: es, AgentID: "agent-" + envID}
	m.jobs[jobID] = job.Job{ID: jobID, BuildID: "b1", StepID: "s1", PipelineID: "p1", EnvID: envID, Attempt: 1, State: js, Version: state.First}
}

func (m *memStore) job(id string) job.Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobs[id]
}

func (m *memStore) set(id string, s state.JobState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	j.State, j.Version = s, j.Version.Next()
	m.jobs[id] = j
}

func (m *memStore) Job(_ context.Context, id string) (job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return job.Job{}, fmt.Errorf("job %s: %w", id, job.ErrNotFound)
	}
	return j, nil
}

func (m *memStore) Env(_ context.Context, id string) (job.Env, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.envs[id]
	if !ok {
		return job.Env{}, fmt.Errorf("env %s: %w", id, job.ErrNotFound)
	}
	return e, nil
}

func (m *memStore) Context(context.Context, job.Job, job.Env) (job.Context, error) { return m.ctx, nil }

func (m *memStore) Acquire(_ context.Context, j job.Job, _ job.Fields) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.jobs[j.ID]
	if cur.Version != j.Version || cur.EnvID != j.EnvID || m.envs[j.EnvID].State != state.EnvBound {
		return job.ErrStale
	}
	cur.State, cur.Version = state.JobAcquired, cur.Version.Next()
	m.jobs[j.ID] = cur
	m.transitions[j.ID]++
	return nil
}

func (m *memStore) Transition(_ context.Context, j job.Job, to state.JobState, f job.Fields) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.jobs[j.ID]
	if cur.Version != j.Version {
		return job.ErrStale
	}
	cur.State, cur.Version = to, cur.Version.Next()
	if f.StartedAt != "" {
		cur.StartedAt = f.StartedAt
	}
	if f.Finish != nil {
		cur.Finish = f.Finish
	}
	m.jobs[j.ID] = cur
	m.transitions[j.ID]++
	return nil
}

func (m *memStore) Retime(_ context.Context, j job.Job, minutes int, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.jobs[j.ID]
	if cur.Version != j.Version {
		return job.ErrStale
	}
	cur.TimeoutMinutes, cur.Version = minutes, cur.Version.Next()
	m.jobs[j.ID] = cur
	return nil
}

func (m *memStore) Promise(_ context.Context, j job.Job, p job.Promise) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.jobs[j.ID]
	if cur.Version != j.Version {
		return job.ErrStale
	}
	cur.Promise, cur.Version = &p, cur.Version.Next()
	m.jobs[j.ID] = cur
	return nil
}

func (m *memStore) CaptureError(_ context.Context, jobID string, e job.CapturedError, quota int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.reports[jobID] {
		if r.Key == e.Key {
			return nil
		}
	}
	if len(m.reports[jobID]) >= quota {
		return job.ErrQuota
	}
	m.reports[jobID] = append(m.reports[jobID], e)
	return nil
}

func (m *memStore) CapturedErrors(_ context.Context, jobID string) ([]job.CapturedError, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reports[jobID]), nil
}

// timeIn is hours from now.
func timeIn(hours int) time.Time { return time.Now().Add(time.Duration(hours) * time.Hour) }
