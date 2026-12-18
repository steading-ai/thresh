// Package buildtest provides in-memory stores for the build use cases'
// specs.
package buildtest

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// Uploads is an in-memory build.UploadStore over builds a spec adds.
type Uploads struct {
	mu      sync.Mutex
	jobs    map[string]build.UploadingJob
	envs    map[string]string
	uploads map[[2]string]build.Upload
	targets map[string]build.UploadTarget
	// Creates counts the uploads CreateUpload stored, and Applied the
	// applications ApplyUpload wrote.
	Creates int
	Applied int
	// Steps holds every step ApplyUpload wrote, by ID.
	Steps map[string]build.NewStep
	// Staging holds the jobs ApplyUpload wrote, by ID, before it found the
	// graph moved or committed them; DiscardStaged removes them.
	Staging map[string]build.NewJob
	// BeforeCommit, when set, runs once in ApplyUpload after it writes the
	// jobs and before it checks the graph's version, with the build, as a
	// concurrent write would.
	BeforeCommit func(*build.UploadTarget)
	// ApplyErr, when set, is what ApplyUpload fails with before it writes
	// anything, as the store refuses a graph it can't store.
	ApplyErr error
}

var _ build.UploadStore = (*Uploads)(nil)

// NewUploads returns an empty store.
func NewUploads() *Uploads {
	return &Uploads{
		jobs: map[string]build.UploadingJob{}, envs: map[string]string{}, uploads: map[[2]string]build.Upload{},
		targets: map[string]build.UploadTarget{}, Steps: map[string]build.NewStep{}, Staging: map[string]build.NewJob{},
	}
}

// AddBuild adds the build t describes, with a job for each of its jobs,
// each held by the environment "env-<jobID>".
func (s *Uploads) AddBuild(t build.UploadTarget) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.targets[t.BuildID] = t
	for _, jobs := range t.Jobs {
		for _, j := range jobs {
			s.jobs[j.ID] = build.UploadingJob{ID: j.ID, BuildID: t.BuildID, State: j.State}
			s.envs["env-"+j.ID] = j.ID
		}
	}
}

// SetJobState sets the state of job id.
func (s *Uploads) SetJobState(buildID, id string, st state.JobState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	j.State = st
	s.jobs[id] = j
	t := s.targets[buildID]
	for n, jobs := range t.Jobs {
		for i := range jobs {
			if jobs[i].ID == id {
				t.Jobs[n][i].State = st
			}
		}
	}
}

// Target returns the build as it now stands.
func (s *Uploads) Target(buildID string) build.UploadTarget {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.targets[buildID]
}

// Pending returns the uploads that are pending.
func (s *Uploads) Pending() []build.Upload {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []build.Upload
	for _, u := range s.uploads {
		if u.State == build.UploadPending {
			out = append(out, u)
		}
	}
	return out
}

// UploadingJob implements build.UploadStore.
func (s *Uploads) UploadingJob(_ context.Context, jobID string) (build.UploadingJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[jobID]
	if !ok {
		return build.UploadingJob{}, fmt.Errorf("job %s: %w", jobID, build.ErrNotFound)
	}
	return j, nil
}

// EnvJob implements build.UploadStore.
func (s *Uploads) EnvJob(_ context.Context, envID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.envs[envID]
	if !ok {
		return "", fmt.Errorf("environment %s: %w", envID, build.ErrNotFound)
	}
	return j, nil
}

// CreateUpload implements build.UploadStore.
func (s *Uploads) CreateUpload(_ context.Context, u build.Upload) (build.Upload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := [2]string{u.JobID, u.UUID}
	if old, ok := s.uploads[k]; ok {
		return old, nil
	}
	s.uploads[k] = u
	s.Creates++
	return u, nil
}

// Upload implements build.UploadStore.
func (s *Uploads) Upload(_ context.Context, jobID, uuid string) (build.Upload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[[2]string{jobID, uuid}]
	if !ok {
		return build.Upload{}, fmt.Errorf("upload %s of job %s: %w", uuid, jobID, build.ErrNotFound)
	}
	return u, nil
}

// UploadTarget implements build.UploadStore.
func (s *Uploads) UploadTarget(_ context.Context, buildID string) (build.UploadTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.targets[buildID]
	if !ok {
		return build.UploadTarget{}, fmt.Errorf("build %s: %w", buildID, build.ErrNotFound)
	}
	t.Jobs = maps.Clone(t.Jobs)
	return t, nil
}

// ApplyUpload implements build.UploadStore.
func (s *Uploads) ApplyUpload(_ context.Context, a build.AppliedUpload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := [2]string{a.Upload.JobID, a.Upload.UUID}
	u := s.uploads[k]
	if u.State != build.UploadPending {
		return build.ErrUploadSettled
	}
	if s.ApplyErr != nil {
		return s.ApplyErr
	}
	u.Staged = max(u.Staged, len(a.Jobs))
	s.uploads[k] = u
	steps := map[string]build.NewStep{}
	for _, st := range a.Steps {
		steps[st.ID] = st
		s.Steps[st.ID] = st
	}
	for _, j := range a.Jobs {
		s.Staging[j.ID] = j
	}
	t := s.targets[a.Upload.BuildID]
	if f := s.BeforeCommit; f != nil {
		s.BeforeCommit = nil
		f(&t)
		s.targets[t.BuildID] = t
	}
	if t.GraphVersion != a.GraphVersion {
		return build.ErrStale
	}
	jobs := maps.Clone(t.Jobs)
	for _, j := range a.Jobs {
		jobs[j.Node] = append(jobs[j.Node], build.Job{
			ID: j.ID, BuildID: t.BuildID, StepID: j.StepID, State: j.State.State, Version: j.State.Version,
			Attempt: 1, UploadOrder: j.UploadOrder, SoftFail: steps[j.StepID].Step.SoftFail,
		})
		s.jobs[j.ID] = build.UploadingJob{ID: j.ID, BuildID: t.BuildID, State: j.State.State, ScheduledAt: a.ScheduledAt}
		delete(s.Staging, j.ID)
	}
	t.Jobs, t.Graph, t.GraphVersion = jobs, a.Graph, t.GraphVersion+1
	s.targets[t.BuildID] = t
	u.State = build.UploadApplied
	s.uploads[k] = u
	s.Applied++
	return nil
}

// DiscardStaged implements build.UploadStore.
func (s *Uploads) DiscardStaged(_ context.Context, _ build.Upload, staged []build.StagedJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sj := range staged {
		if _, ok := s.Staging[sj.JobID]; ok {
			delete(s.Staging, sj.JobID)
			delete(s.Steps, sj.StepID)
		}
	}
	return nil
}

// SettleUpload implements build.UploadStore.
func (s *Uploads) SettleUpload(_ context.Context, jobID, uuid string, st build.UploadState, message string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := [2]string{jobID, uuid}
	u, ok := s.uploads[k]
	if !ok || u.State != build.UploadPending {
		return nil
	}
	u.State, u.Message = st, message
	s.uploads[k] = u
	return nil
}

// JobsOf returns the IDs of node's jobs in t.
func JobsOf(t build.UploadTarget, node dag.ID) []string {
	var out []string
	for _, j := range t.Jobs[node] {
		out = append(out, j.ID)
	}
	return out
}

// Target returns a running build buildID of the pipeline yaml, every
// step of which has a key: a job "<buildID>-<key>" for each step with
// jobs, in state, or pending when state doesn't name it. A finished job
// passed.
func Target(buildID, yaml string, states map[string]state.JobState) (build.UploadTarget, error) {
	p, err := pipeline.Parse(strings.NewReader(yaml))
	if err != nil {
		return build.UploadTarget{}, err
	}
	g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
	if err != nil {
		return build.UploadTarget{}, err
	}
	t := build.UploadTarget{
		Snapshot: build.Snapshot{BuildID: buildID, State: state.BuildRunning, Version: 1, Graph: g, GraphVersion: 1, Jobs: map[dag.ID][]build.Job{}},
		Number:   1, Branch: "main",
		Pipeline: config.Pipeline{ID: "pipeline-" + buildID, Slug: "app", ClusterID: "cluster", DefaultBranch: "main"},
		Cluster:  targeting.Cluster{ID: "cluster", Queues: []config.Queue{{ID: "queue-default", ClusterID: "cluster", Key: "default", Default: true}}},
	}
	for i, n := range g.Nodes {
		if !n.Kind.HasJobs() {
			continue
		}
		if n.Key == "" {
			return build.UploadTarget{}, fmt.Errorf("%s has no key", n.Path)
		}
		st := cmp.Or(states[n.Key], state.JobPending)
		id := buildID + "-" + n.Key
		bj := build.Job{ID: id, BuildID: buildID, State: st, Version: 1, Attempt: 1, UploadOrder: uint64(i + 1)}
		if st == state.JobFinished {
			bj.ExitStatus = "0"
		}
		t.Jobs[dag.ID(i)] = []build.Job{bj}
	}
	return t, nil
}
