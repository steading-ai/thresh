package provision_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec"
)

// store is an in-memory provision.Store holding the global counter.
type store struct {
	mu    sync.Mutex
	jobs  map[string]provision.Job
	envs  map[string]provision.Env
	order []string // runnable jobs, first served first
	inUse int
	limit int
	// peak is the highest inUse reached.
	peak int
	// interfere, when set, runs once before the next Transition, as
	// another writer moving the environment first.
	interfere func(envs map[string]provision.Env)
	// transitionErr, when set, is the next Transition's answer.
	transitionErr error
	// waiting holds the queues the limit turned away; reserves counts
	// Reserve calls.
	waiting  map[string]bool
	reserves int
	// full holds the queue and pipeline counters whose limit is reached.
	full map[capacity.Key]bool
	// queues holds the queues jobs name, by ID; a queue not in it is
	// missing.
	queues map[string]config.Queue
	// jobMoved is how many Ends fail with ErrJobMoved first, as when
	// another writer moves the job between End's read and its write.
	jobMoved int
	// backoff is each queue's backoff_until, and backoffWrites counts the
	// writes of it.
	backoff       map[string]time.Time
	backoffWrites int
	// unplaced holds the reason of each job Unplace moved.
	unplaced map[string]string
	// builds holds the state of each build jobs name; a build not in it
	// is missing.
	builds map[string]state.BuildState
}

func (s *store) BuildState(_ context.Context, id string) (state.BuildState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.builds[id]
	if !ok {
		return "", fmt.Errorf("build %s: %w", id, provision.ErrNotFound)
	}
	return b, nil
}

// Backoff records until for queue unless a backoff still holds at now, as
// the store's condition does.
func (s *store) Backoff(_ context.Context, queue string, until, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.backoff[queue]; ok && cur.After(now) {
		return nil
	}
	s.backoff[queue] = until
	s.backoffWrites++
	return nil
}

// queueNamed is a queue with ID and key id, as addRunnableIn names one.
func queueNamed(id string) config.Queue {
	return config.Queue{ID: id, Key: id, Template: config.Template{Image: "image-" + id, Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, DiskMiB: 2048, Arch: "arm64"}}}
}

func (s *store) Queue(_ context.Context, id string) (config.Queue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[id]
	if !ok {
		return config.Queue{}, fmt.Errorf("queue %s: %w", id, provision.ErrNotFound)
	}
	return q, nil
}

func newStore(limit int) *store {
	return &store{jobs: map[string]provision.Job{}, envs: map[string]provision.Env{}, limit: limit, waiting: map[string]bool{}, full: map[capacity.Key]bool{}, queues: map[string]config.Queue{}, backoff: map[string]time.Time{}, unplaced: map[string]string{}, builds: map[string]state.BuildState{}}
}

func (s *store) addRunnable(id string) { s.addRunnableIn(id, "q") }

func (s *store) addRunnableIn(id, queue string) { s.addRunnableOf(id, queue, "") }

func (s *store) addRunnableOf(id, queue, pipeline string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[id] = provision.Job{ID: id, QueueID: queue, PipelineID: pipeline, State: state.JobRunnable, Version: state.First}
	if _, ok := s.queues[queue]; !ok {
		s.queues[queue] = queueNamed(queue)
	}
	s.order = append(s.order, id)
}

// Unplace moves runnable j to waiting, unplaced with reason, as the
// store's transaction does; unplaced holds each reason.
func (s *store) Unplace(_ context.Context, j provision.Job, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.jobs[j.ID]
	if cur.State != state.JobRunnable || cur.Version != j.Version {
		return provision.ErrStale
	}
	cur.State, cur.Version, cur.QueueID, cur.Unplaced = state.JobWaiting, cur.Version.Next(), "", true
	s.jobs[j.ID] = cur
	s.order = slices.DeleteFunc(s.order, func(id string) bool { return id == j.ID })
	s.unplaced[j.ID] = reason
	return nil
}

func (s *store) Wait(_ context.Context, queue string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waiting[queue] = true
	return nil
}

func (s *store) Waiting(context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for q := range s.waiting {
		out = append(out, q)
	}
	slices.Sort(out)
	return out, nil
}

func (s *store) Settle(_ context.Context, queue string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.waiting, queue)
	return nil
}

func (s *store) job(id string) provision.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs[id]
}

func (s *store) env(id string) provision.Env {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.envs[id]
}

func (s *store) used() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inUse
}

func (s *store) Job(_ context.Context, id string) (provision.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return j, fmt.Errorf("job %s: %w", id, provision.ErrNotFound)
	}
	return j, nil
}

func (s *store) Env(_ context.Context, id string) (provision.Env, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.envs[id]
	if !ok {
		return e, fmt.Errorf("env %s: %w", id, provision.ErrNotFound)
	}
	return e, nil
}

func (s *store) Runnable(_ context.Context, queue string, n int) ([]provision.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []provision.Job
	for _, id := range s.order {
		if j := s.jobs[id]; j.QueueID == queue && j.State == state.JobRunnable && len(out) < n {
			out = append(out, j)
		}
	}
	return out, nil
}

func (s *store) Reserve(_ context.Context, j provision.Job, env provision.Env, _ uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reserves++
	if s.inUse >= s.limit {
		return fmt.Errorf("%w: %w", provision.ErrLimit, &capacity.LimitReached{Key: capacity.Key{Scope: capacity.ScopeGlobal}})
	}
	for _, k := range env.Holds {
		if s.full[k] {
			return fmt.Errorf("%w: %w", provision.ErrLimit, &capacity.LimitReached{Key: k})
		}
	}
	if cur := s.jobs[j.ID]; cur.State != state.JobRunnable || cur.Version != j.Version {
		return provision.ErrStale
	}
	if _, ok := s.envs[env.ID]; ok {
		return provision.ErrStale
	}
	s.inUse++
	s.peak = max(s.peak, s.inUse)
	s.jobs[j.ID] = provision.Job{ID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.JobProvisioning, Version: j.Version.Next(), EnvID: env.ID}
	s.envs[env.ID] = env
	s.order = slices.DeleteFunc(s.order, func(id string) bool { return id == j.ID })
	return nil
}

func (s *store) Transition(_ context.Context, env provision.Env, to state.EnvState, ref string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.interfere; f != nil {
		s.interfere = nil
		f(s.envs)
	}
	if err := s.transitionErr; err != nil {
		s.transitionErr = nil
		return err
	}
	cur := s.envs[env.ID]
	if cur.Version != env.Version {
		return provision.ErrStale
	}
	cur.State, cur.Version = to, cur.Version.Next()
	if ref != "" {
		cur.Ref = ref
	}
	s.envs[env.ID] = cur
	return nil
}

// Refused counts env's refusal and arms its launch retry at at, moving
// its epoch on, as the store's conditional write does.
func (s *store) Refused(_ context.Context, env provision.Env, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.envs[env.ID]
	if cur.Version != env.Version {
		return provision.ErrStale
	}
	cur.Version, cur.Refusals = cur.Version.Next(), cur.Refusals+1
	cur.Retry = state.Deadline{Epoch: cur.Retry.Epoch + 1, Due: at}
	s.envs[env.ID] = cur
	return nil
}

// Relaunch disarms env's launch retry, moving its epoch on, as the
// store's conditional write does.
func (s *store) Relaunch(_ context.Context, env provision.Env) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.envs[env.ID]
	if cur.Version != env.Version {
		return provision.ErrStale
	}
	cur.Version = cur.Version.Next()
	cur.Retry = state.Deadline{Epoch: cur.Retry.Epoch + 1}
	s.envs[env.ID] = cur
	return nil
}

func (s *store) End(_ context.Context, env provision.Env, to state.EnvState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.envs[env.ID]
	if cur.Version != env.Version || cur.State != env.State {
		return provision.ErrStale
	}
	if s.jobMoved > 0 {
		s.jobMoved--
		return provision.ErrJobMoved
	}
	cur.State, cur.Version = to, cur.Version.Next()
	s.envs[env.ID] = cur
	s.inUse--
	if j := s.jobs[env.JobID]; j.State == state.JobProvisioning && j.EnvID == env.ID {
		s.jobs[j.ID] = provision.Job{ID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.JobRunnable, Version: j.Version.Next()}
		s.order = append(s.order, j.ID)
	}
	return nil
}

// endJob moves job j1, the one every ending spec runs, to a terminal
// state, as the edge would.
func (s *store) endJob(to state.JobState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs["j1"]
	j.State, j.Version = to, j.Version.Next()
	s.jobs["j1"] = j
}

// backend is a scripted exec.Backend that counts its calls.
type backend struct {
	mu         sync.Mutex
	provisions map[string]int
	terminates map[string]int
	describes  map[string]int
	err        error
	// describeErr, when set, is Describe's error for every environment.
	describeErr error
	// during, when set, runs inside Provision, as another writer acting
	// while the backend creates the environment.
	during func()
	// specs holds the last spec each environment was provisioned with.
	specs map[string]exec.EnvSpec
}

func newBackend() *backend {
	return &backend{provisions: map[string]int{}, terminates: map[string]int{}, describes: map[string]int{}, specs: map[string]exec.EnvSpec{}}
}

func (b *backend) Provision(_ context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.provisions[spec.ID]++
	b.specs[spec.ID] = spec
	err, during := b.err, b.during
	b.during = nil
	b.mu.Unlock()
	if during != nil {
		during()
	}
	b.mu.Lock()
	if err != nil {
		return exec.Handle{}, err
	}
	return exec.Handle{EnvID: spec.ID, Ref: "ref-" + spec.ID}, nil
}

func (b *backend) Terminate(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.terminates[id]++
	return nil
}

// Describe knows an environment Provision accepted.
func (b *backend) Describe(_ context.Context, id string) (exec.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.describes[id]++
	if b.describeErr != nil {
		return exec.Handle{}, b.describeErr
	}
	if b.provisions[id] == 0 || b.err != nil {
		return exec.Handle{}, exec.ErrUnknown
	}
	return exec.Handle{EnvID: id, Ref: "ref-" + id}, nil
}

func (b *backend) Limits() exec.Limits { return exec.Limits{Rate: 1, Burst: 1} }

func (b *backend) count(m map[string]int, id string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return m[id]
}

// credentials hands out a reference per environment, and counts the
// withdrawals and revocations of each when calls isn't nil. published,
// when set, runs after each Bootstrap.
type credentials struct {
	calls     *calls
	published func(envID string)
}

type calls struct {
	mu        sync.Mutex
	withdrawn map[string]int
	revoked   map[string]int
	// jobRevoked counts RevokeJobToken calls by "<envID>/<jobID>".
	jobRevoked map[string]int
}

func newCalls() *calls {
	return &calls{withdrawn: map[string]int{}, revoked: map[string]int{}, jobRevoked: map[string]int{}}
}

func (c *calls) add(m map[string]int, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m[id]++
}

func (c credentials) Bootstrap(_ context.Context, envID, _ string) (string, error) {
	if c.published != nil {
		c.published(envID)
	}
	return "/thresh/env/" + envID + "/acquisition-token", nil
}

func (c credentials) Withdraw(_ context.Context, envID string) error {
	if c.calls != nil {
		c.calls.add(c.calls.withdrawn, envID)
	}
	return nil
}

func (c credentials) RevokeJobToken(_ context.Context, envID, jobID string) error {
	if c.calls != nil {
		c.calls.add(c.calls.jobRevoked, envID+"/"+jobID)
	}
	return nil
}

func (c credentials) RevokeAgentToken(_ context.Context, envID string) error {
	if c.calls != nil {
		c.calls.add(c.calls.revoked, envID)
	}
	return nil
}
