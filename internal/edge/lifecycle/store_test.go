package lifecycle_test

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// memStore is agent.Store in memory.
type memStore struct {
	mu         sync.Mutex
	envs       map[string]agent.Env
	jobs       map[string]agent.Job
	agents     map[string]agent.Agent
	connected  map[string]bool
	heartbeats map[string]time.Time
}

func newMemStore() *memStore {
	return &memStore{
		envs: map[string]agent.Env{}, jobs: map[string]agent.Job{}, agents: map[string]agent.Agent{},
		connected: map[string]bool{}, heartbeats: map[string]time.Time{},
	}
}

// seed adds environment envID in s, bound to job jobID, provisioning.
func (m *memStore) seed(envID string, s state.EnvState, jobID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.envs[envID] = agent.Env{ID: envID, JobID: jobID, State: s, Version: state.First}
	m.jobs[jobID] = agent.Job{ID: jobID, EnvID: envID, State: state.JobProvisioning}
}

func (m *memStore) env(id string) agent.Env {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.envs[id]
}

func (m *memStore) setJob(id string, s state.JobState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	j.State = s
	m.jobs[id] = j
}

func (m *memStore) Env(_ context.Context, id string) (agent.Env, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.envs[id]
	if !ok {
		return agent.Env{}, fmt.Errorf("env %s: %w", id, agent.ErrNotFound)
	}
	return e, nil
}

func (m *memStore) Job(_ context.Context, id string) (agent.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return agent.Job{}, fmt.Errorf("job %s: %w", id, agent.ErrNotFound)
	}
	return j, nil
}

func (m *memStore) Register(_ context.Context, env agent.Env, to state.EnvState, a agent.Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.envs[env.ID]
	if cur.Version != env.Version {
		return agent.ErrStale
	}
	cur.AgentID = a.ID
	if to != cur.State {
		cur.State, cur.Version = to, cur.Version.Next()
	}
	m.envs[env.ID] = cur
	m.agents[a.ID] = a
	return nil
}

func (m *memStore) Transition(_ context.Context, env agent.Env, to state.EnvState, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.envs[env.ID]
	if cur.Version != env.Version {
		return agent.ErrStale
	}
	cur.State, cur.Version = to, cur.Version.Next()
	m.envs[env.ID] = cur
	return nil
}

func (m *memStore) Unchanged(_ context.Context, env agent.Env, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.envs[env.ID].Version != env.Version {
		return agent.ErrStale
	}
	return nil
}

func (m *memStore) Live(_ context.Context, queueID string) ([]agent.Env, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []agent.Env
	for _, e := range m.envs {
		if (queueID == "" || e.QueueID == queueID) && !state.Env.Terminal(e.State) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (m *memStore) Connected(_ context.Context, agentID string, connected bool, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.agents[agentID]; !ok {
		return agent.ErrNotFound
	}
	m.connected[agentID] = connected
	return nil
}

func (m *memStore) Heartbeat(_ context.Context, envID string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.envs[envID]; !ok {
		return agent.ErrNotFound
	}
	m.heartbeats[envID] = at
	return nil
}
