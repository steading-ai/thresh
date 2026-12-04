package config_test

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/config"
)

// memory is a config.Store that keeps the configuration in maps and
// counts its writes, enforcing the store's rules: unique names, existing
// clusters, one default queue a cluster and versions.
type memory struct {
	mu        sync.Mutex
	clusters  map[string]config.Cluster
	queues    map[string]config.Queue
	pipelines map[string]config.Pipeline
	global    *config.GlobalLimits
	writes    int
}

func newMemory() *memory {
	return &memory{clusters: map[string]config.Cluster{}, queues: map[string]config.Queue{}, pipelines: map[string]config.Pipeline{}}
}

func (m *memory) CreateCluster(_ context.Context, c config.Cluster, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, o := range m.clusters {
		if o.Name == c.Name {
			return config.ErrExists
		}
	}
	m.clusters[c.ID] = c
	m.writes++
	return nil
}

func (m *memory) UpdateCluster(_ context.Context, c config.Cluster, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	was, ok := m.clusters[c.ID]
	if !ok {
		return config.ErrNotFound
	}
	if was.Version != c.Version {
		return config.ErrStale
	}
	c.Version = c.Version.Next()
	m.clusters[c.ID] = c
	m.writes++
	return nil
}

func (m *memory) Cluster(_ context.Context, id string) (config.Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clusters[id]
	if !ok {
		return config.Cluster{}, config.ErrNotFound
	}
	return c, nil
}

func (m *memory) ClusterNamed(_ context.Context, name string) (config.Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.clusters {
		if c.Name == name {
			return c, nil
		}
	}
	return config.Cluster{}, config.ErrNotFound
}

func (m *memory) Clusters(context.Context) ([]config.Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Collect(maps.Values(m.clusters)), nil
}

func (m *memory) defaultTaken(q config.Queue) bool {
	for _, o := range m.queues {
		if o.ClusterID == q.ClusterID && o.Default && o.ID != q.ID {
			return true
		}
	}
	return false
}

func (m *memory) CreateQueue(_ context.Context, q config.Queue, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.clusters[q.ClusterID]; !ok {
		return config.ErrNotFound
	}
	for _, o := range m.queues {
		if o.ClusterID == q.ClusterID && o.Key == q.Key {
			return config.ErrExists
		}
	}
	if q.Default && m.defaultTaken(q) {
		return config.ErrExists
	}
	m.queues[q.ID] = q
	m.writes++
	return nil
}

func (m *memory) UpdateQueue(_ context.Context, _, q config.Queue, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.queues[q.ID].Version != q.Version {
		return config.ErrStale
	}
	if q.Default && m.defaultTaken(q) {
		return config.ErrExists
	}
	q.Version = q.Version.Next()
	m.queues[q.ID] = q
	m.writes++
	return nil
}

func (m *memory) Queue(_ context.Context, id string) (config.Queue, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[id]
	if !ok {
		return config.Queue{}, config.ErrNotFound
	}
	return q, nil
}

func (m *memory) QueueKeyed(_ context.Context, clusterID, key string) (config.Queue, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, q := range m.queues {
		if q.ClusterID == clusterID && q.Key == key {
			return q, nil
		}
	}
	return config.Queue{}, config.ErrNotFound
}

func (m *memory) Queues(_ context.Context, clusterID string) ([]config.Queue, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []config.Queue
	for _, q := range m.queues {
		if q.ClusterID == clusterID {
			out = append(out, q)
		}
	}
	return out, nil
}

func (m *memory) CreatePipeline(_ context.Context, p config.Pipeline, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.clusters[p.ClusterID]; !ok {
		return config.ErrNotFound
	}
	for _, o := range m.pipelines {
		if o.Slug == p.Slug {
			return config.ErrExists
		}
	}
	m.pipelines[p.ID] = p
	m.writes++
	return nil
}

func (m *memory) UpdatePipeline(_ context.Context, _, p config.Pipeline, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pipelines[p.ID].Version != p.Version {
		return config.ErrStale
	}
	p.Version = p.Version.Next()
	m.pipelines[p.ID] = p
	m.writes++
	return nil
}

func (m *memory) Pipeline(_ context.Context, id string) (config.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pipelines[id]
	if !ok {
		return config.Pipeline{}, config.ErrNotFound
	}
	return p, nil
}

func (m *memory) PipelineSlugged(_ context.Context, slug string) (config.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.pipelines {
		if p.Slug == slug {
			return p, nil
		}
	}
	return config.Pipeline{}, config.ErrNotFound
}

func (m *memory) Pipelines(context.Context) ([]config.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Collect(maps.Values(m.pipelines)), nil
}

func (m *memory) SetGlobalLimits(_ context.Context, g config.GlobalLimits, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var at config.GlobalLimits
	if m.global != nil {
		at = *m.global
	}
	if at.Version != g.Version {
		return config.ErrStale
	}
	g.Version = g.Version.Next()
	m.global = &g
	m.writes++
	return nil
}

func (m *memory) GlobalLimits(context.Context) (config.GlobalLimits, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.global == nil {
		return config.GlobalLimits{}, config.ErrNotFound
	}
	return *m.global, nil
}
