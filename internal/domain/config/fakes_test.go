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
	used      map[string]use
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

// use is what refers to a queue or a pipeline, which a spec sets.
type use struct {
	inUse, executing int
	jobs             []string
	runnable         map[string]int
	builds, unlisted []uint64
}

func (m *memory) uses() map[string]use {
	if m.used == nil {
		m.used = map[string]use{}
	}
	return m.used
}

func (m *memory) ClusterUse(_ context.Context, id string) (config.ClusterUse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clusters[id]
	if !ok {
		return config.ClusterUse{}, config.ErrNotFound
	}
	u := config.ClusterUse{Cluster: c}
	for _, q := range m.queues {
		if q.ClusterID == id {
			u.Queues = append(u.Queues, q.Key)
		}
	}
	for _, p := range m.pipelines {
		if p.ClusterID == id {
			u.Pipelines = append(u.Pipelines, p.Slug)
		}
	}
	slices.Sort(u.Queues)
	slices.Sort(u.Pipelines)
	u.Children, u.Counted = len(u.Queues)+len(u.Pipelines), true
	return u, nil
}

func (m *memory) DeleteCluster(_ context.Context, u config.ClusterUse, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.clusters[u.Cluster.ID]; !ok || c.Version != u.Cluster.Version {
		return config.ErrStale
	}
	delete(m.clusters, u.Cluster.ID)
	m.writes++
	return nil
}

func (m *memory) QueueUse(_ context.Context, id string) (config.QueueUse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[id]
	if !ok {
		return config.QueueUse{}, config.ErrNotFound
	}
	r := m.uses()[id]
	return config.QueueUse{Queue: q, InUse: r.inUse, Jobs: r.jobs, Executing: r.executing, Runnable: r.runnable, Shares: slices.Collect(maps.Keys(r.runnable))}, nil
}

func (m *memory) DeleteQueue(_ context.Context, u config.QueueUse, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q, ok := m.queues[u.Queue.ID]; !ok || q.Version != u.Queue.Version {
		return config.ErrStale
	}
	delete(m.queues, u.Queue.ID)
	m.writes++
	return nil
}

func (m *memory) PipelineUse(_ context.Context, id string) (config.PipelineUse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pipelines[id]
	if !ok {
		return config.PipelineUse{}, config.ErrNotFound
	}
	r := m.uses()[id]
	return config.PipelineUse{Pipeline: p, Builds: r.builds, Unlisted: r.unlisted, InUse: r.inUse, Executing: r.executing}, nil
}

func (m *memory) DeletePipeline(_ context.Context, u config.PipelineUse, _ idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.pipelines[u.Pipeline.ID]; !ok || p.Version != u.Pipeline.Version {
		return config.ErrStale
	}
	delete(m.pipelines, u.Pipeline.ID)
	m.writes++
	return nil
}

// secretKeys lists each cluster's and pipeline's secret keys, by ID.
type secretKeys map[string][]string

func (s secretKeys) ClusterKeys(_ context.Context, id string) ([]string, error) { return s[id], nil }

func (s secretKeys) PipelineKeys(_ context.Context, id string) ([]string, error) { return s[id], nil }

// scheduleIDs lists a pipeline's schedules by pipeline ID.
type scheduleIDs map[string][]string

func (s scheduleIDs) PipelineScheduleIDs(_ context.Context, id string) ([]string, error) {
	return s[id], nil
}

// laggingClusters answers ClusterUse with use, as a lagging index and the
// children's count give it, and deletes what memory does.
type laggingClusters struct {
	*memory
	use config.ClusterUse
}

func (l *laggingClusters) ClusterUse(context.Context, string) (config.ClusterUse, error) {
	return l.use, nil
}
