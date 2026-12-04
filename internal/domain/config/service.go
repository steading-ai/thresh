package config

import (
	"context"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Store keeps the configuration. Gets are strongly consistent; lists read
// an index, so on DynamoDB one can briefly miss an entity just created.
// Every write is conditional: a create
// refuses with ErrExists when its ID, cluster name, queue key or pipeline
// slug is taken, and with ErrNotFound when the cluster it names doesn't
// exist, writing nothing either way; an update applies only at the
// version it was computed from, and refuses with ErrStale otherwise.
type Store interface {
	CreateCluster(ctx context.Context, c Cluster) error
	// UpdateCluster writes c at c.Version's next version.
	UpdateCluster(ctx context.Context, c Cluster) error
	Cluster(ctx context.Context, id string) (Cluster, error)
	ClusterNamed(ctx context.Context, name string) (Cluster, error)
	Clusters(ctx context.Context) ([]Cluster, error)

	// CreateQueue creates q with its capacity counter. A default queue
	// becomes its cluster's default, and is refused with ErrExists when
	// the cluster has another.
	CreateQueue(ctx context.Context, q Queue) error
	// UpdateQueue writes q at q.Version's next version, with its counter's
	// limit. was is q as last read, which says whether the cluster's
	// default changes.
	UpdateQueue(ctx context.Context, was, q Queue) error
	Queue(ctx context.Context, id string) (Queue, error)
	QueueKeyed(ctx context.Context, clusterID, key string) (Queue, error)
	Queues(ctx context.Context, clusterID string) ([]Queue, error)

	// CreatePipeline creates p with its capacity counter.
	CreatePipeline(ctx context.Context, p Pipeline) error
	// UpdatePipeline writes p at p.Version's next version, with its
	// counter's limit. was is p as last read.
	UpdatePipeline(ctx context.Context, was, p Pipeline) error
	Pipeline(ctx context.Context, id string) (Pipeline, error)
	PipelineSlugged(ctx context.Context, slug string) (Pipeline, error)
	Pipelines(ctx context.Context) ([]Pipeline, error)

	// SetGlobalLimits writes g at g.Version's next version, creating it at
	// version 0.
	SetGlobalLimits(ctx context.Context, g GlobalLimits) error
	// GlobalLimits returns ErrNotFound until limits are set.
	GlobalLimits(ctx context.Context) (GlobalLimits, error)
}

// Service is the configuration's use cases.
type Service struct {
	Store Store
	// Now and NewID default to the clock and a ULID at it.
	Now   func() time.Time
	NewID func() string
}

func (s *Service) id() string {
	if s.NewID != nil {
		return s.NewID()
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	return ids.ULID(now())
}

// CreateCluster validates c and creates it with a new ID at the first
// version.
func (s *Service) CreateCluster(ctx context.Context, c Cluster) (Cluster, error) {
	if err := c.Validate(); err != nil {
		return Cluster{}, err
	}
	c.ID, c.Version = s.id(), state.First
	if err := s.Store.CreateCluster(ctx, c); err != nil {
		return Cluster{}, fmt.Errorf("cluster %q: %w", c.Name, err)
	}
	return c, nil
}

// UpdateCluster renames the cluster c.ID, at c.Version.
func (s *Service) UpdateCluster(ctx context.Context, c Cluster) (Cluster, error) {
	if err := c.Validate(); err != nil {
		return Cluster{}, err
	}
	if err := s.Store.UpdateCluster(ctx, c); err != nil {
		return Cluster{}, fmt.Errorf("cluster %s: %w", c.ID, err)
	}
	c.Version = c.Version.Next()
	return c, nil
}

// Cluster returns the cluster id.
func (s *Service) Cluster(ctx context.Context, id string) (Cluster, error) {
	return s.Store.Cluster(ctx, id)
}

// Clusters lists the clusters by name.
func (s *Service) Clusters(ctx context.Context) ([]Cluster, error) { return s.Store.Clusters(ctx) }

// CreateQueue validates q and creates it with a new ID at the first
// version, in the cluster q.ClusterID.
func (s *Service) CreateQueue(ctx context.Context, q Queue) (Queue, error) {
	if err := q.Validate(); err != nil {
		return Queue{}, err
	}
	q.ID, q.Version = s.id(), state.First
	if err := s.Store.CreateQueue(ctx, q); err != nil {
		return Queue{}, fmt.Errorf("queue %q of cluster %s: %w", q.Key, q.ClusterID, err)
	}
	return q, nil
}

// UpdateQueue changes the queue q.ID's template, limit and default flag,
// at q.Version. Its cluster and key don't change.
func (s *Service) UpdateQueue(ctx context.Context, q Queue) (Queue, error) {
	if err := q.Validate(); err != nil {
		return Queue{}, err
	}
	was, err := s.Store.Queue(ctx, q.ID)
	if err != nil {
		return Queue{}, fmt.Errorf("queue %s: %w", q.ID, err)
	}
	if err := immutable("queue", q.ID, [][2]string{{"cluster", was.ClusterID}, {"key", was.Key}}, [][2]string{{"cluster", q.ClusterID}, {"key", q.Key}}); err != nil {
		return Queue{}, err
	}
	if was.Version != q.Version {
		return Queue{}, fmt.Errorf("queue %s is at version %d, not %d: %w", q.ID, was.Version, q.Version, ErrStale)
	}
	if err := s.Store.UpdateQueue(ctx, was, q); err != nil {
		return Queue{}, fmt.Errorf("queue %s: %w", q.ID, err)
	}
	q.Version = q.Version.Next()
	return q, nil
}

// Queue returns the queue id.
func (s *Service) Queue(ctx context.Context, id string) (Queue, error) { return s.Store.Queue(ctx, id) }

// Queues lists the queues of the cluster clusterID by key.
func (s *Service) Queues(ctx context.Context, clusterID string) ([]Queue, error) {
	return s.Store.Queues(ctx, clusterID)
}

// CreatePipeline validates p and creates it with a new ID at the first
// version, in the cluster p.ClusterID.
func (s *Service) CreatePipeline(ctx context.Context, p Pipeline) (Pipeline, error) {
	if err := p.Validate(); err != nil {
		return Pipeline{}, err
	}
	p.ID, p.Version = s.id(), state.First
	if err := s.Store.CreatePipeline(ctx, p); err != nil {
		return Pipeline{}, fmt.Errorf("pipeline %q: %w", p.Slug, err)
	}
	return p, nil
}

// UpdatePipeline changes the pipeline p.ID's repository, default branch,
// limit and priority, at p.Version. Its cluster and slug don't change.
func (s *Service) UpdatePipeline(ctx context.Context, p Pipeline) (Pipeline, error) {
	if err := p.Validate(); err != nil {
		return Pipeline{}, err
	}
	was, err := s.Store.Pipeline(ctx, p.ID)
	if err != nil {
		return Pipeline{}, fmt.Errorf("pipeline %s: %w", p.ID, err)
	}
	if err := immutable("pipeline", p.ID, [][2]string{{"cluster", was.ClusterID}, {"slug", was.Slug}}, [][2]string{{"cluster", p.ClusterID}, {"slug", p.Slug}}); err != nil {
		return Pipeline{}, err
	}
	if err := s.Store.UpdatePipeline(ctx, was, p); err != nil {
		return Pipeline{}, fmt.Errorf("pipeline %s: %w", p.ID, err)
	}
	p.Version = p.Version.Next()
	return p, nil
}

// Pipeline returns the pipeline id.
func (s *Service) Pipeline(ctx context.Context, id string) (Pipeline, error) {
	return s.Store.Pipeline(ctx, id)
}

// Pipelines lists the pipelines by slug.
func (s *Service) Pipelines(ctx context.Context) ([]Pipeline, error) { return s.Store.Pipelines(ctx) }

// SetGlobalLimits validates g and writes it at g.Version, which is 0 for
// the first limits set.
func (s *Service) SetGlobalLimits(ctx context.Context, g GlobalLimits) (GlobalLimits, error) {
	if err := g.Validate(); err != nil {
		return GlobalLimits{}, err
	}
	if err := s.Store.SetGlobalLimits(ctx, g); err != nil {
		return GlobalLimits{}, fmt.Errorf("global limits: %w", err)
	}
	g.Version = g.Version.Next()
	return g, nil
}

// GlobalLimits returns the global limits.
func (s *Service) GlobalLimits(ctx context.Context) (GlobalLimits, error) {
	return s.Store.GlobalLimits(ctx)
}

// immutable refuses an update that changes a field fixed at creation.
func immutable(kind, id string, was, now [][2]string) error {
	var p problems
	for i := range was {
		if was[i][1] != now[i][1] {
			p.addf("%s %s's %s is %q and can't change to %q", kind, id, was[i][0], was[i][1], now[i][1])
		}
	}
	return p.err()
}
