package config

import (
	"context"
	"fmt"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Store keeps the configuration. Gets are strongly consistent; lists read
// an index, so on DynamoDB one can briefly miss an entity just created.
// Every write is conditional: a create
// refuses with ErrExists when its ID, cluster name, queue key or pipeline
// slug is taken, and with ErrNotFound when the cluster it names doesn't
// exist, writing nothing either way; an update applies only at the
// version it was computed from, and refuses with ErrStale otherwise.
// Each write commits the idempotency receipt it is given, if any, in its
// transaction.
type Store interface {
	CreateCluster(ctx context.Context, c Cluster, receipt idempotency.Write) error
	// UpdateCluster writes c at c.Version's next version.
	UpdateCluster(ctx context.Context, c Cluster, receipt idempotency.Write) error
	Cluster(ctx context.Context, id string) (Cluster, error)
	ClusterNamed(ctx context.Context, name string) (Cluster, error)
	Clusters(ctx context.Context) ([]Cluster, error)

	// CreateQueue creates q with its capacity counter. A default queue
	// becomes its cluster's default, and is refused with ErrExists when
	// the cluster has another.
	CreateQueue(ctx context.Context, q Queue, receipt idempotency.Write) error
	// UpdateQueue writes q at q.Version's next version, with its counter's
	// limit. was is q as last read, which says whether the cluster's
	// default changes.
	UpdateQueue(ctx context.Context, was, q Queue, receipt idempotency.Write) error
	Queue(ctx context.Context, id string) (Queue, error)
	QueueKeyed(ctx context.Context, clusterID, key string) (Queue, error)
	Queues(ctx context.Context, clusterID string) ([]Queue, error)

	// CreatePipeline creates p with its capacity counter.
	CreatePipeline(ctx context.Context, p Pipeline, receipt idempotency.Write) error
	// UpdatePipeline writes p at p.Version's next version, with its
	// counter's limit. was is p as last read.
	UpdatePipeline(ctx context.Context, was, p Pipeline, receipt idempotency.Write) error
	Pipeline(ctx context.Context, id string) (Pipeline, error)
	PipelineSlugged(ctx context.Context, slug string) (Pipeline, error)
	Pipelines(ctx context.Context) ([]Pipeline, error)

	// SetGlobalLimits writes g at g.Version's next version, creating it at
	// version 0.
	SetGlobalLimits(ctx context.Context, g GlobalLimits, receipt idempotency.Write) error
	// GlobalLimits returns ErrNotFound until limits are set.
	GlobalLimits(ctx context.Context) (GlobalLimits, error)

	Deletes
}

// Service is the configuration's use cases.
type Service struct {
	Store Store
	// Secrets, when set, lists a cluster's secrets, which refuse its
	// delete.
	Secrets Secrets
	// Schedules lists a pipeline's schedules, which its delete refuses to
	// leave behind.
	Schedules Schedules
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
func (s *Service) CreateCluster(ctx context.Context, c Cluster, rcpt receipt.Func[Cluster]) (Cluster, error) {
	if err := c.Validate(); err != nil {
		return Cluster{}, err
	}
	c.ID, c.Version = s.id(), state.First
	w, err := receipt.For(rcpt, c)
	if err != nil {
		return Cluster{}, err
	}
	if err := s.Store.CreateCluster(ctx, c, w); err != nil {
		return Cluster{}, fmt.Errorf("cluster %q: %w", c.Name, err)
	}
	return c, nil
}

// UpdateCluster changes the cluster c.ID's name and description, at
// c.Version.
func (s *Service) UpdateCluster(ctx context.Context, c Cluster, rcpt receipt.Func[Cluster]) (Cluster, error) {
	if err := c.Validate(); err != nil {
		return Cluster{}, err
	}
	after := c
	after.Version = c.Version.Next()
	w, err := receipt.For(rcpt, after)
	if err != nil {
		return Cluster{}, err
	}
	if err := s.Store.UpdateCluster(ctx, c, w); err != nil {
		return Cluster{}, fmt.Errorf("cluster %s: %w", c.ID, err)
	}
	return after, nil
}

// Cluster returns the cluster id.
func (s *Service) Cluster(ctx context.Context, id string) (Cluster, error) {
	return s.Store.Cluster(ctx, id)
}

// Clusters lists the clusters by name.
func (s *Service) Clusters(ctx context.Context) ([]Cluster, error) { return s.Store.Clusters(ctx) }

// CreateQueue validates q and creates it with a new ID at the first
// version, in the cluster q.ClusterID.
func (s *Service) CreateQueue(ctx context.Context, q Queue, rcpt receipt.Func[Queue]) (Queue, error) {
	if err := q.Validate(); err != nil {
		return Queue{}, err
	}
	q.ID, q.Version = s.id(), state.First
	w, err := receipt.For(rcpt, q)
	if err != nil {
		return Queue{}, err
	}
	if err := s.Store.CreateQueue(ctx, q, w); err != nil {
		return Queue{}, fmt.Errorf("queue %q of cluster %s: %w", q.Key, q.ClusterID, err)
	}
	return q, nil
}

// UpdateQueue changes every field of the queue q.ID but its cluster and
// key, which don't change, at q.Version.
func (s *Service) UpdateQueue(ctx context.Context, q Queue, rcpt receipt.Func[Queue]) (Queue, error) {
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
	after := q
	after.Version = q.Version.Next()
	w, err := receipt.For(rcpt, after)
	if err != nil {
		return Queue{}, err
	}
	if err := s.Store.UpdateQueue(ctx, was, q, w); err != nil {
		return Queue{}, fmt.Errorf("queue %s: %w", q.ID, err)
	}
	return after, nil
}

// Queue returns the queue id.
func (s *Service) Queue(ctx context.Context, id string) (Queue, error) { return s.Store.Queue(ctx, id) }

// Queues lists the queues of the cluster clusterID by key.
func (s *Service) Queues(ctx context.Context, clusterID string) ([]Queue, error) {
	return s.Store.Queues(ctx, clusterID)
}

// CreatePipeline validates p and creates it with a new ID at the first
// version, in the cluster p.ClusterID.
func (s *Service) CreatePipeline(ctx context.Context, p Pipeline, rcpt receipt.Func[Pipeline]) (Pipeline, error) {
	if err := p.Validate(); err != nil {
		return Pipeline{}, err
	}
	p.ID, p.Version = s.id(), state.First
	w, err := receipt.For(rcpt, p)
	if err != nil {
		return Pipeline{}, err
	}
	if err := s.Store.CreatePipeline(ctx, p, w); err != nil {
		return Pipeline{}, fmt.Errorf("pipeline %q: %w", p.Slug, err)
	}
	return p, nil
}

// UpdatePipeline changes every field of the pipeline p.ID but its
// cluster and slug, which don't change, at p.Version.
func (s *Service) UpdatePipeline(ctx context.Context, p Pipeline, rcpt receipt.Func[Pipeline]) (Pipeline, error) {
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
	after := p
	after.Version = p.Version.Next()
	w, err := receipt.For(rcpt, after)
	if err != nil {
		return Pipeline{}, err
	}
	if err := s.Store.UpdatePipeline(ctx, was, p, w); err != nil {
		return Pipeline{}, fmt.Errorf("pipeline %s: %w", p.ID, err)
	}
	return after, nil
}

// Pipeline returns the pipeline id.
func (s *Service) Pipeline(ctx context.Context, id string) (Pipeline, error) {
	return s.Store.Pipeline(ctx, id)
}

// Pipelines lists the pipelines by slug.
func (s *Service) Pipelines(ctx context.Context) ([]Pipeline, error) { return s.Store.Pipelines(ctx) }

// SetGlobalLimits validates g and writes it at g.Version, which is 0 for
// the first limits set.
func (s *Service) SetGlobalLimits(ctx context.Context, g GlobalLimits, rcpt receipt.Func[GlobalLimits]) (GlobalLimits, error) {
	if err := g.Validate(); err != nil {
		return GlobalLimits{}, err
	}
	after := g
	after.Version = g.Version.Next()
	w, err := receipt.For(rcpt, after)
	if err != nil {
		return GlobalLimits{}, err
	}
	if err := s.Store.SetGlobalLimits(ctx, g, w); err != nil {
		return GlobalLimits{}, fmt.Errorf("global limits: %w", err)
	}
	return after, nil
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
