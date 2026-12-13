package items

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// childCount counts a cluster's queues and pipelines: each create adds one
// and each delete takes one away, in its own transaction, so a cluster's
// delete is conditioned on none being left.
var childCount = expression.Name("children")

// writeChild writes tx, which creates a queue or a pipeline and counts it
// on its cluster's item. Creates in one cluster all write that item, so
// one a concurrent create cancelled is written again, a few times.
func writeChild(ctx context.Context, t *store.Table, tx *store.Tx) error {
	var err error
	for attempt := range 5 {
		if err = t.Write(ctx, tx); !conflicted(err) {
			return err
		}
		if err := backoff(ctx, attempt); err != nil {
			return err
		}
	}
	return err
}

// idle is the condition that a counter is absent or has nothing in use.
var idle = expression.AttributeNotExists(expression.Name("pk")).Or(expression.Name(inUse).Equal(expression.Value(0)))

// count reads the in_use of the counter at k, strongly; 0 when it is
// absent.
func (c Config) count(ctx context.Context, k store.Key) (int, error) {
	v, err := configGet[struct {
		InUse int `dynamodbav:"in_use"`
	}](ctx, c.Table, k)
	if err != nil && !errors.Is(err, config.ErrNotFound) {
		return 0, err
	}
	return v.InUse, nil
}

// ClusterUse implements config.Store. Its queues and pipelines are read
// from the by_parent index; its children count strongly.
func (c Config) ClusterUse(ctx context.Context, id string) (config.ClusterUse, error) {
	cl, err := configGet[Cluster](ctx, c.Table, ClusterKey(id))
	if err != nil {
		return config.ClusterUse{}, err
	}
	u := config.ClusterUse{Cluster: cl.domain(), Children: cl.Children, Counted: cl.Counted}
	qs, err := children[Queue](ctx, c.Table, "CLUSTER#"+id)
	if err != nil {
		return config.ClusterUse{}, err
	}
	for _, q := range qs {
		u.Queues = append(u.Queues, q.QueueKey)
	}
	ps, err := c.Pipelines(ctx)
	if err != nil {
		return config.ClusterUse{}, err
	}
	for _, p := range ps {
		if p.ClusterID == id {
			u.Pipelines = append(u.Pipelines, p.Slug)
		}
	}
	return u, nil
}

// DeleteCluster implements config.Store: the cluster, on the condition
// that it is at the version read and has no queue or pipeline left, and
// its name guard. A cluster created before it counted its children may
// count below zero once one is deleted, which is still none left.
func (c Config) DeleteCluster(ctx context.Context, u config.ClusterUse, receipt idempotency.Write) error {
	cond := versioned.Equal(expression.Value(u.Cluster.Version)).
		And(expression.AttributeNotExists(childCount).Or(childCount.LessThanEqual(expression.Value(0)))).
		And(expression.AttributeNotExists(defaultQueue))
	err := c.Table.Write(ctx, new(store.Tx).
		Delete(ClusterKey(u.Cluster.ID), cond).
		Delete(clusterNameKey(u.Cluster.Name), expression.Name("id").Equal(expression.Value(u.Cluster.ID))).
		Receipt(receipt))
	return deleted(err)
}

// QueueUse implements config.Store. The jobs its environments hold are
// read from the live_envs index only when its counter has environments
// in use.
func (c Config) QueueUse(ctx context.Context, id string) (config.QueueUse, error) {
	q, err := configGet[Queue](ctx, c.Table, QueueKey(id))
	if err != nil {
		return config.QueueUse{}, err
	}
	u := config.QueueUse{Queue: q.domain(), Runnable: map[string]int{}}
	if u.InUse, err = c.count(ctx, QueueCapacityKey(id)); err != nil {
		return config.QueueUse{}, err
	}
	if u.Executing, err = c.count(ctx, ExecutingKey(capacity.Key{Scope: capacity.ScopeQueue, ID: id})); err != nil {
		return config.QueueUse{}, err
	}
	shares, err := c.Table.Range(ctx, SharePartition(id), sharePrefix)
	if err != nil {
		return config.QueueUse{}, err
	}
	for _, it := range shares {
		k, err := store.KeyOf(it)
		if err != nil {
			return config.QueueUse{}, err
		}
		s, err := Decode[Share](it)
		if err != nil {
			return config.QueueUse{}, err
		}
		p := strings.TrimPrefix(k.SK, sharePrefix)
		u.Shares = append(u.Shares, p)
		u.Runnable[p] = s.Runnable
	}
	if u.InUse > 0 {
		if u.Jobs, err = c.liveJobs(ctx, id); err != nil {
			return config.QueueUse{}, err
		}
	}
	return u, nil
}

// liveJobs lists the jobs that queue's environments which haven't ended
// hold, from every live_envs partition.
func (c Config) liveJobs(ctx context.Context, queue string) ([]string, error) {
	var out []string
	for shard := range LiveShards {
		its, err := c.Table.IndexAll(ctx, "live_envs", "live_pk", fmt.Sprintf("LIVE#%d", shard))
		if err != nil {
			return nil, err
		}
		for _, it := range its {
			e, err := Decode[Environment](it)
			if err != nil {
				return nil, err
			}
			if e.QueueID == queue && e.JobID != "" && !state.Env.Terminal(e.State) {
				out = append(out, e.JobID)
			}
		}
	}
	slices.Sort(out)
	return out, nil
}

// maxShares bounds the fair-share items a queue's delete removes in its
// own transaction; it removes the rest first, in transactions of their
// own, each on the same condition.
const maxShares = store.MaxTxActions - 10

// DeleteQueue implements config.Store: the queue at the version read, its
// key guard, its counters on the condition that nothing is in use, its
// fair-share items on the condition that none has a runnable job, and
// one child of its cluster, whose default it stops being.
func (c Config) DeleteQueue(ctx context.Context, u config.QueueUse, receipt idempotency.Write) error {
	q := u.Queue
	// A share item with no runnable job and no environment; one a
	// reservation counts an environment in again keeps the queue.
	envs := expression.Name("envs")
	none := expression.AttributeNotExists(expression.Name("pk")).Or(
		expression.Name("runnable").LessThanEqual(expression.Value(0)).
			And(expression.AttributeNotExists(envs).Or(envs.LessThanEqual(expression.Value(0)))))
	shares := u.Shares
	for len(shares) > maxShares {
		n := min(len(shares)-maxShares, store.MaxTxActions)
		tx := new(store.Tx)
		for _, p := range shares[:n] {
			tx.Delete(ShareKey(q.ID, p), none)
		}
		if err := deleted(c.Table.Write(ctx, tx)); err != nil {
			return err
		}
		shares = shares[n:]
	}
	cluster := expression.Add(childCount, expression.Value(-1))
	clusterCond := present
	if q.Default {
		cluster = cluster.Remove(defaultQueue)
		clusterCond = clusterCond.And(defaultQueue.Equal(expression.Value(q.ID)))
	}
	tx := new(store.Tx).
		Delete(QueueKey(q.ID), versioned.Equal(expression.Value(q.Version))).
		Delete(queueKeyKey(q.ClusterID, q.Key), expression.Name("id").Equal(expression.Value(q.ID))).
		Delete(QueueCapacityKey(q.ID), idle).
		Delete(ExecutingKey(capacity.Key{Scope: capacity.ScopeQueue, ID: q.ID}), idle).
		Update(ClusterKey(q.ClusterID), cluster, clusterCond)
	for _, p := range shares {
		tx.Delete(ShareKey(q.ID, p), none)
	}
	return deleted(c.Table.Write(ctx, tx.Receipt(receipt)))
}

// IndexLag bounds how long the by_parent index takes to list a build
// after its submission; DynamoDB propagates to a global secondary index
// within a fraction of a second under normal conditions
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html#GSI.Writes).
const IndexLag = time.Minute

// PipelineUse implements config.Store. Its builds are read from the
// by_parent index, every one, since one that hasn't ended may be old.
// The index can lag, so while its latest build was submitted within
// IndexLag, a number below the next build number that the index doesn't
// list is Unlisted: builds take every number in turn. Past that, an
// unlisted number is a build that retention removed.
func (c Config) PipelineUse(ctx context.Context, id string) (config.PipelineUse, error) {
	p, err := configGet[Pipeline](ctx, c.Table, PipelineKey(id))
	if err != nil {
		return config.PipelineUse{}, err
	}
	u := config.PipelineUse{Pipeline: p.domain(), NextBuild: p.NextBuildNumber}
	if u.InUse, err = c.count(ctx, PipelineCapacityKey(id)); err != nil {
		return config.PipelineUse{}, err
	}
	if u.Executing, err = c.count(ctx, ExecutingKey(capacity.Key{Scope: capacity.ScopePipeline, ID: id})); err != nil {
		return config.PipelineUse{}, err
	}
	builds, err := children[Build](ctx, c.Table, "PIPELINE#"+id)
	if err != nil {
		return config.PipelineUse{}, err
	}
	listed := map[uint64]bool{}
	for _, b := range builds {
		listed[b.Number] = true
		if !state.Build.Terminal(b.State) {
			u.Builds = append(u.Builds, b.Number)
		}
	}
	last, err := parseTime(p.LastBuildAt)
	if err != nil {
		return config.PipelineUse{}, err
	}
	for n := uint64(1); n < u.NextBuild && c.now().Sub(last) < IndexLag; n++ {
		if !listed[n] {
			u.Unlisted = append(u.Unlisted, n)
		}
	}
	slices.Sort(u.Builds)
	return u, nil
}

// DeletePipeline implements config.Store: the pipeline at the version and
// next build number read, so a build submitted since refuses it, its
// slug guard, its counters on the condition that nothing is in use, and
// one child of its cluster.
func (c Config) DeletePipeline(ctx context.Context, u config.PipelineUse, receipt idempotency.Write) error {
	p := u.Pipeline
	err := c.Table.Write(ctx, new(store.Tx).
		Delete(PipelineKey(p.ID), versioned.Equal(expression.Value(p.Version)).
			And(expression.Name("next_build_number").Equal(expression.Value(u.NextBuild)))).
		Delete(pipelineSlugKey(p.Slug), expression.Name("id").Equal(expression.Value(p.ID))).
		Delete(PipelineCapacityKey(p.ID), idle).
		Delete(ExecutingKey(capacity.Key{Scope: capacity.ScopePipeline, ID: p.ID}), idle).
		Update(ClusterKey(p.ClusterID), expression.Add(childCount, expression.Value(-1)), present).
		Receipt(receipt))
	return deleted(err)
}

// deleted maps a delete refused by any of its conditions, or by another
// write to one of its items, to config.ErrStale: what its use read no
// longer holds, so the caller reads it again.
func deleted(err error) error {
	if i, _ := cancelled(err); i >= 0 || conflicted(err) {
		return fmt.Errorf("changed since it was read: %w", config.ErrStale)
	}
	return err
}
