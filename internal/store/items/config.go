package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Cluster is a cluster: `CLUSTER#<clusterID>` / `CLUSTER`, listed under
// `ORG#CLUSTERS` by name.
type Cluster struct {
	ID          string        `dynamodbav:"id"`
	Name        string        `dynamodbav:"name"`
	Description string        `dynamodbav:"description,omitempty"`
	Version     state.Version `dynamodbav:"version"`
	// DefaultQueue is the ID of the queue a job with no queue rule
	// targets, when the cluster has one.
	DefaultQueue string `dynamodbav:"default_queue,omitempty"`
	// Children counts its queues and pipelines (childCount), and Counted
	// says it has from its creation: a cluster created before the count
	// existed has a count that misses the queues and pipelines created
	// before it.
	Children int  `dynamodbav:"children"`
	Counted  bool `dynamodbav:"children_counted,omitempty"`
}

// ClusterKey is the key of the cluster id.
func ClusterKey(id string) store.Key { return store.Key{PK: "CLUSTER#" + id, SK: "CLUSTER"} }

// Key implements Keyed.
func (c Cluster) Key() store.Key { return ClusterKey(c.ID) }

// Parent implements Parented.
func (c Cluster) Parent() store.Key { return store.Key{PK: orgClusters, SK: c.Name} }

// Queue is a queue: `QUEUE#<queueID>` / `QUEUE`, listed under its cluster
// by key.
type Queue struct {
	ID          string `dynamodbav:"id"`
	ClusterID   string `dynamodbav:"cluster_id"`
	QueueKey    string `dynamodbav:"key"`
	Description string `dynamodbav:"description,omitempty"`
	Default     bool   `dynamodbav:"default"`
	// Backend names its template's execution backend; absent for the
	// deployment's default.
	Backend   string `dynamodbav:"backend,omitempty"`
	Image     string `dynamodbav:"image"`
	MilliCPU  int    `dynamodbav:"milli_cpu"`
	MemoryMiB int    `dynamodbav:"memory_mib"`
	DiskMiB   int    `dynamodbav:"disk_mib"`
	Arch      string `dynamodbav:"arch"`
	// Tags are its template's agent tags.
	Tags map[string]string `dynamodbav:"tags,omitempty"`
	// HourlyPriceMicros and ExpectedMinutes price its template for the
	// spending estimate.
	HourlyPriceMicros int64 `dynamodbav:"hourly_price_micros,omitempty"`
	ExpectedMinutes   int   `dynamodbav:"expected_minutes,omitempty"`
	// WorkloadIdentity gives its jobs AWS credentials scoped to each job.
	WorkloadIdentity bool          `dynamodbav:"workload_identity,omitempty"`
	Version          state.Version `dynamodbav:"version"`
	// Limit copies the limit its capacity counter holds, written in the
	// same transaction; the counter's is the one a reservation checks.
	Limit int `dynamodbav:"limit,omitempty"`
}

// QueueKey is the key of the queue id.
func QueueKey(id string) store.Key { return store.Key{PK: "QUEUE#" + id, SK: "QUEUE"} }

// Key implements Keyed.
func (q Queue) Key() store.Key { return QueueKey(q.ID) }

// Parent implements Parented.
func (q Queue) Parent() store.Key { return store.Key{PK: "CLUSTER#" + q.ClusterID, SK: q.QueueKey} }

// Parent implements Parented: a pipeline is listed under `ORG#PIPELINES`
// by slug.
func (p Pipeline) Parent() store.Key { return store.Key{PK: orgPipelines, SK: p.Slug} }

// QueueCapacityKey and PipelineCapacityKey are the keys of a queue's and a
// pipeline's capacity counters.
func QueueCapacityKey(id string) store.Key {
	return store.Key{PK: "CAPACITY#QUEUE#" + id, SK: "COUNTER"}
}

// PipelineCapacityKey is the key of the pipeline id's capacity counter.
func PipelineCapacityKey(id string) store.Key {
	return store.Key{PK: "CAPACITY#PIPELINE#" + id, SK: "COUNTER"}
}

// OrgConfigKey is the key of the organization's configuration, which
// holds the spending limit and the global limits' version.
var OrgConfigKey = store.Key{PK: "ORG", SK: "CONFIG"}

// The by_parent partitions the organization's entities are listed in.
const (
	orgClusters  = "ORG#CLUSTERS"
	orgPipelines = "ORG#PIPELINES"
	byParent     = "by_parent"
)

// The keys of the guards that keep names unique: each holds the ID of the
// entity that took the name, and is created in the entity's own
// transaction on the condition that it doesn't exist.
func clusterNameKey(name string) store.Key {
	return store.Key{PK: "ORG", SK: "CLUSTERNAME#" + name}
}

// queueKeyPrefix starts the sort key of every queue key guard.
const queueKeyPrefix = "QUEUEKEY#"

// QueueKeyKey is the key of the guard that keeps a queue key unique in
// its cluster, and through which the cluster lists its queues.
func QueueKeyKey(clusterID, key string) store.Key {
	return store.Key{PK: "CLUSTER#" + clusterID, SK: queueKeyPrefix + key}
}

func pipelineSlugKey(slug string) store.Key {
	return store.Key{PK: "ORG", SK: "PIPELINESLUG#" + slug}
}

// Config keeps the operator's configuration in the table. It implements
// config.Store.
type Config struct {
	Table *store.Table
	// Now is the clock that picks the month a spending limit change sets;
	// time.Now when nil.
	Now func() time.Time
}

var _ config.Store = Config{}

func (c Config) now() time.Time {
	if c.Now == nil {
		return time.Now()
	}
	return c.Now()
}

var (
	versioned = expression.Name(store.VersionAttribute)
	missing   = expression.AttributeNotExists(expression.Name("pk"))
	present   = expression.AttributeExists(expression.Name("pk"))
)

func guard(k store.Key, id string) store.Item {
	return store.Item{
		"pk": &types.AttributeValueMemberS{Value: k.PK},
		"sk": &types.AttributeValueMemberS{Value: k.SK},
		"id": &types.AttributeValueMemberS{Value: id},
	}
}

// counter is a new capacity counter with nothing in use and limit, if set.
func counter(k store.Key, limit config.Limit) store.Item {
	it := store.Item{
		"pk":  &types.AttributeValueMemberS{Value: k.PK},
		"sk":  &types.AttributeValueMemberS{Value: k.SK},
		inUse: &types.AttributeValueMemberN{Value: "0"},
	}
	if limit > 0 {
		it["limit"] = &types.AttributeValueMemberN{Value: fmt.Sprint(int(limit))}
	}
	return it
}

// limitUpdate sets or removes the limit attribute.
func limitUpdate(u expression.UpdateBuilder, limit config.Limit) expression.UpdateBuilder {
	if limit > 0 {
		return u.Set(expression.Name("limit"), expression.Value(int(limit)))
	}
	return u.Remove(expression.Name("limit"))
}

// cancelled is the action that cancelled tx, or -1 when err isn't a
// failed condition.
func cancelled(err error) (int, store.Item) {
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return txErr.Index, txErr.Current
	}
	return -1, nil
}

// conflicted reports a transaction DynamoDB cancelled because another
// write touched one of its items: for an update, the version it was
// computed from may no longer hold, so the caller rereads.
func conflicted(err error) bool {
	var txErr *store.TxError
	return errors.As(err, &txErr) && txErr.Code == store.CodeTransactionConflict
}

// stale is the error for an update refused at index 0, the entity itself.
func stale(current store.Item, from state.Version) error {
	if current == nil {
		return config.ErrNotFound
	}
	v, err := Decode[struct {
		Version state.Version `dynamodbav:"version"`
	}](current)
	if err != nil {
		return err
	}
	return fmt.Errorf("at version %d, not %d: %w", v.Version, from, config.ErrStale)
}

// configGet reads the item at k strongly, as a T.
func configGet[T any](ctx context.Context, t *store.Table, k store.Key) (T, error) {
	it, err := t.Get(ctx, k, true)
	if errors.Is(err, store.ErrNotFound) {
		var zero T
		return zero, config.ErrNotFound
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return Decode[T](it)
}

// named reads the guard at k and the entity it points to, at key(id).
func named[T any](ctx context.Context, t *store.Table, k store.Key, key func(string) store.Key) (T, error) {
	g, err := configGet[struct {
		ID string `dynamodbav:"id"`
	}](ctx, t, k)
	if err != nil {
		var zero T
		return zero, err
	}
	return configGet[T](ctx, t, key(g.ID))
}

// children lists the by_parent partition pk as Ts.
func children[T any](ctx context.Context, t *store.Table, pk string) ([]T, error) {
	its, err := t.IndexAll(ctx, byParent, parentPK, pk)
	if err != nil {
		return nil, err
	}
	out := make([]T, 0, len(its))
	for _, it := range its {
		v, err := Decode[T](it)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// CreateCluster implements config.Store.
func (c Config) CreateCluster(ctx context.Context, cl config.Cluster, receipt idempotency.Write) error {
	it, err := Encode(Cluster{ID: cl.ID, Name: cl.Name, Description: cl.Description, Version: cl.Version, Counted: true})
	if err != nil {
		return err
	}
	err = c.Table.Write(ctx, new(store.Tx).
		Put(it, missing).
		Put(guard(clusterNameKey(cl.Name), cl.ID), missing).
		Receipt(receipt))
	switch i, _ := cancelled(err); i {
	case 0:
		return fmt.Errorf("id %s: %w", cl.ID, config.ErrExists)
	case 1:
		return fmt.Errorf("name %q: %w", cl.Name, config.ErrExists)
	}
	return err
}

// UpdateCluster implements config.Store. A rename moves the name's guard
// in the same transaction.
func (c Config) UpdateCluster(ctx context.Context, cl config.Cluster, receipt idempotency.Write) error {
	was, err := configGet[Cluster](ctx, c.Table, ClusterKey(cl.ID))
	if err != nil {
		return err
	}
	tx := new(store.Tx).Update(ClusterKey(cl.ID),
		optional(expression.Set(expression.Name("name"), expression.Value(cl.Name)).
			Set(expression.Name(parentSK), expression.Value(cl.Name)).
			Set(versioned, expression.Value(cl.Version.Next())), "description", cl.Description),
		versioned.Equal(expression.Value(cl.Version)))
	if was.Name != cl.Name {
		tx.Delete(clusterNameKey(was.Name), expression.Name("id").Equal(expression.Value(cl.ID))).
			Put(guard(clusterNameKey(cl.Name), cl.ID), missing)
	}
	err = c.Table.Write(ctx, tx.Receipt(receipt))
	if conflicted(err) {
		return fmt.Errorf("written concurrently: %w", config.ErrStale)
	}
	switch i, current := cancelled(err); i {
	case 0:
		return stale(current, cl.Version)
	case 1:
		return fmt.Errorf("its name %q was changed by another write: %w", was.Name, config.ErrStale)
	case 2:
		return fmt.Errorf("name %q: %w", cl.Name, config.ErrExists)
	}
	return err
}

// optional sets attribute name to v, or removes it when v is empty, as
// omitempty leaves it out of an item.
func optional(u expression.UpdateBuilder, name, v string) expression.UpdateBuilder {
	if v == "" {
		return u.Remove(expression.Name(name))
	}
	return u.Set(expression.Name(name), expression.Value(v))
}

func (c Cluster) domain() config.Cluster {
	return config.Cluster{ID: c.ID, Name: c.Name, Description: c.Description, Version: c.Version}
}

// Cluster implements config.Store.
func (c Config) Cluster(ctx context.Context, id string) (config.Cluster, error) {
	cl, err := configGet[Cluster](ctx, c.Table, ClusterKey(id))
	return cl.domain(), err
}

// ClusterNamed implements config.Store.
func (c Config) ClusterNamed(ctx context.Context, name string) (config.Cluster, error) {
	cl, err := named[Cluster](ctx, c.Table, clusterNameKey(name), ClusterKey)
	return cl.domain(), err
}

// Clusters implements config.Store.
func (c Config) Clusters(ctx context.Context) ([]config.Cluster, error) {
	cs, err := children[Cluster](ctx, c.Table, orgClusters)
	out := make([]config.Cluster, len(cs))
	for i, cl := range cs {
		out[i] = cl.domain()
	}
	return out, err
}

func queueItem(q config.Queue) Queue {
	r := q.Template.Resources
	return Queue{
		ID: q.ID, ClusterID: q.ClusterID, QueueKey: q.Key, Description: q.Description, Default: q.Default, Backend: q.Template.Backend, Image: q.Template.Image,
		MilliCPU: r.MilliCPU, MemoryMiB: r.MemoryMiB, DiskMiB: r.DiskMiB, Arch: r.Arch, Tags: q.Template.Tags,
		HourlyPriceMicros: q.Template.HourlyPriceMicros, ExpectedMinutes: q.Template.ExpectedMinutes, WorkloadIdentity: q.Template.WorkloadIdentity,
		Limit: int(q.Limit), Version: q.Version,
	}
}

func (q Queue) domain() config.Queue {
	return config.Queue{
		ID: q.ID, ClusterID: q.ClusterID, Key: q.QueueKey, Description: q.Description, Default: q.Default, Limit: config.Limit(q.Limit),
		Template: config.Template{Backend: q.Backend, Image: q.Image, Resources: config.Resources{
			MilliCPU: q.MilliCPU, MemoryMiB: q.MemoryMiB, DiskMiB: q.DiskMiB, Arch: q.Arch,
		}, Tags: q.Tags, HourlyPriceMicros: q.HourlyPriceMicros, ExpectedMinutes: q.ExpectedMinutes, WorkloadIdentity: q.WorkloadIdentity},
		Version: q.Version,
	}
}

var defaultQueue = expression.Name("default_queue")

// CreateQueue implements config.Store. The cluster is checked, or for a
// default queue claimed, in the same transaction.
func (c Config) CreateQueue(ctx context.Context, q config.Queue, receipt idempotency.Write) error {
	it, err := Encode(queueItem(q))
	if err != nil {
		return err
	}
	tx := new(store.Tx).
		Put(it, missing).
		Put(guard(QueueKeyKey(q.ClusterID, q.Key), q.ID), missing).
		Put(counter(QueueCapacityKey(q.ID), q.Limit), missing)
	child := expression.Add(childCount, expression.Value(1))
	if q.Default {
		tx.Update(ClusterKey(q.ClusterID), child.Set(defaultQueue, expression.Value(q.ID)),
			present.And(expression.AttributeNotExists(defaultQueue)))
	} else {
		tx.Update(ClusterKey(q.ClusterID), child, present)
	}
	err = writeChild(ctx, c.Table, tx.Receipt(receipt))
	switch i, current := cancelled(err); i {
	case 0, 2:
		return fmt.Errorf("id %s: %w", q.ID, config.ErrExists)
	case 1:
		return fmt.Errorf("key %q: %w", q.Key, config.ErrExists)
	case 3:
		if current == nil {
			return fmt.Errorf("cluster %s: %w", q.ClusterID, config.ErrNotFound)
		}
		return fmt.Errorf("cluster %s already has a default queue: %w", q.ClusterID, config.ErrExists)
	}
	return err
}

// UpdateQueue implements config.Store. The capacity counter, which every
// reservation in the queue writes, joins the transaction only when the
// limit changes.
func (c Config) UpdateQueue(ctx context.Context, was, q config.Queue, receipt idempotency.Write) error {
	r := q.Template.Resources
	upd := expression.Set(expression.Name("default"), expression.Value(q.Default)).
		Set(expression.Name("image"), expression.Value(q.Template.Image)).
		Set(expression.Name("milli_cpu"), expression.Value(r.MilliCPU)).
		Set(expression.Name("memory_mib"), expression.Value(r.MemoryMiB)).
		Set(expression.Name("disk_mib"), expression.Value(r.DiskMiB)).
		Set(expression.Name("arch"), expression.Value(r.Arch)).
		Set(expression.Name("hourly_price_micros"), expression.Value(q.Template.HourlyPriceMicros)).
		Set(expression.Name("expected_minutes"), expression.Value(q.Template.ExpectedMinutes)).
		Set(expression.Name("workload_identity"), expression.Value(q.Template.WorkloadIdentity)).
		Set(versioned, expression.Value(q.Version.Next()))
	if q.Template.Backend != "" {
		upd = upd.Set(expression.Name("backend"), expression.Value(q.Template.Backend))
	} else {
		upd = upd.Remove(expression.Name("backend"))
	}
	if len(q.Template.Tags) > 0 {
		upd = upd.Set(expression.Name("tags"), expression.Value(q.Template.Tags))
	} else {
		upd = upd.Remove(expression.Name("tags"))
	}
	upd = optional(upd, "description", q.Description)
	tx := new(store.Tx).
		Update(QueueKey(q.ID), limitUpdate(upd, q.Limit), versioned.Equal(expression.Value(q.Version)))
	if q.Limit != was.Limit {
		tx.Update(QueueCapacityKey(q.ID), limitUpdate(expression.Set(expression.Name(inUse), expression.IfNotExists(expression.Name(inUse), expression.Value(0))), q.Limit), expression.ConditionBuilder{})
	}
	cluster := tx.Len()
	switch {
	case q.Default && !was.Default:
		tx.Update(ClusterKey(q.ClusterID), expression.Set(defaultQueue, expression.Value(q.ID)),
			present.And(expression.AttributeNotExists(defaultQueue)))
	case !q.Default && was.Default:
		tx.Update(ClusterKey(q.ClusterID), expression.Remove(defaultQueue),
			defaultQueue.Equal(expression.Value(q.ID)))
	}
	err := c.Table.Write(ctx, tx.Receipt(receipt))
	if conflicted(err) {
		return fmt.Errorf("written concurrently: %w", config.ErrStale)
	}
	switch i, current := cancelled(err); i {
	case 0:
		return stale(current, q.Version)
	case cluster:
		if q.Default {
			return fmt.Errorf("cluster %s already has a default queue: %w", q.ClusterID, config.ErrExists)
		}
		return fmt.Errorf("cluster %s's default queue changed: %w", q.ClusterID, config.ErrStale)
	}
	return err
}

// Queue implements config.Store.
func (c Config) Queue(ctx context.Context, id string) (config.Queue, error) {
	q, err := configGet[Queue](ctx, c.Table, QueueKey(id))
	return q.domain(), err
}

// QueueKeyed implements config.Store.
func (c Config) QueueKeyed(ctx context.Context, clusterID, key string) (config.Queue, error) {
	q, err := named[Queue](ctx, c.Table, QueueKeyKey(clusterID, key), QueueKey)
	return q.domain(), err
}

// Queues implements config.Store.
func (c Config) Queues(ctx context.Context, clusterID string) ([]config.Queue, error) {
	qs, err := children[Queue](ctx, c.Table, "CLUSTER#"+clusterID)
	out := make([]config.Queue, len(qs))
	for i, q := range qs {
		out[i] = q.domain()
	}
	return out, err
}

func (p Pipeline) domain() config.Pipeline {
	return config.Pipeline{
		ID: p.ID, ClusterID: p.ClusterID, Slug: p.Slug, Name: p.Name, Steps: p.Steps, Repository: p.Repository, DefaultBranch: p.DefaultBranch,
		Limit: config.Limit(p.Limit), Priority: p.Priority, Version: p.Version,
		DefaultTimeout: p.DefaultTimeout, MaximumTimeout: p.MaximumTimeout,
		OIDCAudiences:          p.OIDCAudiences,
		SkipQueuedBranchBuilds: p.SkipQueuedBranchBuilds, SkipQueuedBranchBuildsFilter: p.SkipQueuedBranchBuildsFilter,
		CancelRunningBranchBuilds: p.CancelRunningBranchBuilds, CancelRunningBranchBuildsFilter: p.CancelRunningBranchBuildsFilter,
	}
}

// CreatePipeline implements config.Store. Its first build is number 1.
func (c Config) CreatePipeline(ctx context.Context, p config.Pipeline, receipt idempotency.Write) error {
	it, err := Encode(Pipeline{
		ID: p.ID, ClusterID: p.ClusterID, Slug: p.Slug, Name: p.Name, Steps: p.Steps, Repository: p.Repository, DefaultBranch: p.DefaultBranch,
		Limit: int(p.Limit), Priority: p.Priority, Version: p.Version, NextBuildNumber: 1,
		DefaultTimeout: p.DefaultTimeout, MaximumTimeout: p.MaximumTimeout,
		OIDCAudiences:          p.OIDCAudiences,
		SkipQueuedBranchBuilds: p.SkipQueuedBranchBuilds, SkipQueuedBranchBuildsFilter: p.SkipQueuedBranchBuildsFilter,
		CancelRunningBranchBuilds: p.CancelRunningBranchBuilds, CancelRunningBranchBuildsFilter: p.CancelRunningBranchBuildsFilter,
	})
	if err != nil {
		return err
	}
	err = writeChild(ctx, c.Table, new(store.Tx).
		Put(it, missing).
		Put(guard(pipelineSlugKey(p.Slug), p.ID), missing).
		Put(counter(PipelineCapacityKey(p.ID), p.Limit), missing).
		Update(ClusterKey(p.ClusterID), expression.Add(childCount, expression.Value(1)), present).
		Receipt(receipt))
	switch i, _ := cancelled(err); i {
	case 0, 2:
		return fmt.Errorf("id %s: %w", p.ID, config.ErrExists)
	case 1:
		return fmt.Errorf("slug %q: %w", p.Slug, config.ErrExists)
	case 3:
		return fmt.Errorf("cluster %s: %w", p.ClusterID, config.ErrNotFound)
	}
	return err
}

// UpdatePipeline implements config.Store. It leaves the build number
// alone, and writes the capacity counter only when the limit changes.
func (c Config) UpdatePipeline(ctx context.Context, was, p config.Pipeline, receipt idempotency.Write) error {
	upd := expression.Set(expression.Name("repository"), expression.Value(p.Repository)).
		Set(expression.Name("default_branch"), expression.Value(p.DefaultBranch)).
		Set(versioned, expression.Value(p.Version.Next()))
	for name, v := range map[string]int{"priority": p.Priority, "default_timeout_minutes": p.DefaultTimeout, "maximum_timeout_minutes": p.MaximumTimeout} {
		if v != 0 {
			upd = upd.Set(expression.Name(name), expression.Value(v))
		} else {
			upd = upd.Remove(expression.Name(name))
		}
	}
	if len(p.OIDCAudiences) > 0 {
		upd = upd.Set(expression.Name("oidc_audiences"), expression.Value(p.OIDCAudiences))
	} else {
		upd = upd.Remove(expression.Name("oidc_audiences"))
	}
	for name, on := range map[string]bool{"skip_queued_branch_builds": p.SkipQueuedBranchBuilds, "cancel_running_branch_builds": p.CancelRunningBranchBuilds} {
		if on {
			upd = upd.Set(expression.Name(name), expression.Value(true))
		} else {
			upd = upd.Remove(expression.Name(name))
		}
	}
	upd = optional(optional(upd, "name", p.Name), "steps", p.Steps)
	upd = optional(optional(upd, "skip_queued_branch_builds_filter", p.SkipQueuedBranchBuildsFilter), "cancel_running_branch_builds_filter", p.CancelRunningBranchBuildsFilter)
	tx := new(store.Tx).
		Update(PipelineKey(p.ID), limitUpdate(upd, p.Limit), versioned.Equal(expression.Value(p.Version)))
	if p.Limit != was.Limit {
		tx.Update(PipelineCapacityKey(p.ID), limitUpdate(expression.Set(expression.Name(inUse), expression.IfNotExists(expression.Name(inUse), expression.Value(0))), p.Limit), expression.ConditionBuilder{})
	}
	err := c.Table.Write(ctx, tx.Receipt(receipt))
	if conflicted(err) {
		return fmt.Errorf("written concurrently: %w", config.ErrStale)
	}
	if i, current := cancelled(err); i == 0 {
		return stale(current, p.Version)
	}
	return err
}

// Pipeline implements config.Store.
func (c Config) Pipeline(ctx context.Context, id string) (config.Pipeline, error) {
	p, err := configGet[Pipeline](ctx, c.Table, PipelineKey(id))
	return p.domain(), err
}

// PipelineSlugged implements config.Store.
func (c Config) PipelineSlugged(ctx context.Context, slug string) (config.Pipeline, error) {
	p, err := named[Pipeline](ctx, c.Table, pipelineSlugKey(slug), PipelineKey)
	return p.domain(), err
}

// Pipelines implements config.Store.
func (c Config) Pipelines(ctx context.Context) ([]config.Pipeline, error) {
	ps, err := children[Pipeline](ctx, c.Table, orgPipelines)
	out := make([]config.Pipeline, len(ps))
	for i, p := range ps {
		out[i] = p.domain()
	}
	return out, err
}

// SetGlobalLimits implements config.Store. The spending limit and the
// version are on the organization's configuration, and the environment
// limit on the global capacity counter, written together with the
// current month's spending ledger, whose limit a reservation checks; a
// later month's ledger takes the limit when it is created.
func (c Config) SetGlobalLimits(ctx context.Context, g config.GlobalLimits, receipt idempotency.Write) error {
	cond := versioned.Equal(expression.Value(g.Version))
	if g.Version == 0 {
		cond = expression.AttributeNotExists(versioned)
	}
	org := expression.Set(versioned, expression.Value(g.Version.Next()))
	if g.SpendingMicros != nil {
		org = org.Set(expression.Name("spending_limit"), expression.Value(*g.SpendingMicros))
	} else {
		org = org.Remove(expression.Name("spending_limit"))
	}
	err := c.Table.Write(ctx, new(store.Tx).
		Update(OrgConfigKey, org, cond).
		Update(GlobalCapacityKey, limitUpdate(expression.Set(expression.Name(inUse), expression.IfNotExists(expression.Name(inUse), expression.Value(0))).
			Set(expression.Name(operatorSet), expression.Value(true)), config.Limit(g.Environments)), expression.ConditionBuilder{}).
		Update(SpendingLedgerKey(spending.Month(c.now())), ledgerLimit(g.SpendingMicros), expression.ConditionBuilder{}).
		Receipt(receipt))
	if conflicted(err) {
		return fmt.Errorf("written concurrently: %w", config.ErrStale)
	}
	if i, current := cancelled(err); i == 0 {
		if current == nil {
			return fmt.Errorf("not yet set: %w", config.ErrStale)
		}
		return stale(current, g.Version)
	}
	return err
}

// GlobalLimits implements config.Store.
func (c Config) GlobalLimits(ctx context.Context) (config.GlobalLimits, error) {
	org, err := configGet[struct {
		Version  state.Version `dynamodbav:"version"`
		Spending *int64        `dynamodbav:"spending_limit"`
	}](ctx, c.Table, OrgConfigKey)
	if err != nil {
		return config.GlobalLimits{}, err
	}
	if org.Version == 0 {
		return config.GlobalLimits{}, config.ErrNotFound
	}
	global, err := GlobalCapacity(ctx, c.Table)
	if errors.Is(err, store.ErrNotFound) {
		return config.GlobalLimits{}, config.ErrNotFound
	}
	if err != nil {
		return config.GlobalLimits{}, err
	}
	return config.GlobalLimits{Environments: global.Limit, SpendingMicros: org.Spending, Version: org.Version}, nil
}
