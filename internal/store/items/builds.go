package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
)

// BuildGraph is a build's step graph, built once at creation or upload,
// with the jobs of each node: `BUILD#<buildID>` / `GRAPH`. It is apart
// from the build item, whose frequent writes would otherwise each pay for
// the graph's size.
type BuildGraph struct {
	BuildID string        `dynamodbav:"build_id"`
	Version state.Version `dynamodbav:"version"`
	// Graph is the dag.Graph, as JSON, empty when it is past GraphInline
	// and GraphKey names the object that holds it instead.
	Graph    string `dynamodbav:"graph"`
	GraphKey string `dynamodbav:"graph_key,omitempty"`
	// Nodes holds, for each node of Graph by its ID, the latest attempt of
	// each of its jobs and whether its step has a concurrency group.
	Nodes []GraphNode `dynamodbav:"nodes"`
}

// GraphNode is what a BuildGraph records of one node.
type GraphNode struct {
	Jobs             []GraphJob `dynamodbav:"jobs,omitempty"`
	ConcurrencyGroup string     `dynamodbav:"concurrency_group,omitempty"`
	// Retry is its step's retry attribute, as JSON, when it has one.
	Retry string `dynamodbav:"retry,omitempty"`
}

// GraphJob is one of a node's jobs: its latest attempt's ID and its
// soft_fail, as JSON, which a matrix combination may set apart from its
// step's.
type GraphJob struct {
	ID       string `dynamodbav:"id"`
	SoftFail string `dynamodbav:"soft_fail,omitempty"`
}

// BuildGraphKey is the key of buildID's graph.
func BuildGraphKey(buildID string) store.Key {
	return store.Key{PK: "BUILD#" + buildID, SK: "GRAPH"}
}

// Key implements Keyed.
func (g BuildGraph) Key() store.Key { return BuildGraphKey(g.BuildID) }

// buildGet reads the item at key strongly, mapping a missing item to
// build.ErrNotFound.
func buildGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("%s: %w", key, build.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// maxActions is the most actions one transaction may hold
// (https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html).
const maxActions = 100

// Builds evaluates builds on the table: build.Store.
type Builds struct {
	Table *store.Table
	// Blobs keeps the graphs past GraphInline.
	Blobs Blobs
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ build.Store = Builds{}

func (s Builds) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Job reads job id's state and outcome, as a build's snapshot holds it,
// or build.ErrNotFound.
func (s Builds) Job(ctx context.Context, id string) (build.Job, error) {
	j, err := buildGet[Job](ctx, s.Table, JobKey(id))
	if err != nil {
		return build.Job{}, err
	}
	return j.build()
}

// build is what an evaluation reads of j, or an error naming j when its
// created_at is malformed.
func (j Job) build() (build.Job, error) {
	bj := build.Job{
		ID: j.ID, BuildID: j.BuildID, StepID: j.StepID, Attempt: j.Attempt, State: j.State, Version: j.Version,
		Unplaced: j.WaitReason != "", AutoRetries: j.AutoRetries, UploadOrder: j.UploadOrder,
		Priority: int(j.Priority), QueueID: j.QueueID, PipelineID: j.PipelineID, ScheduledAt: j.ScheduledAt,
	}
	t, err := parseTime(j.CreatedAt)
	if err != nil {
		return build.Job{}, fmt.Errorf("job %s: created_at: %w", j.ID, err)
	}
	bj.CreatedAt = t
	if f := j.Finish; f != nil {
		bj.ExitStatus, bj.Signal, bj.SignalReason = f.ExitStatus, f.Signal, f.SignalReason
	}
	return bj, nil
}

// Snapshot implements build.Store, reading the build, its graph and every
// job it names strongly consistent, the jobs in batches.
func (s Builds) Snapshot(ctx context.Context, buildID string) (build.Snapshot, error) {
	b, err := buildGet[Build](ctx, s.Table, BuildKey(buildID))
	if err != nil {
		return build.Snapshot{}, err
	}
	gi, err := buildGet[BuildGraph](ctx, s.Table, BuildGraphKey(buildID))
	if err != nil {
		return build.Snapshot{}, err
	}
	raw, err := gi.graph(ctx, s.Blobs)
	if err != nil {
		return build.Snapshot{}, err
	}
	var g dag.Graph
	if err := json.Unmarshal(raw, &g); err != nil {
		return build.Snapshot{}, fmt.Errorf("build %s: graph: %w", buildID, err)
	}
	if len(gi.Nodes) != len(g.Nodes) {
		return build.Snapshot{}, fmt.Errorf("build %s: the graph has %d nodes and its jobs %d", buildID, len(g.Nodes), len(gi.Nodes))
	}
	snap := build.Snapshot{
		BuildID: buildID, State: b.State, Version: b.Version, BlockedState: b.BlockedState, Graph: &g, GraphVersion: gi.Version,
		Jobs: map[dag.ID][]build.Job{}, Limited: map[dag.ID]bool{}, Retry: map[dag.ID]*pipeline.Retry{},
	}
	if b.CreatedAt != "" {
		if snap.CreatedAt, err = parseTime(b.CreatedAt); err != nil {
			return build.Snapshot{}, fmt.Errorf("build %s: created_at: %w", buildID, err)
		}
	}
	jobs, err := s.jobs(ctx, gi.Nodes)
	if err != nil {
		return build.Snapshot{}, fmt.Errorf("build %s: %w", buildID, err)
	}
	for i, n := range gi.Nodes {
		id := dag.ID(i)
		if n.ConcurrencyGroup != "" {
			snap.Limited[id] = true
		}
		if n.Retry != "" {
			r := &pipeline.Retry{}
			if err := json.Unmarshal([]byte(n.Retry), r); err != nil {
				return build.Snapshot{}, fmt.Errorf("build %s: node %d: retry: %w", buildID, i, err)
			}
			snap.Retry[id] = r
		}
		if snap.Jobs[id], err = nodeJobs(n, jobs); err != nil {
			return build.Snapshot{}, fmt.Errorf("build %s: %w", buildID, err)
		}
	}
	return snap, nil
}

// nodeJobs is n's jobs, read in jobs, each with the soft_fail n records
// of it.
func nodeJobs(n GraphNode, jobs map[string]build.Job) ([]build.Job, error) {
	var out []build.Job
	for _, gj := range n.Jobs {
		bj := jobs[gj.ID]
		if gj.SoftFail != "" {
			bj.SoftFail = &pipeline.SoftFail{}
			if err := json.Unmarshal([]byte(gj.SoftFail), bj.SoftFail); err != nil {
				return nil, fmt.Errorf("job %s: soft_fail: %w", gj.ID, err)
			}
		}
		out = append(out, bj)
	}
	return out, nil
}

// jobs reads every job nodes name, strongly consistent, by ID.
func (s Builds) jobs(ctx context.Context, nodes []GraphNode) (map[string]build.Job, error) {
	var keys []store.Key
	for _, n := range nodes {
		for _, gj := range n.Jobs {
			keys = append(keys, JobKey(gj.ID))
		}
	}
	its, err := s.Table.GetMany(ctx, keys, true)
	if err != nil {
		return nil, err
	}
	out := make(map[string]build.Job, len(its))
	for _, it := range its {
		j, err := Decode[Job](it)
		if err != nil {
			return nil, err
		}
		if out[j.ID], err = j.build(); err != nil {
			return nil, err
		}
	}
	for _, n := range nodes {
		for _, gj := range n.Jobs {
			if _, ok := out[gj.ID]; !ok {
				return nil, fmt.Errorf("job %s: %w", gj.ID, build.ErrNotFound)
			}
		}
	}
	return out, nil
}

// recordTimes keeps a build's started_at and finished_at, as Buildkite's
// build has them. started_at is when it first moves to running or
// failing, which a job starting brings about, or reaches a terminal
// state, so one that goes straight from scheduled to an outcome has both;
// it is never moved once set. finished_at is when it reaches a terminal
// state, and a retry that reopens it removes it.
func recordTimes(u expression.UpdateBuilder, from, to state.BuildState, now time.Time) expression.UpdateBuilder {
	if from == to {
		return u
	}
	end, was := state.Build.Terminal(to), state.Build.Terminal(from)
	if end || to == state.BuildRunning || to == state.BuildFailing {
		started := expression.Name("started_at")
		u = u.Set(started, expression.IfNotExists(started, expression.Value(Time(now))))
	}
	switch {
	case end && !was:
		u = u.Set(expression.Name("finished_at"), expression.Value(Time(now)))
	case was && !end:
		u = u.Remove(expression.Name("finished_at"))
	}
	return u
}

// Write implements build.Store. Each job transition is conditioned on the
// version the plan read, the build's update on its version, which every
// write moves on, so two evaluations of one build never both land, and
// each transaction on the graph's version, so a plan from a graph a retry
// has since changed doesn't land either.
// A plan with more job transitions than a transaction holds goes in
// several, the build's state in the last: each is a consistent step, and
// an evaluation interrupted between them is finished by the next one.
// The plan's receipt goes in the last; a plan that changes nothing else
// commits its receipt alone, while the build is at the plan's version.
func (s Builds) Write(ctx context.Context, p build.Plan) error {
	now := s.now()
	version := p.Build.Version
	if p.Empty() {
		tx := new(store.Tx).
			ConditionCheck(BuildKey(p.BuildID), expression.Name("version").Equal(expression.Value(version))).
			Receipt(p.Receipt)
		err := s.Table.Write(ctx, tx)
		if store.Refused(err) {
			return fmt.Errorf("build %s at version %s: %w", p.BuildID, strconv.FormatUint(uint64(version), 10), errors.Join(build.ErrStale, err))
		}
		return err
	}
	// Every change entering or leaving runnable carries the job it read,
	// checked before the first transaction commits.
	for _, c := range p.Jobs {
		if (c.BecameReady || c.From.State == state.JobRunnable) && c.Job.ID != c.ID {
			return fmt.Errorf("build %s: the plan's change of job %s doesn't carry the job it read", p.BuildID, c.ID)
		}
	}
	jobs := p.Jobs
	// activityAt is the index of the shard's action in the last
	// transaction, if it has one.
	activityAt := -1
	for {
		// A transaction holds the chunk's jobs, one update for each share
		// item they move, the graph's check and the build's update.
		tx := new(store.Tx)
		var shares shareKeyed
		n := 0
		for ; n < len(jobs); n++ {
			c := jobs[n]
			// A job entering or leaving runnable enters or leaves the
			// runnable indexes and its pipeline's runnable count in its
			// queue.
			var share store.Key
			delta := 1
			leaving := c.From.State == state.JobRunnable && !c.BecameReady
			var j Job
			if leaving || c.BecameReady {
				j = placed(c.Job)
			}
			created, err := j.created()
			if err != nil {
				return err
			}
			upd := s.Table.DeadlinesAt(expression.Set(expression.Name("state"), expression.Value(c.To)).
				Set(expression.Name("version"), expression.Value(c.From.Version.Next())),
				state.EntityJob, state.Job.Timers(c.From.State, c.To), created)
			if state.Job.Terminal(c.To) {
				upd = upd.Set(expression.Name("ended_at"), expression.Value(Time(now)))
			} else if state.Job.Terminal(c.From.State) {
				// A reopened job hasn't ended.
				upd = upd.Remove(expression.Name("ended_at"))
			}
			if leaving || c.BecameReady {
				// A job with no pipeline has no share item.
				if j.PipelineID != "" {
					share = ShareKey(j.QueueID, j.PipelineID)
				}
				if leaving {
					upd, delta = runnableRemove(upd), -1
				} else {
					j.SetRunnable(now)
					upd = runnableSet(upd, j)
				}
			}
			// The last transaction also holds the meta-data entries, each
			// retry's items (its job, its job's unplaced marker and the
			// job it retries) and the receipt.
			actions := tx.Len() + 1 + len(shares.order) + 2 + len(p.MetaData) + 3*len(p.Retries) + activityActions(p)
			if p.Receipt != nil {
				actions++
			}
			if share != (store.Key{}) && !shares.has(share) {
				actions++
			}
			if actions > maxActions {
				// The job goes in the next transaction.
				break
			}
			if share != (store.Key{}) {
				shares.add(share, delta)
			}
			if jobCanceling(c.To) {
				upd = recordCancel(upd, p.Cancel)
			}
			tx.Update(JobKey(c.ID), upd,
				expression.Name("version").Equal(expression.Value(c.From.Version)))
		}
		rest := jobs[n:]
		last := len(rest) == 0
		shares.updates(tx)
		bupd := expression.Set(expression.Name("version"), expression.Value(version.Next()))
		if last {
			var created map[state.TimerKind]time.Time
			if !p.CreatedAt.IsZero() {
				created = map[state.TimerKind]time.Time{state.BuildLifetimeTimer: p.CreatedAt}
			}
			bupd = s.Table.DeadlinesAt(bupd.Set(expression.Name("state"), expression.Value(p.State)),
				state.EntityBuild, state.Build.Timers(p.Build.State, p.State), created)
			if buildCanceling(p.State) && p.State != p.Build.State {
				bupd = recordCancel(bupd, p.Cancel)
			}
			bupd = recordTimes(bupd, p.Build.State, p.State, now)
			for _, k := range slices.Sorted(maps.Keys(p.MetaData)) {
				it, err := Encode(MetaData{BuildID: p.BuildID, Name: k, Value: p.MetaData[k]})
				if err != nil {
					return err
				}
				tx.Put(it, expression.ConditionBuilder{})
			}
			if p.BlockedState != "" {
				bupd = bupd.Set(expression.Name("blocked_state"), expression.Value(p.BlockedState))
			} else {
				bupd = bupd.Remove(expression.Name("blocked_state"))
			}
		}
		graphAt := expression.Name("version").Equal(expression.Value(p.GraphVersion))
		if last && len(p.Retries) > 0 {
			gupd, err := s.retries(ctx, tx, p)
			if err != nil {
				return err
			}
			tx.Update(BuildGraphKey(p.BuildID), gupd, graphAt)
		} else {
			tx.ConditionCheck(BuildGraphKey(p.BuildID), graphAt)
		}
		tx.Update(BuildKey(p.BuildID), bupd, expression.Name("version").Equal(expression.Value(version)))
		if last {
			// A build that ends stops counting as activity, and one a
			// retry reopens counts again.
			if activityActions(p) > 0 {
				delta := 1
				if state.Build.Terminal(p.State) {
					delta = -1
				}
				activityAt = tx.Len()
				countActivity(tx, p.BuildID, delta)
			}
			tx.Receipt(p.Receipt)
		}
		if err := writeRetrying(ctx, s.Table, tx, conflictRetries, backoff); err != nil {
			var txErr *store.TxError
			if errors.As(err, &txErr) && last && txErr.Index == activityAt && txErr.Code == store.CodeConditionalCheckFailed {
				// No retry changes a shard that doesn't count the build.
				return fmt.Errorf("build %s: its activity shard doesn't count it: %w", p.BuildID, err)
			}
			if store.Refused(err) {
				return fmt.Errorf("build %s at version %s: %w", p.BuildID, strconv.FormatUint(uint64(version), 10), errors.Join(build.ErrStale, err))
			}
			return err
		}
		version = version.Next()
		if last {
			return nil
		}
		jobs = rest
	}
}

// activityActions is the action a plan takes in its build's activity
// shard, the last transaction's: one when the build ends or a retry
// reopens it, and none otherwise.
func activityActions(p build.Plan) int {
	if state.Build.Terminal(p.Build.State) != state.Build.Terminal(p.State) {
		return 1
	}
	return 0
}

// placed is the part of j's item a job entering the runnable indexes, or
// arming its expiry, needs.
func placed(j build.Job) Job {
	out := Job{
		ID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, Priority: int32(j.Priority),
		ScheduledAt: j.ScheduledAt, UploadOrder: j.UploadOrder,
	}
	if !j.CreatedAt.IsZero() {
		out.CreatedAt = Time(j.CreatedAt)
	}
	return out
}

// jobCanceling and buildCanceling report whether a job or build entering
// s is being canceled.
func jobCanceling(s state.JobState) bool { return s == state.JobCanceling || s == state.JobCanceled }

func buildCanceling(s state.BuildState) bool {
	return s == state.BuildCanceling || s == state.BuildCanceled
}

// recordCancel records c on the item u updates, unless an earlier
// cancellation did; a nil c records nothing.
func recordCancel(u expression.UpdateBuilder, c *build.Cancel) expression.UpdateBuilder {
	if c == nil {
		return u
	}
	for name, v := range map[string]string{"cancel_reason": c.Reason, "canceled_by": c.Actor} {
		if v != "" {
			u = u.Set(expression.Name(name), expression.IfNotExists(expression.Name(name), expression.Value(v)))
		}
	}
	return u
}

// retries adds to tx each of p's retries: its new job, the latest attempt
// of its step, pending, and the link from the job it retries, conditioned
// on that job's version and its having no retry yet. It reads each
// retry's cluster's queues, strongly consistent, outside the transaction,
// to place the retry; a queue changed after that read is handled as for
// any job (internal/domain/targeting, internal/domain/provision). It returns the
// graph's update, which names each new job in its node in place of the
// one it retries and moves the graph's version on.
func (s Builds) retries(ctx context.Context, tx *store.Tx, p build.Plan) (expression.UpdateBuilder, error) {
	gupd := expression.Set(expression.Name("version"), expression.Value(p.GraphVersion.Next()))
	initial, _ := state.Job.Create()
	clusters := map[string]targeting.Cluster{}
	for _, r := range p.Retries {
		old, err := buildGet[Job](ctx, s.Table, JobKey(r.Of.ID))
		if err != nil {
			return gupd, err
		}
		used := slices.Clone(old.AutoRetries)
		if r.Rule >= 0 {
			if len(used) <= r.Rule {
				used = append(used, make([]int, r.Rule+1-len(used))...)
			}
			used[r.Rule]++
		}
		job := Job{
			ID: r.ID, BuildID: old.BuildID, StepID: old.StepID, Attempt: old.Attempt + 1,
			State: initial.State, Version: initial.Version, PipelineID: old.PipelineID, Priority: old.Priority,
			RetryOf: old.ID, AutoRetries: used, RetryReason: r.Reason, RetryActor: r.Actor,
			// A retry keeps its place in its queue and its concurrency
			// group (pipelines/configure/retry.md "Retry behavior").
			ScheduledAt: old.ScheduledAt, UploadOrder: old.UploadOrder, CreatedAt: Time(s.now()),
			ConcurrencyGroup: old.ConcurrencyGroup, ConcurrencyLimit: old.ConcurrencyLimit, ConcurrencyMethod: old.ConcurrencyMethod,
		}
		job.SetQueued()
		// A retry is placed as a new job with its job's rules would be,
		// against its cluster's queues as they are now, so a queue removed
		// or changed since leaves it waiting rather than runnable on a
		// queue that won't run it (R14); a trigger step's runs on none.
		var placed []Keyed
		if old.Trigger {
			job.ClusterID, job.Trigger = old.ClusterID, true
			placed = []Keyed{job}
		} else {
			c, ok := clusters[old.ClusterID]
			if !ok {
				if c, err = (Targeting{Table: s.Table}).Cluster(ctx, old.ClusterID); err != nil {
					return gupd, err
				}
				clusters[old.ClusterID] = c
			}
			placed = PlacedJob(job, old.ClusterID, targeting.PlaceRules(c, old.Agents))
		}
		for _, v := range placed {
			it, err := Encode(v)
			if err != nil {
				return gupd, err
			}
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
		}
		tx.Update(JobKey(old.ID), expression.Set(expression.Name("retried_by"), expression.Value(r.ID)).
			Set(expression.Name("version"), expression.Value(r.Of.Version.Next())),
			expression.Name("version").Equal(expression.Value(r.Of.Version)).And(expression.AttributeNotExists(expression.Name("retried_by"))))
		gupd = gupd.Set(expression.Name(fmt.Sprintf("nodes[%d].jobs[%d].id", r.Node, r.Index)), expression.Value(r.ID))
	}
	return gupd, nil
}
