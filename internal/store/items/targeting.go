package items

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/store"
)

// UnplacedJob marks a job no queue matched: `CLUSTER#<clusterID>` /
// `UNPLACED#<jobID>`, in its cluster's partition, so a queue change finds
// the cluster's unplaced jobs with one strongly consistent query. It is
// written with the job and deleted when the job is placed.
type UnplacedJob struct {
	ClusterID string `dynamodbav:"cluster_id"`
	JobID     string `dynamodbav:"job_id"`
}

const unplacedPrefix = "UNPLACED#"

// UnplacedJobKey is the key of the marker of job jobID in cluster
// clusterID.
func UnplacedJobKey(clusterID, jobID string) store.Key {
	return store.Key{PK: "CLUSTER#" + clusterID, SK: unplacedPrefix + jobID}
}

// Key implements Keyed.
func (u UnplacedJob) Key() store.Key { return UnplacedJobKey(u.ClusterID, u.JobID) }

// PlacedJob returns the items that create job j of a pipeline in cluster
// clusterID where p placed it: j with its queue, or j waiting with p's
// reason and its marker.
func PlacedJob(j Job, clusterID string, p targeting.Placement) []Keyed {
	j.ClusterID, j.Agents, j.QueueID, j.WaitReason = clusterID, p.Rules, p.QueueID, p.Reason
	if p.QueueID != "" {
		return []Keyed{j}
	}
	return []Keyed{j, UnplacedJob{ClusterID: clusterID, JobID: j.ID}}
}

// Targeting implements targeting.Store on the table.
type Targeting struct {
	Table *store.Table
}

var _ targeting.Store = Targeting{}

// Cluster implements targeting.Store. A queue's key guard,
// `CLUSTER#<clusterID>` / `QUEUEKEY#<key>`, is written with the queue and
// holds its ID, so a strongly consistent query of the guards finds every
// queue written so far, and a strongly consistent read of each gives it
// as it is now; the by_parent index that also lists them lags. A guard
// whose queue is gone names no queue.
func (t Targeting) Cluster(ctx context.Context, id string) (targeting.Cluster, error) {
	guards, err := t.Table.Range(ctx, "CLUSTER#"+id, queueKeyPrefix)
	if err != nil {
		return targeting.Cluster{}, err
	}
	c := targeting.Cluster{ID: id}
	for _, it := range guards {
		g, err := Decode[struct {
			ID string `dynamodbav:"id"`
		}](it)
		if err != nil {
			return targeting.Cluster{}, err
		}
		q, err := get[Queue](ctx, t.Table, QueueKey(g.ID))
		if errors.Is(err, job.ErrNotFound) {
			continue
		}
		if err != nil {
			return targeting.Cluster{}, fmt.Errorf("queue %s of cluster %s: %w", g.ID, id, err)
		}
		c.Queues = append(c.Queues, q.domain())
	}
	return c, nil
}

// Waiting implements targeting.Store.
func (t Targeting) Waiting(ctx context.Context, id string) (targeting.Unplaced, bool, error) {
	j, err := get[Job](ctx, t.Table, JobKey(id))
	if errors.Is(err, job.ErrNotFound) {
		return targeting.Unplaced{}, false, nil
	}
	if err != nil {
		return targeting.Unplaced{}, false, err
	}
	if j.WaitReason == "" || state.Job.Terminal(j.State) {
		return targeting.Unplaced{}, false, nil
	}
	return targeting.Unplaced{JobID: j.ID, Rules: j.Agents, Version: j.Version}, true, nil
}

// Unplaced implements targeting.Store, reading each marked job. It
// deletes the marker of a job that ended unplaced, canceled or skipped,
// which no queue change may place.
func (t Targeting) Unplaced(ctx context.Context, clusterID string) ([]targeting.Unplaced, error) {
	marks, err := t.Table.Range(ctx, "CLUSTER#"+clusterID, unplacedPrefix)
	if err != nil {
		return nil, err
	}
	var out []targeting.Unplaced
	for _, it := range marks {
		m, err := Decode[UnplacedJob](it)
		if err != nil {
			return nil, err
		}
		j, err := get[Job](ctx, t.Table, JobKey(m.JobID))
		if errors.Is(err, job.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if j.WaitReason == "" {
			continue
		}
		if state.Job.Terminal(j.State) {
			if err := t.Table.Write(ctx, new(store.Tx).Delete(UnplacedJobKey(clusterID, j.ID), expression.ConditionBuilder{})); err != nil {
				return nil, err
			}
			continue
		}
		out = append(out, targeting.Unplaced{JobID: j.ID, Rules: j.Agents, Version: j.Version})
	}
	return out, nil
}

// Place implements targeting.Store: it sets the job's queue and removes
// its reason, conditioned on its version, its being unplaced and its not
// having ended, and deletes its marker, in one transaction. A conflict
// with another transaction is returned as it is, for the caller to retry.
func (t Targeting) Place(ctx context.Context, clusterID string, u targeting.Unplaced, queueID string) error {
	version := expression.Name(store.VersionAttribute)
	tx := new(store.Tx).
		Update(JobKey(u.JobID),
			expression.Set(expression.Name("queue_id"), expression.Value(queueID)).
				Remove(expression.Name("wait_reason")).
				Set(version, expression.Value(u.Version.Next())),
			version.Equal(expression.Value(u.Version)).
				And(expression.AttributeExists(expression.Name("wait_reason"))).
				And(expression.Name("state").In(expression.Value(state.JobPending), expression.Value(state.JobWaiting)))).
		Delete(UnplacedJobKey(clusterID, u.JobID), expression.ConditionBuilder{})
	err := t.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("job %s: %w", u.JobID, targeting.ErrStale)
	}
	return err
}
