package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// WorkloadJobs implements workload.Jobs on the table.
type WorkloadJobs struct {
	Table *store.Table
}

var _ workload.Jobs = WorkloadJobs{}

// WorkloadJob implements workload.Jobs: the job, its pipeline's slug, its
// queue's key and whether the queue gives its jobs workload identity, the
// build.Origin of its build's chain, and when it times out.
func (w WorkloadJobs) WorkloadJob(ctx context.Context, id string) (workload.Job, bool, error) {
	it, err := w.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return workload.Job{}, false, fmt.Errorf("items: job %s: %w", id, workload.ErrNotFound)
	}
	if err != nil {
		return workload.Job{}, false, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return workload.Job{}, false, err
	}
	if j.QueueID == "" {
		return workload.Job{}, false, fmt.Errorf("items: job %s has no queue: %w", id, workload.ErrNotFound)
	}
	if j.BuildID == "" {
		return workload.Job{}, false, fmt.Errorf("items: job %s has no build: %w", id, workload.ErrNotFound)
	}
	keys := []store.Key{PipelineKey(j.PipelineID), QueueKey(j.QueueID), BuildKey(j.BuildID)}
	its, err := w.Table.GetMany(ctx, keys, true)
	if err != nil {
		return workload.Job{}, false, err
	}
	out := workload.Job{ID: j.ID, PipelineID: j.PipelineID}
	enabled, built := false, false
	for _, it := range its {
		k, err := store.KeyOf(it)
		if err != nil {
			return workload.Job{}, false, err
		}
		switch k {
		case PipelineKey(j.PipelineID):
			p, err := Decode[Pipeline](it)
			if err != nil {
				return workload.Job{}, false, err
			}
			out.PipelineSlug = p.Slug
		case QueueKey(j.QueueID):
			q, err := Decode[Queue](it)
			if err != nil {
				return workload.Job{}, false, err
			}
			out.QueueKey, enabled = q.QueueKey, q.WorkloadIdentity
		case BuildKey(j.BuildID):
			b, err := Decode[Build](it)
			if err != nil {
				return workload.Job{}, false, err
			}
			o := b.Origin()
			out.Branch, out.PullRequest, built = o.Branch, o.PullRequest, true
		}
	}
	if !built {
		return workload.Job{}, false, fmt.Errorf("items: job %s's build %s: %w", id, j.BuildID, workload.ErrNotFound)
	}
	if out.QueueKey == "" {
		return workload.Job{}, false, fmt.Errorf("items: job %s's queue %s: %w", id, j.QueueID, workload.ErrNotFound)
	}
	due, err := timeoutDue(it, j)
	if err != nil {
		return workload.Job{}, false, err
	}
	out.TimeoutDue = due
	return out, enabled, nil
}

// timeoutDue is when job j, as the item it, times out: its armed
// job_timeout deadline's due time, which job.Service sets at the start
// and at each job update. A started job with a timeout and no armed
// deadline has timed out already, so its start's receive time stands for
// a time passed; any other job has no timeout.
func timeoutDue(it map[string]types.AttributeValue, j Job) (time.Time, error) {
	if v, ok := it[state.JobTimeoutTimer.DueAttribute()]; ok {
		s, ok := v.(*types.AttributeValueMemberS)
		if !ok {
			return time.Time{}, fmt.Errorf("items: %s of job %s is not a string", state.JobTimeoutTimer.DueAttribute(), j.ID)
		}
		return time.Parse(state.DueLayout, s.Value)
	}
	if j.TimeoutMinutes > 0 && j.StartReceivedAt != "" {
		return parseTime(j.StartReceivedAt)
	}
	return time.Time{}, nil
}
