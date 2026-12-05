package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/store"
)

// WorkloadJobs implements workload.Jobs on the table.
type WorkloadJobs struct {
	Table *store.Table
}

var _ workload.Jobs = WorkloadJobs{}

// WorkloadJob implements workload.Jobs: the job, its pipeline's slug, its
// queue's key and whether the queue gives its jobs workload identity, and
// when it times out, its start's receive time plus its timeout.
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
	its, err := w.Table.GetMany(ctx, []store.Key{PipelineKey(j.PipelineID), QueueKey(j.QueueID)}, true)
	if err != nil {
		return workload.Job{}, false, err
	}
	out := workload.Job{ID: j.ID, PipelineID: j.PipelineID}
	enabled := false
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
		}
	}
	if out.QueueKey == "" {
		return workload.Job{}, false, fmt.Errorf("items: job %s's queue %s: %w", id, j.QueueID, workload.ErrNotFound)
	}
	if j.TimeoutMinutes > 0 && j.StartReceivedAt != "" {
		started, err := parseTime(j.StartReceivedAt)
		if err != nil {
			return workload.Job{}, false, err
		}
		out.TimeoutDue = started.Add(time.Duration(j.TimeoutMinutes) * time.Minute)
	}
	return out, enabled, nil
}
