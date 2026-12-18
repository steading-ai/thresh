package config

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/receipt"
)

// ErrReferenced is a delete refused because something still references
// the entity; a *ReferencedError names each reference.
var ErrReferenced = errors.New("still referenced")

// ReferencedError names what still references an entity a delete would
// remove (R30).
type ReferencedError struct {
	References []string
}

func (e *ReferencedError) Error() string {
	return "still referenced by " + strings.Join(e.References, "; ")
}

// Is makes a *ReferencedError match ErrReferenced.
func (e *ReferencedError) Is(target error) bool { return target == ErrReferenced }

// ClusterUse is a cluster and what refers to it. Queues and Pipelines
// name its queues by key and its pipelines by slug, as an index lists
// them, which can lag. Children counts them strongly when Counted, and
// decides the delete, which is conditioned on it: a queue or pipeline the
// index doesn't show yet still refuses it, and one deleted that the index
// still shows doesn't. A cluster created before its children were
// counted isn't Counted, or counts below zero once one of them is
// deleted, and the index decides.
type ClusterUse struct {
	Cluster   Cluster
	Queues    []string
	Pipelines []string
	Children  int
	Counted   bool
}

// QueueUse is a queue and what refers to it: its environments that
// haven't ended (InUse, with the jobs they hold in Jobs), the jobs it is
// executing, and each pipeline's runnable jobs in it. Shares names the
// pipelines with a fair-share item in it, which the delete removes.
type QueueUse struct {
	Queue     Queue
	InUse     int
	Jobs      []string
	Executing int
	Runnable  map[string]int
	Shares    []string
}

// PipelineUse is a pipeline and what refers to it: its builds that haven't
// ended, by number, those an index didn't list yet, and its environments
// and executing jobs. NextBuild is the number its next build takes, which
// the delete is conditioned on, so a build submitted since isn't left
// without its pipeline.
type PipelineUse struct {
	Pipeline  Pipeline
	Builds    []uint64
	Unlisted  []uint64
	InUse     int
	Executing int
	NextBuild uint64
}

// Deletes keeps what a delete reads and writes. A use is read strongly
// where it decides the delete; a delete removes the entity, its name, key
// or slug guard and its counters in one transaction, on the condition
// that what its use read still holds, and refuses with ErrStale
// otherwise, writing nothing. Each commits the receipt it is given.
type Deletes interface {
	ClusterUse(ctx context.Context, id string) (ClusterUse, error)
	DeleteCluster(ctx context.Context, u ClusterUse, receipt idempotency.Write) error
	QueueUse(ctx context.Context, id string) (QueueUse, error)
	DeleteQueue(ctx context.Context, u QueueUse, receipt idempotency.Write) error
	PipelineUse(ctx context.Context, id string) (PipelineUse, error)
	DeletePipeline(ctx context.Context, u PipelineUse, receipt idempotency.Write) error
}

// Secrets lists the keys of a cluster's or a pipeline's secrets:
// adapters/secrets.
type Secrets interface {
	ClusterKeys(ctx context.Context, clusterID string) ([]string, error)
	PipelineKeys(ctx context.Context, pipelineID string) ([]string, error)
}

// Schedules lists the IDs of a pipeline's schedules: items.Schedules.
type Schedules interface {
	PipelineScheduleIDs(ctx context.Context, pipelineID string) ([]string, error)
}

// ErrSchedulesUnchecked is a pipeline's delete by a service that can't
// list schedules, which refuses it rather than leave its schedules
// firing.
var ErrSchedulesUnchecked = errors.New("its schedules can't be listed here")

// count is n with the noun's singular or plural.
func count(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// shown bounds the references a refusal names one by one.
const shown = 10

// listed names up to shown of items, each as format renders it, and
// counts the rest.
func listed[T any](items []T, format func(T) string) []string {
	var out []string
	for i, v := range items {
		if i == shown {
			out = append(out, fmt.Sprintf("%d more", len(items)-shown))
			break
		}
		out = append(out, format(v))
	}
	return out
}

// ErrSecretsUnchecked is a cluster's or a pipeline's delete by a service
// that can't list secrets, which refuses it rather than leave its
// secrets behind.
var ErrSecretsUnchecked = errors.New("its secrets can't be listed here")

// DeleteCluster deletes the cluster id, refusing one with queues,
// pipelines or secrets.
func (s *Service) DeleteCluster(ctx context.Context, id string, rcpt receipt.Func[struct{}]) error {
	u, err := s.Store.ClusterUse(ctx, id)
	if err != nil {
		return fmt.Errorf("cluster %s: %w", id, err)
	}
	var refs []string
	if !u.Counted || u.Children != 0 {
		refs = listed(u.Queues, func(k string) string { return "queue " + k })
		refs = append(refs, listed(u.Pipelines, func(slug string) string { return "pipeline " + slug })...)
		if n := u.Children - len(u.Queues) - len(u.Pipelines); n > 0 {
			refs = append(refs, fmt.Sprintf("%d queues or pipelines not listed yet", n))
		}
	}
	if s.Secrets == nil {
		return fmt.Errorf("cluster %s: %w", id, ErrSecretsUnchecked)
	}
	keys, err := s.Secrets.ClusterKeys(ctx, id)
	if err != nil {
		return fmt.Errorf("cluster %s's secrets: %w", id, err)
	}
	refs = append(refs, listed(keys, func(k string) string { return "secret " + k })...)
	if len(refs) > 0 {
		return fmt.Errorf("cluster %s: %w", id, &ReferencedError{References: refs})
	}
	w, err := receipt.For(rcpt, struct{}{})
	if err != nil {
		return err
	}
	if err := s.Store.DeleteCluster(ctx, u, w); err != nil {
		return fmt.Errorf("cluster %s: %w", id, err)
	}
	return nil
}

// DeleteQueue deletes the queue id, refusing one with environments that
// haven't ended, jobs it is executing, or runnable jobs.
func (s *Service) DeleteQueue(ctx context.Context, id string, rcpt receipt.Func[struct{}]) error {
	u, err := s.Store.QueueUse(ctx, id)
	if err != nil {
		return fmt.Errorf("queue %s: %w", id, err)
	}
	var refs []string
	if u.InUse > 0 {
		r := count(u.InUse, "environment that hasn't", "environments that haven't") + " ended"
		if len(u.Jobs) > 0 {
			r += ", holding " + strings.Join(listed(u.Jobs, func(j string) string { return "job " + j }), ", ")
		}
		refs = append(refs, r)
	} else if u.Executing > 0 {
		refs = append(refs, count(u.Executing, "job", "jobs")+" executing")
	}
	pipelines := slices.Sorted(func(yield func(string) bool) {
		for p, n := range u.Runnable {
			if n > 0 && !yield(p) {
				return
			}
		}
	})
	refs = append(refs, listed(pipelines, func(p string) string {
		return count(u.Runnable[p], "runnable job", "runnable jobs") + " of pipeline " + p
	})...)
	if len(refs) > 0 {
		return fmt.Errorf("queue %s: %w", id, &ReferencedError{References: refs})
	}
	w, err := receipt.For(rcpt, struct{}{})
	if err != nil {
		return err
	}
	if err := s.Store.DeleteQueue(ctx, u, w); err != nil {
		return fmt.Errorf("queue %s: %w", id, err)
	}
	return nil
}

// DeletePipeline deletes the pipeline id, refusing one with builds that
// haven't ended, or environments or executing jobs.
func (s *Service) DeletePipeline(ctx context.Context, id string, rcpt receipt.Func[struct{}]) error {
	u, err := s.Store.PipelineUse(ctx, id)
	if err != nil {
		return fmt.Errorf("pipeline %s: %w", id, err)
	}
	refs := listed(u.Builds, func(n uint64) string { return fmt.Sprintf("build #%d, which hasn't ended", n) })
	refs = append(refs, listed(u.Unlisted, func(n uint64) string { return fmt.Sprintf("build #%d, which isn't listed yet", n) })...)
	if u.InUse > 0 {
		refs = append(refs, count(u.InUse, "environment that hasn't", "environments that haven't")+" ended")
	} else if u.Executing > 0 {
		refs = append(refs, count(u.Executing, "job", "jobs")+" executing")
	}
	if s.Secrets == nil {
		return fmt.Errorf("pipeline %s: %w", u.Pipeline.Slug, ErrSecretsUnchecked)
	}
	keys, err := s.Secrets.PipelineKeys(ctx, id)
	if err != nil {
		return fmt.Errorf("pipeline %s's secrets: %w", u.Pipeline.Slug, err)
	}
	refs = append(refs, listed(keys, func(k string) string { return "secret " + k })...)
	if s.Schedules == nil {
		return fmt.Errorf("pipeline %s: %w", u.Pipeline.Slug, ErrSchedulesUnchecked)
	}
	schedules, err := s.Schedules.PipelineScheduleIDs(ctx, id)
	if err != nil {
		return fmt.Errorf("pipeline %s's schedules: %w", u.Pipeline.Slug, err)
	}
	refs = append(refs, listed(schedules, func(id string) string { return "schedule " + id })...)
	if len(refs) > 0 {
		return fmt.Errorf("pipeline %s: %w", u.Pipeline.Slug, &ReferencedError{References: refs})
	}
	w, err := receipt.For(rcpt, struct{}{})
	if err != nil {
		return err
	}
	if err := s.Store.DeletePipeline(ctx, u, w); err != nil {
		return fmt.Errorf("pipeline %s: %w", u.Pipeline.Slug, err)
	}
	return nil
}
