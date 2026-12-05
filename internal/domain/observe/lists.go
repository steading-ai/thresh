package observe

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// ListPages bounds the store pages one list reads, so a filter that keeps
// little returns a short page with a token rather than reading on.
const ListPages = 8

// BuildEntry is a build a store page holds, and the position just after
// it, from which the next page starts.
type BuildEntry struct {
	Build  Build
	Cursor string
}

// JobEntry is a job a store page holds, and the position just after it.
type JobEntry struct {
	Job    Job
	Cursor string
}

// Graph is a build's graph and the latest attempts of each node's jobs.
type Graph struct {
	Graph  *dag.Graph
	Latest map[dag.ID][]string
}

// Lister lists builds and jobs, and reads a build's graph: items.Observe.
type Lister interface {
	// PipelineBySlug returns the pipeline slug names, or an error
	// wrapping ErrNotFound.
	PipelineBySlug(ctx context.Context, slug string) (Pipeline, error)
	// Builds returns up to limit of pipelineID's builds, newest first,
	// after cursor, and whether there are more.
	Builds(ctx context.Context, pipelineID, cursor string, limit int) ([]BuildEntry, bool, error)
	// Jobs returns up to limit of buildID's jobs, every attempt, by step
	// and attempt, after cursor, and whether there are more.
	Jobs(ctx context.Context, buildID, cursor string, limit int) ([]JobEntry, bool, error)
	// Graph returns buildID's graph.
	Graph(ctx context.Context, buildID string) (Graph, error)
}

// BuildFilter keeps the builds ListBuilds returns; a zero field keeps
// every build.
type BuildFilter struct {
	Branch string
	State  state.BuildState
	// CreatedAfter keeps builds created at or after it, CreatedBefore
	// those created before it.
	CreatedAfter, CreatedBefore time.Time
}

func (f BuildFilter) keeps(b Build) bool {
	return (f.Branch == "" || b.Branch == f.Branch) && (f.State == "" || b.State == f.State) &&
		(f.CreatedAfter.IsZero() || !b.CreatedAt.Before(f.CreatedAfter)) &&
		(f.CreatedBefore.IsZero() || b.CreatedAt.Before(f.CreatedBefore))
}

// JobFilter keeps the jobs ListJobs returns; a zero field keeps every job.
type JobFilter struct {
	QueueID string
	State   state.JobState
}

func (f JobFilter) keeps(j Job) bool {
	return (f.QueueID == "" || j.QueueID == f.QueueID) && (f.State == "" || j.State == f.State)
}

// BuildPage is one page of builds, and the cursor of the next, empty on
// the last.
type BuildPage struct {
	Pipeline Pipeline
	Builds   []Build
	Next     string
}

// JobPage is one page of jobs, and the cursor of the next, empty on the
// last.
type JobPage struct {
	Jobs []Job
	Next string
}

// ListBuilds returns up to size of the builds of pipeline slug that f
// keeps, newest first, from cursor. A page may hold fewer when f keeps
// few, and still name a next page.
func (s *Service) ListBuilds(ctx context.Context, l Lister, v Viewer, slug string, f BuildFilter, cursor string, size int) (BuildPage, error) {
	if slug == "" {
		return BuildPage{}, fmt.Errorf("%w: no pipeline_slug", ErrInvalid)
	}
	if !v.Sees(slug) {
		return BuildPage{}, fmt.Errorf("%w: pipeline %s", ErrNotFound, slug)
	}
	p, err := l.PipelineBySlug(ctx, slug)
	if err != nil {
		return BuildPage{}, err
	}
	out := BuildPage{Pipeline: p}
	for range ListPages {
		page, more, err := l.Builds(ctx, p.ID, cursor, size-len(out.Builds))
		if err != nil {
			return BuildPage{}, err
		}
		for _, e := range page {
			cursor = e.Cursor
			// Builds are numbered as they are created, so none past one
			// created before CreatedAfter is kept.
			if !f.CreatedAfter.IsZero() && e.Build.CreatedAt.Before(f.CreatedAfter) {
				return out, nil
			}
			if f.keeps(e.Build) {
				out.Builds = append(out.Builds, e.Build)
			}
		}
		if !more {
			return out, nil
		}
		if len(out.Builds) == size {
			break
		}
	}
	out.Next = cursor
	return out, nil
}

// ListJobs returns up to size of the jobs of build buildID that f keeps,
// every attempt, by step and attempt, from cursor.
func (s *Service) ListJobs(ctx context.Context, l Lister, v Viewer, buildID string, f JobFilter, cursor string, size int) (JobPage, error) {
	if _, _, err := s.Build(ctx, v, buildID); err != nil {
		return JobPage{}, err
	}
	var out JobPage
	for range ListPages {
		page, more, err := l.Jobs(ctx, buildID, cursor, size-len(out.Jobs))
		if err != nil {
			return JobPage{}, err
		}
		for _, e := range page {
			cursor = e.Cursor
			if f.keeps(e.Job) {
				out.Jobs = append(out.Jobs, WithReason(e.Job))
			}
		}
		if !more {
			return out, nil
		}
		if len(out.Jobs) == size {
			break
		}
	}
	out.Next = cursor
	return out, nil
}

// JobEdge says job From waits for job To.
type JobEdge struct {
	From, To string
}

// BuildGraph is the latest attempt of each step of a build that has a
// job, and which of those waits for which.
type BuildGraph struct {
	Jobs  []Job
	Edges []JobEdge
}

// Graph returns build buildID's graph: the latest attempt of each step's
// jobs, in the order of the steps, and an edge from each to each job it
// waits for. A wait step has no job, so a job after one waits for the
// jobs the wait does; a group's jobs stand for the group.
func (s *Service) Graph(ctx context.Context, l Lister, v Viewer, buildID string) (BuildGraph, error) {
	if _, _, err := s.Build(ctx, v, buildID); err != nil {
		return BuildGraph{}, err
	}
	g, err := l.Graph(ctx, buildID)
	if err != nil {
		return BuildGraph{}, err
	}
	jobs := map[dag.ID][]Job{}
	states := dag.States{}
	for i := range g.Graph.Nodes {
		for _, id := range g.Latest[dag.ID(i)] {
			j, err := s.Store.Job(ctx, id)
			if err != nil {
				return BuildGraph{}, err
			}
			jobs[dag.ID(i)] = append(jobs[dag.ID(i)], j)
			// Graph.Dropped asks only whether a job started, which its
			// exit status doesn't change.
			states[dag.ID(i)] = append(states[dag.ID(i)], dag.StatusOf(j.State, dag.ExitPassed))
		}
	}
	dropped := func(id dag.ID) bool { return g.Graph.Dropped(id, states) }
	var out BuildGraph
	for i := range g.Graph.Nodes {
		if dropped(dag.ID(i)) {
			continue
		}
		for _, j := range jobs[dag.ID(i)] {
			out.Jobs = append(out.Jobs, WithReason(j))
		}
	}
	for i, n := range g.Graph.Nodes {
		from := g.Latest[dag.ID(i)]
		if len(from) == 0 || dropped(dag.ID(i)) {
			continue
		}
		seen := map[dag.ID]bool{}
		var to []string
		for _, e := range n.Deps {
			to = append(to, jobsOf(g, e.To, seen, dropped)...)
		}
		for _, f := range from {
			for _, t := range to {
				out.Edges = append(out.Edges, JobEdge{From: f, To: t})
			}
		}
	}
	return out, nil
}

// jobsOf returns the jobs node id stands for: its own, or for a wait
// step or a group, which have none, those of its dependencies or members;
// none for a dropped node.
func jobsOf(g Graph, id dag.ID, seen map[dag.ID]bool, dropped func(dag.ID) bool) []string {
	if seen[id] || int(id) < 0 || int(id) >= len(g.Graph.Nodes) || dropped(id) {
		return nil
	}
	seen[id] = true
	if js := g.Latest[id]; len(js) > 0 {
		return js
	}
	n := g.Graph.Nodes[id]
	var out []string
	for _, m := range n.Members {
		out = append(out, jobsOf(g, m, seen, dropped)...)
	}
	if n.Kind == dag.Wait {
		for _, e := range n.Deps {
			out = append(out, jobsOf(g, e.To, seen, dropped)...)
		}
	}
	return out
}

// WithReason sets j's WaitReason to why it waits, if it hasn't started:
// no queue matches it, which targeting recorded, its dependencies, its
// concurrency group, a person to unblock it, or capacity.
func WithReason(j Job) Job {
	switch {
	case j.WaitReason != "":
	case j.State == state.JobPending:
		j.WaitReason = "waiting for its build to be evaluated"
	case j.State == state.JobWaiting:
		j.WaitReason = "waiting for its dependencies"
	case slices.Contains([]state.JobState{state.JobLimiting, state.JobLimited}, j.State):
		j.WaitReason = "concurrency group " + j.ConcurrencyGroup
	case j.State == state.JobBlocked:
		j.WaitReason = "waiting to be unblocked"
	case j.State == state.JobRunnable:
		j.WaitReason = "waiting for capacity"
	}
	return j
}
