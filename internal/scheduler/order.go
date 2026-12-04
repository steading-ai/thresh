// Package scheduler runs scheduling passes: a pass for a queue reserves
// environments for its runnable jobs, one round at a time, choosing each
// round's job by priority, aging and fair share
// (docs/adr/0005-capacity-and-scheduling.md, "Fairness"; R15, R16).
//
// Order is the selection policy, a pure function of the pipelines' share
// items and heads. Pass reads a queue's counters and share items, marks
// which pipelines are eligible, and reserves the head Order puts first,
// until a limit stops it or nothing is eligible. Limits are enforced by
// the reservation's conditions alone, so two passes for one queue at once
// can change only which job is chosen (docs/adr/0003-events-and-deadlines.md,
// "Scheduling serialization").
package scheduler

import (
	"cmp"
	"slices"

	"github.com/steading-ai/thresh/internal/domain/provision"
)

// DefaultAging is the aging threshold, in rounds, when none is configured.
const DefaultAging = 10

// Head is a pipeline's first runnable job in a queue, in Buildkite's
// order: priority descending, then scheduled_at, then upload order, then
// job ID.
type Head struct {
	Job         provision.Job
	Priority    int32
	ScheduledAt string
	UploadOrder uint64
}

// Share is a pipeline's fair share of a queue: its environments in the
// queue, its runnable jobs there, the round from which it has waited, and
// whether the last pass found it eligible.
type Share struct {
	PipelineID string
	Envs       int
	Runnable   int
	Since      uint64
	Eligible   bool
}

// Candidate is an eligible pipeline with its head.
type Candidate struct {
	Share
	Head Head
}

// Order returns the candidates in the order round serves them: only those
// whose head is in the highest priority class among them, since priority
// is never inverted (R15); first those aging promotes, whose wait
// round − since exceeds aging, least recently served first; then the rest
// by fewest environments in the queue (R16). Ties go to the head's
// scheduled_at, then for promoted pipelines the pipeline ID, and for the
// rest the head's upload order and job ID.
func Order(cands []Candidate, round, aging uint64) []Candidate {
	if len(cands) == 0 {
		return nil
	}
	top := slices.MaxFunc(cands, func(a, b Candidate) int { return cmp.Compare(a.Head.Priority, b.Head.Priority) }).Head.Priority
	out := slices.DeleteFunc(slices.Clone(cands), func(c Candidate) bool { return c.Head.Priority != top })
	promoted := func(c Candidate) bool { return c.Since < round && round-c.Since > aging }
	slices.SortStableFunc(out, func(a, b Candidate) int {
		pa, pb := promoted(a), promoted(b)
		switch {
		case pa && !pb:
			return -1
		case pb && !pa:
			return 1
		case pa:
			return cmp.Or(
				cmp.Compare(a.Since, b.Since),
				cmp.Compare(a.Head.ScheduledAt, b.Head.ScheduledAt),
				cmp.Compare(a.PipelineID, b.PipelineID))
		}
		return cmp.Or(
			cmp.Compare(a.Envs, b.Envs),
			cmp.Compare(a.Head.ScheduledAt, b.Head.ScheduledAt),
			cmp.Compare(a.Head.UploadOrder, b.Head.UploadOrder),
			cmp.Compare(a.Head.Job.ID, b.Head.Job.ID))
	})
	return out
}
