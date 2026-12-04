// Package concurrency implements Buildkite's concurrency groups (R15): a
// step's concurrency limit applies to every active job of its group,
// across every pipeline of the organization, and the group decides which
// of its waiting jobs take a slot as one frees
// (pages/pipelines/configure/workflows/controlling_concurrency.md in
// Buildkite's docs; docs/adr/0005-capacity-and-scheduling.md
// "Interplay").
//
// A group is independent of operator capacity: a job takes its group's
// slot before it becomes runnable, and only a runnable job reserves
// capacity, so a job admitted here may still wait for an environment, and
// one waiting here is never offered one.
package concurrency

import (
	"cmp"
	"slices"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Member is a job of a group that doesn't hold a slot: queued, in its
// group's scheduling order, until it takes one or ends.
type Member struct {
	JobID string
	// State is the job's state. A job in limiting or limited is ready to
	// take a slot; one pending or waiting holds its place in an ordered
	// group's queue but can't take one.
	State   state.JobState
	Version state.Version
	// Limit is the concurrency limit the job was created with, and Method
	// its concurrency method, MethodOrdered when empty.
	Limit  int
	Method string
	// Priority is the job's priority, which an eager group admits
	// highest first.
	Priority int
	// ScheduledAt, UploadOrder and JobID give the group's scheduling
	// order: ScheduledAt is inherited from the job's parent and kept by
	// its retries, and it sorts as text.
	ScheduledAt string
	UploadOrder uint64
}

// Ready reports whether m may take a slot now.
func (m Member) Ready() bool {
	return m.State == state.JobLimiting || m.State == state.JobLimited
}

// Eager reports whether m's method is eager.
func (m Member) Eager() bool { return m.Method == pipeline.MethodEager }

// Group is a concurrency group as an admission reads it.
type Group struct {
	Name string
	// Holders are the jobs holding a slot: those that took one and haven't
	// reached a terminal state.
	Holders []string
	// Members are the jobs queued in the group, in any order.
	Members []Member
}

// Admit returns the members of g that may take a slot now, in the order
// to offer them, as Buildkite's methods decide:
//
//   - ordered, the default: a member may take a slot only when the jobs
//     holding one plus the members queued ahead of it in scheduling order,
//     ready or not, are fewer than its own limit, so with equal limits the
//     oldest ready member goes first and one that isn't ready holds back
//     those behind it. A member that fails the check keeps its place, and
//     a member behind it with a higher limit may still go.
//   - eager: members that aren't ready are passed over, and the ready
//     members queue by priority, highest first, then scheduling order;
//     otherwise the same check applies.
//
// Each member is checked against its own limit, as each Buildkite job
// carries the limit it was created with
// ("Changing concurrency limits").
func Admit(g Group) []string {
	ordered := slices.Clone(g.Members)
	slices.SortFunc(ordered, scheduling)
	var eager []Member
	for _, m := range ordered {
		if m.Ready() {
			eager = append(eager, m)
		}
	}
	slices.SortStableFunc(eager, func(a, b Member) int { return cmp.Compare(b.Priority, a.Priority) })

	type admitted struct {
		id    string
		ahead int
	}
	var out []admitted
	check := func(queue []Member, eagerOnly bool) {
		for ahead, m := range queue {
			if !m.Ready() || m.Eager() != eagerOnly {
				continue
			}
			if len(g.Holders)+ahead < m.Limit {
				out = append(out, admitted{m.JobID, ahead})
			}
		}
	}
	check(ordered, false)
	check(eager, true)
	// Offering members with fewer ahead first keeps the admissions of a
	// group with both methods closest to each queue's order.
	slices.SortStableFunc(out, func(a, b admitted) int { return cmp.Compare(a.ahead, b.ahead) })
	ids := make([]string, len(out))
	for i, a := range out {
		ids[i] = a.id
	}
	return ids
}

// scheduling orders members by scheduled_at, then upload order, then job
// ID.
func scheduling(a, b Member) int {
	return cmp.Or(
		cmp.Compare(a.ScheduledAt, b.ScheduledAt),
		cmp.Compare(a.UploadOrder, b.UploadOrder),
		cmp.Compare(a.JobID, b.JobID),
	)
}
