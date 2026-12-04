package concurrency_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// member is a queued job scheduled at t, with upload order 1.
func member(id, t string, s state.JobState, limit int) concurrency.Member {
	return concurrency.Member{JobID: id, State: s, Limit: limit, ScheduledAt: t, UploadOrder: 1}
}

func eager(m concurrency.Member, priority int) concurrency.Member {
	m.Method, m.Priority = pipeline.MethodEager, priority
	return m
}

const (
	limited = state.JobLimited
	waiting = state.JobWaiting
)

var _ = Describe("Admit", Label(testsupport.Unit, testsupport.Req(15)), func() {
	DescribeTable("admits a group's queued jobs as Buildkite's methods do",
		func(holders []string, members []concurrency.Member, want []string) {
			got := concurrency.Admit(concurrency.Group{Name: "deploy", Holders: holders, Members: members})
			if want == nil {
				Expect(got).To(BeEmpty())
				return
			}
			Expect(got).To(Equal(want))
		},
		Entry("ordered, equal limits: the oldest goes first, whatever the order it is read in",
			nil, []concurrency.Member{member("b", "2", limited, 1), member("a", "1", limited, 1)}, []string{"a"}),
		Entry("ordered, equal limits: as many as the free slots, oldest first",
			[]string{"h"}, []concurrency.Member{member("c", "3", limited, 3), member("a", "1", limited, 3), member("b", "2", limited, 3)}, []string{"a", "b"}),
		Entry("ordered, equal limits: none while the group is full",
			[]string{"h"}, []concurrency.Member{member("a", "1", limited, 1)}, nil),
		Entry("ordered, scheduled_at ties broken by upload order",
			nil, []concurrency.Member{{JobID: "a", State: limited, Limit: 1, ScheduledAt: "1", UploadOrder: 2}, {JobID: "b", State: limited, Limit: 1, ScheduledAt: "1", UploadOrder: 1}}, []string{"b"}),
		// "Changing concurrency limits": 20 hold slots and a job created
		// at the old limit of 20 waits; jobs behind it carry 100.
		Entry("ordered, mixed limits: a job behind one at a lower limit starts when holders plus those ahead are under its own",
			holders(20), []concurrency.Member{member("old", "1", limited, 20), member("new1", "2", limited, 100), member("new2", "3", limited, 100)}, []string{"new1", "new2"}),
		Entry("ordered, mixed limits: the job at the lower limit keeps its place and is stranded while holders reach it",
			holders(19), []concurrency.Member{member("new", "1", limited, 100), member("old", "2", limited, 20)}, []string{"new"}),
		Entry("ordered, mixed limits: the stranded job counts as ahead of every job behind it",
			holders(2), []concurrency.Member{member("old", "1", limited, 2), member("new", "2", limited, 3)}, nil),
		Entry("ordered: a member that isn't ready holds back those behind it",
			nil, []concurrency.Member{member("a", "1", waiting, 1), member("b", "2", limited, 1)}, nil),
		Entry("eager: ready members pass one that isn't",
			nil, []concurrency.Member{eager(member("a", "1", waiting, 1), 0), eager(member("b", "2", state.JobLimiting, 1), 0)}, []string{"b"}),
		Entry("eager: the highest priority wins a freed slot over an older member",
			nil, []concurrency.Member{eager(member("a", "1", limited, 1), 0), eager(member("b", "2", limited, 1), 5)}, []string{"b"}),
		Entry("eager: equal priorities go oldest first",
			nil, []concurrency.Member{eager(member("b", "2", limited, 1), 3), eager(member("a", "1", limited, 1), 3)}, []string{"a"}),
		// A retry keeps its job's scheduled_at ("Retries and concurrency
		// groups"), so it is ahead of a later build's job.
		Entry("a retry keeps its place ahead of a later job",
			nil, []concurrency.Member{member("b-job", "2026-12-04T10:00:00.000Z", limited, 1), member("a-retry", "2026-12-04T09:00:00.000Z", state.JobLimiting, 1)}, []string{"a-retry"}),
		Entry("a retry not yet ready still holds its place in an ordered group",
			nil, []concurrency.Member{member("b-job", "2026-12-04T10:00:00.000Z", limited, 1), member("a-retry", "2026-12-04T09:00:00.000Z", state.JobPending, 1)}, nil),
	)
})

// holders returns n slot holders.
func holders(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = string(rune('A' + i))
	}
	return out
}
