package capacity_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// counts is an AuditStore whose stored and recounted snapshots are given.
type counts struct{ stored, recount capacity.Snapshot }

func (c counts) Stored(context.Context) (capacity.Snapshot, error)  { return c.stored, nil }
func (c counts) Recount(context.Context) (capacity.Snapshot, error) { return c.recount, nil }

var (
	global = capacity.Key{Scope: capacity.ScopeGlobal}
	queueQ = capacity.Key{Scope: capacity.ScopeQueue, ID: "q"}
	pipeP  = capacity.Key{Scope: capacity.ScopePipeline, ID: "p"}
)

var _ = Describe("capacity accounting", Label(testsupport.Unit, testsupport.Req(11), testsupport.Req(12)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	DescribeTable("a reservation holds the global counter and its job's queue's and pipeline's",
		func(queue, pipeline string, want []capacity.Key) {
			Expect(capacity.Holds(queue, pipeline)).To(Equal(want))
		},
		Entry("both", "q", "p", []capacity.Key{global, queueQ, pipeP}),
		Entry("no pipeline", "q", "", []capacity.Key{global, queueQ}),
		Entry("neither", "", "", []capacity.Key{global}),
	)

	It("names the limit a refused reservation reached", func() {
		Expect((&capacity.LimitReached{Key: queueQ}).Error()).To(ContainSubstring("queue q environment limit"))
		Expect((&capacity.LimitReached{Key: global}).Error()).To(ContainSubstring("global environment limit"))
	})

	It("reports no drift when every stored count matches its recount", func(ctx SpecContext) {
		snap := capacity.Snapshot{Environments: map[capacity.Key]int{global: 2, queueQ: 1}, Executing: map[capacity.Key]int{queueQ: 1}}
		Expect(capacity.Audit(ctx, counts{snap, snap})).To(BeEmpty())
	})

	It("reports every counter that drifted, including one with no records at all, in a stable order", func(ctx SpecContext) {
		stored := capacity.Snapshot{
			Environments: map[capacity.Key]int{global: 3, queueQ: 1, pipeP: 2},
			Executing:    map[capacity.Key]int{queueQ: 1},
		}
		recount := capacity.Snapshot{
			Environments: map[capacity.Key]int{global: 2, queueQ: 1},
			Executing:    map[capacity.Key]int{},
		}
		drift, err := capacity.Audit(ctx, counts{stored, recount})
		Expect(err).NotTo(HaveOccurred())
		Expect(drift).To(Equal([]capacity.Drift{
			{Counter: "environments", Key: global, Stored: 3, Expected: 2},
			{Counter: "environments", Key: pipeP, Stored: 2, Expected: 0},
			{Counter: "executing", Key: queueQ, Stored: 1, Expected: 0},
		}))
	})
})
