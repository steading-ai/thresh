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

// traffic is an AuditStore over global's environments, read in the order
// Audit reads them, with writes run after the read numbered at, each as
// a reservation (+1) or a release (-1) does: the counter, its writes and
// the records move at once.
type traffic struct {
	counter, records, writes, reads, at int
	moves                               []int
}

func (t *traffic) next() {
	t.reads++
	if t.reads != t.at {
		return
	}
	for _, m := range t.moves {
		t.counter += m
		t.records += m
		t.writes++
	}
}

func (t *traffic) Stored(context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{global: t.counter}, EnvironmentWrites: map[capacity.Key]int{global: t.writes}}
	t.next()
	return snap, nil
}

func (t *traffic) Recount(context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{global: t.records}}
	t.next()
	return snap, nil
}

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

	DescribeTable("reports no drift writes between its reads cause, and a drift that is there when no write moved its counter",
		func(ctx SpecContext, at int, moves []int, reported bool) {
			// The recount sees what the writes after it leave undone.
			Expect(capacity.Audit(ctx, &traffic{counter: 2, records: 2, at: at, moves: moves})).To(BeEmpty())
			drift, err := capacity.Audit(ctx, &traffic{counter: 3, records: 2, at: at, moves: moves})
			Expect(err).NotTo(HaveOccurred())
			if !reported {
				Expect(drift).To(BeEmpty(), "writes moved its counter during the audit")
				return
			}
			Expect(drift).To(Equal([]capacity.Drift{{Counter: "environments", Key: global, Stored: 3, Expected: 2}}))
		},
		Entry("with no write", 0, nil, true),
		Entry("a reservation after the counters are read", 1, []int{1}, false),
		Entry("a reservation after the records are recounted", 2, []int{1}, false),
		Entry("a reservation after the audit", 3, []int{1}, true),
		Entry("a reservation and a release after the counters are read, leaving the counter as it was", 1, []int{1, -1}, false),
		Entry("a reservation and a release after the records are recounted", 2, []int{1, -1}, false),
	)

	It("reports no drift when a reservation lands before the recount and a release after it, leaving the counter as it was", func(ctx SpecContext) {
		// Read 1, the counters: 2. A reservation: 3. Read 2, the records:
		// 3. A release: 2. Read 3, the counters: 2, with two writes more.
		t := &split{counter: 2, records: 2}
		Expect(capacity.Audit(ctx, t)).To(BeEmpty())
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

	It("reports a share whose environments or runnable jobs drifted, and one with no stored item at all", Label(testsupport.Req(16)), func(ctx SpecContext) {
		drifted, missing, fine := capacity.ShareKey("q", "p1"), capacity.ShareKey("q", "p2"), capacity.ShareKey("q", "p3")
		stored := capacity.Snapshot{
			ShareEnvironments: map[capacity.Key]int{drifted: 2, fine: 1},
			ShareRunnable:     map[capacity.Key]int{drifted: -1, fine: 4},
		}
		recount := capacity.Snapshot{
			ShareEnvironments: map[capacity.Key]int{drifted: 1, fine: 1},
			ShareRunnable:     map[capacity.Key]int{drifted: 0, missing: 3, fine: 4},
		}
		drift, err := capacity.Audit(ctx, counts{stored, recount})
		Expect(err).NotTo(HaveOccurred())
		Expect(drift).To(Equal([]capacity.Drift{
			{Counter: "environments", Key: drifted, Stored: 2, Expected: 1},
			{Counter: "runnable", Key: drifted, Stored: -1, Expected: 0},
			{Counter: "runnable", Key: missing, Stored: 0, Expected: 3},
		}))
		Expect(drift[1].String()).To(Equal("runnable share q/p1: stored -1, expected 0"))
	})
})

// split is global's environments with a reservation after the first read
// and a release after the second, so the counter reads the same before
// and after the recount, which saw the reservation.
type split struct{ counter, records, writes, reads int }

func (t *split) move(n int) { t.counter += n; t.records += n; t.writes++ }

func (t *split) after() {
	t.reads++
	switch t.reads {
	case 1:
		t.move(1)
	case 2:
		t.move(-1)
	}
}

func (t *split) Stored(context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{global: t.counter}, EnvironmentWrites: map[capacity.Key]int{global: t.writes}}
	t.after()
	return snap, nil
}

func (t *split) Recount(context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{global: t.records}}
	t.after()
	return snap, nil
}
