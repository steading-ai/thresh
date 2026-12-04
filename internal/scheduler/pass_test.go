package scheduler_test

import (
	"context"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("a scheduling pass", Label(testsupport.Unit), func() {
	pass := func(ctx context.Context, q *queue) scheduler.Result {
		GinkgoHelper()
		s := &scheduler.Scheduler{Store: q, Reserver: q}
		res, err := s.Pass(ctx, q.id)
		Expect(err).NotTo(HaveOccurred())
		return res
	}

	Describe("starvation", Label(testsupport.Req(16)), func() {
		It("schedules pipeline B's one job within 2 passes behind 500 of pipeline A's, at capacity 2", func(ctx SpecContext) {
			q := newQueue(2, 100)
			q.add("A", 500, 0)
			q.add("B", 1, 0)
			for range 2 {
				pass(ctx, q)
				if len(q.served) > 0 {
					q.release(q.served[0].Pipeline)
				}
			}
			Expect(q.servedPipelines()).To(ContainElement("B"))
			Expect(q.servedPipelines()[:2]).To(ConsistOf("A", "B"), "B goes in the first pass, as it has fewer environments")
		})

		It("serves B within aging plus N rounds when one slot frees at a time and A wins every tie", func(ctx SpecContext) {
			q := newQueue(1, 100)
			q.add("A", 500, 0)
			q.add("B", 1, 0)
			const bound = scheduler.DefaultAging + 2 // A + N, N = 2 pipelines
			for range bound {
				pass(ctx, q)
				q.release(q.served[len(q.served)-1].Pipeline)
			}
			got := q.servedPipelines()
			Expect(got).To(HaveLen(bound))
			b := slices.Index(got, "B")
			Expect(b).To(BeNumerically(">=", 0), "B is reserved within %d rounds", bound)
			Expect(got[:b]).To(HaveEach("A"), "A's earlier head wins every tie until aging promotes B")
			Expect(b).To(Equal(scheduler.DefaultAging), "B is promoted in round 11, when 11 − 0 > 10")
		})
	})

	It("reserves until the queue's limit, and reports it", Label(testsupport.Req(13), testsupport.Req(14)), func(ctx SpecContext) {
		q := newQueue(3, 100)
		q.add("A", 5, 0)
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(3))
		Expect(res.Limit).To(Equal(capacity.ScopeQueue))
		Expect(q.inUse).To(Equal(3))
	})

	It("stops at the global limit, and reports it", Label(testsupport.Req(12), testsupport.Req(14)), func(ctx SpecContext) {
		q := newQueue(0, 2)
		q.add("A", 5, 0)
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(2))
		Expect(res.Limit).To(Equal(capacity.ScopeGlobal))
	})

	It("passes over a pipeline at its limit and serves the others", Label(testsupport.Req(13)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.pipeLimit["A"] = 1
		q.add("A", 3, 0)
		q.add("B", 2, 0)
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(3))
		Expect(q.pipeInUse).To(Equal(map[string]int{"A": 1, "B": 2}))
		Expect(q.shares["A"].Eligible).To(BeFalse())
	})

	It("never serves a lower priority class while a higher one has runnable jobs, even at its pipeline's limit", Label(testsupport.Req(15)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.pipeLimit["urgent"] = 1
		q.add("urgent", 2, 5)
		q.add("routine", 3, 0)
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(1))
		Expect(q.servedPipelines()).To(Equal([]string{"urgent"}))
	})

	It("marks a pipeline eligible since the round count it was found at, and the round that serves it moves since on", Label(testsupport.Req(16)), func(ctx SpecContext) {
		q := newQueue(2, 100)
		q.rounds = 7
		q.add("A", 1, 0)
		q.add("B", 2, 0)
		pass(ctx, q)
		Expect(q.served).To(HaveLen(2))
		Expect(q.shares["B"].Since).To(BeNumerically(">=", 8))
		Expect(q.shares["B"].Eligible).To(BeTrue())
		_, ok := q.shares["A"]
		Expect(ok).To(BeTrue(), "A still holds an environment")
	})

	It("deletes a share item that counts neither environments nor runnable jobs", Label(testsupport.Req(16)), func(ctx SpecContext) {
		q := newQueue(1, 100)
		q.add("A", 1, 0)
		pass(ctx, q)
		q.release("A")
		pass(ctx, q)
		Expect(q.shares).NotTo(HaveKey("A"))
	})

	It("serves a job the lagging index first shows at a version another writer moved on from", Label(testsupport.Req(20)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.add("A", 1, 0)
		q.runnable["A"][0].Job.Version = q.runnable["A"][0].Job.Version.Next().Next()
		old := q.runnable["A"][0]
		old.Job.Version = state.First
		q.ghosts["A"] = []scheduler.Head{old}
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(1))
		Expect(res.Lagging).To(BeEmpty())
	})

	It("tries the next head when the lagging index still shows a job another writer took", Label(testsupport.Req(20)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.add("A", 1, 0)
		q.ghosts["A"] = append(q.ghosts["A"], q.runnable["A"][0])
		q.ghosts["A"][0].Job.ID = "taken"
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(1))
		Expect(q.served[0].Job).NotTo(Equal("taken"))
	})

	Describe("an index that lags", Label(testsupport.Req(17), testsupport.Req(20)), func() {
		It("waits for the index to show a pipeline's runnable job, and serves it", func(ctx SpecContext) {
			q := newQueue(0, 100)
			q.add("A", 1, 0)
			q.hidden["A"] = 1
			var waits []time.Duration
			s := &scheduler.Scheduler{Store: q, Reserver: q, Sleep: func(_ context.Context, d time.Duration) error {
				if waits = append(waits, d); len(waits) == 2 {
					q.mu.Lock()
					q.hidden["A"] = 0
					q.mu.Unlock()
				}
				return nil
			}}
			res, err := s.Pass(ctx, q.id)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.Reserved).To(Equal(1))
			Expect(res.Lagging).To(BeEmpty())
			Expect(waits).To(Equal([]time.Duration{scheduler.DefaultLagWait, 2 * scheduler.DefaultLagWait}))
		})

		It("reports a pipeline the index never shows once it has waited enough", func(ctx SpecContext) {
			q := newQueue(0, 100)
			q.add("A", 1, 0)
			q.hidden["A"] = 1
			waits := 0
			s := &scheduler.Scheduler{Store: q, Reserver: q, LagWaits: 3, Sleep: func(context.Context, time.Duration) error { waits++; return nil }}
			res, err := s.Pass(ctx, q.id)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.Reserved).To(BeZero())
			Expect(res.Lagging).To(Equal([]string{"A"}))
			Expect(waits).To(Equal(3))
		})

		It("doesn't wait when another pipeline can be served", func(ctx SpecContext) {
			q := newQueue(1, 100)
			q.add("A", 1, 0)
			q.add("B", 1, 0)
			q.hidden["A"] = 1
			s := &scheduler.Scheduler{Store: q, Reserver: q, Sleep: func(context.Context, time.Duration) error {
				Fail("a pass with work to do waited")
				return nil
			}}
			res, err := s.Pass(ctx, q.id)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.Reserved).To(Equal(1))
		})
	})

	It("reserves nothing more when delivered again, or when 20 passes run at once", Label(testsupport.Req(20)), func(ctx SpecContext) {
		q := newQueue(4, 100)
		q.add("A", 30, 0)
		q.add("B", 30, 0)
		pass(ctx, q)
		Expect(pass(ctx, q).Reserved).To(BeZero(), "a redelivered pass finds the queue full")
		for range 4 {
			q.release(q.served[len(q.served)-1].Pipeline)
		}
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				defer GinkgoRecover()
				pass(ctx, q)
			})
		}
		wg.Wait()
		Expect(q.inUse).To(Equal(4))
		Expect(q.served).To(HaveLen(8))
	})
})
