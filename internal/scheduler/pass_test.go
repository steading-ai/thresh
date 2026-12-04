package scheduler_test

import (
	"context"
	"fmt"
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

	It("stops at the spending limit, which refuses every pipeline alike, and reports it", Label(testsupport.Req(18), testsupport.Req(14)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.spendable = 2
		q.add("A", 5, 0)
		q.add("B", 5, 0)
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(2))
		Expect(res.Limit).To(Equal(capacity.ScopeSpending))
		Expect(q.served).To(HaveLen(2))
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
		Expect(q.marks[:2]).To(ConsistOf(mark{"A", true, 7}, mark{"B", true, 7}), "both found eligible at round count 7")
		Expect(q.served).To(Equal([]served{{q.served[0].Job, "A", 8}, {q.served[1].Job, "B", 9}}))
		Expect(q.shares["B"].Since).To(Equal(uint64(9)), "the round that served B")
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

		It("waits for a hidden head before serving another pipeline, since the hidden one may outrank it", Label(testsupport.Req(15)), func(ctx SpecContext) {
			q := newQueue(1, 100)
			q.add("urgent", 1, 5)
			q.add("routine", 3, 0)
			q.hidden["urgent"] = 1
			s := &scheduler.Scheduler{Store: q, Reserver: q, Sleep: func(context.Context, time.Duration) error {
				q.mu.Lock()
				q.hidden["urgent"] = 0
				q.mu.Unlock()
				return nil
			}}
			res, err := s.Pass(ctx, q.id)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.Reserved).To(Equal(1))
			Expect(q.servedPipelines()).To(Equal([]string{"urgent"}))
		})

		It("serves what the index shows once it has waited enough", func(ctx SpecContext) {
			q := newQueue(1, 100)
			q.add("urgent", 1, 5)
			q.add("routine", 3, 0)
			q.hidden["urgent"] = 1
			waits := 0
			s := &scheduler.Scheduler{Store: q, Reserver: q, Sleep: func(context.Context, time.Duration) error { waits++; return nil }}
			res, err := s.Pass(ctx, q.id)
			Expect(err).NotTo(HaveOccurred())
			Expect(waits).To(Equal(scheduler.DefaultLagWaits))
			Expect(q.servedPipelines()).To(Equal([]string{"routine"}))
			Expect(res.Limit).To(Equal(capacity.ScopeQueue))
			Expect(res.Lagging).To(BeEmpty(), "a pass that stopped at a limit reports no lagging pipeline")
		})
	})

	It("stops at the burst cap, and reports it", Label(testsupport.Req(19)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.add("A", 10, 0)
		s := &scheduler.Scheduler{Store: q, Reserver: q, Burst: 3}
		res, err := s.Pass(ctx, q.id)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(scheduler.Result{Reserved: 3, Capped: true}))
	})

	It("reserves nothing while the queue's backend refuses, and reports until when", Label(testsupport.Req(19)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.add("A", 2, 0)
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		q.backoff = now.Add(time.Minute)
		s := &scheduler.Scheduler{Store: q, Reserver: q, Now: func() time.Time { return now }}
		res, err := s.Pass(ctx, q.id)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(scheduler.Result{BackoffUntil: q.backoff}))
		now = q.backoff
		res, err = s.Pass(ctx, q.id)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Reserved).To(Equal(2))
	})

	It("works through a run of taken jobs the lagging index still shows without giving up as contended", Label(testsupport.Req(20)), func(ctx SpecContext) {
		q := newQueue(0, 100)
		q.add("A", 1, 0)
		for i := range 40 {
			g := q.runnable["A"][0]
			g.Job.ID = fmt.Sprintf("taken-%02d", i)
			q.ghosts["A"] = append(q.ghosts["A"], g)
		}
		res := pass(ctx, q)
		Expect(res.Reserved).To(Equal(1))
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
