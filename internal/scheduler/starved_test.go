package scheduler_test

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// oldest is a StarvedStore: each queue's oldest runnable job's time, the
// zero time for a queue with none.
type oldest struct {
	since map[string]time.Time
	err   error
	reads []string
}

func (o *oldest) QueueIDs(context.Context) ([]string, error) {
	out := make([]string, 0, len(o.since))
	for q := range o.since {
		out = append(out, q)
	}
	return out, nil
}

func (o *oldest) OldestRunnable(_ context.Context, q string) (time.Time, bool, error) {
	o.reads = append(o.reads, q)
	if o.err != nil {
		return time.Time{}, false, o.err
	}
	t := o.since[q]
	return t, !t.IsZero(), nil
}

var _ = Describe("the reconciler's sweep of starved queues", Label(testsupport.Unit, testsupport.Req(16)), func() {
	var (
		now   time.Time
		store *oldest
		enq   *enqueued
		step  *scheduler.Starved
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		now = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		store = &oldest{since: map[string]time.Time{
			"old":    now.Add(-scheduler.DefaultStarvedAfter - time.Second),
			"recent": now.Add(-time.Second),
			"empty":  {},
		}}
		enq = &enqueued{}
		step = &scheduler.Starved{Store: store, Enqueuer: enq, Now: func() time.Time { return now }}
	})

	It("enqueues a pass for a queue whose oldest runnable job waited past the bound, and none for a queue without one", func(ctx SpecContext) {
		r := &timers.Reconciler{Steps: []timers.Step{step}, Cursors: timers.MemoryCursors{}, PageSize: 100, Budget: time.Minute}
		reports, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(reports).To(HaveLen(1))
		Expect(reports[0].Handled).To(Equal(3))
		Expect(reports[0].Cursor).To(BeEmpty(), "the next pass starts over")
		Expect(enq.sent).To(HaveLen(1))
		Expect(enq.sent[0][0]).To(Equal("old"))

		By("enqueuing again at the next pass, under a new deduplication ID, while the job still waits")
		now = now.Add(5 * time.Minute)
		_, err = r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(enq.sent).To(HaveLen(3), "the recent job has waited past the bound too")
		Expect(enq.sent[1][1]).NotTo(Equal(enq.sent[0][1]))
	})

	It("visits the queues in order, a page at a time, resuming after the last it visited", func(ctx SpecContext) {
		next, n, err := step.Sweep(ctx, "", 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(2))
		Expect(next).To(Equal("old"))
		Expect(store.reads).To(Equal([]string{"empty", "old"}))

		next, n, err = step.Sweep(ctx, next, 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(1))
		Expect(next).To(BeEmpty())
		Expect(store.reads).To(Equal([]string{"empty", "old", "recent"}))
	})

	It("honours a bound the operator sets", func(ctx SpecContext) {
		step.After = 500 * time.Millisecond
		_, _, err := step.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(enq.sent).To(HaveLen(2))
	})

	It("fails, keeping its cursor, when it can't read a queue", func(ctx SpecContext) {
		store.err = errors.New("throttled")
		next, _, err := step.Sweep(ctx, "empty", 10)
		Expect(err).To(MatchError("throttled"))
		Expect(next).To(Equal("empty"))
	})
})
