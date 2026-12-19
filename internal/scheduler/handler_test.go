package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// queues dispatches the Store and Reserver calls to the fake queue they
// name.
type queues map[string]*queue

func (qs queues) Queue(ctx context.Context, q string) (scheduler.Queue, error) {
	return qs[q].Queue(ctx, q)
}

func (qs queues) Shares(ctx context.Context, q string) ([]scheduler.Share, error) {
	return qs[q].Shares(ctx, q)
}

func (qs queues) Heads(ctx context.Context, q, pipeline string, n int) ([]scheduler.Head, error) {
	return qs[q].Heads(ctx, q, pipeline, n)
}

func (qs queues) PipelineFull(ctx context.Context, pipeline string) (bool, error) {
	for _, q := range qs {
		if _, ok := q.shares[pipeline]; ok {
			return q.PipelineFull(ctx, pipeline)
		}
	}
	return false, nil
}

func (qs queues) Mark(ctx context.Context, q, pipeline string, eligible bool, round uint64) error {
	return qs[q].Mark(ctx, q, pipeline, eligible, round)
}

func (qs queues) Forget(ctx context.Context, q, pipeline string) error {
	return qs[q].Forget(ctx, q, pipeline)
}

func (qs queues) ReserveRound(ctx context.Context, j provision.Job, round uint64) error {
	return qs[j.QueueID].ReserveRound(ctx, j, round)
}

// waitingSet records Wait and Settle.
type waitingSet struct {
	mu      sync.Mutex
	waiting map[string]bool
}

func (w *waitingSet) Wait(_ context.Context, q string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waiting[q] = true
	return nil
}

func (w *waitingSet) Settle(_ context.Context, q string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.waiting, q)
	return nil
}

// Waiting lists the waiting queues, in order.
func (w *waitingSet) Waiting(context.Context) ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Sorted(maps.Keys(w.waiting)), nil
}

// enqueued records each Enqueue.
type enqueued struct {
	mu   sync.Mutex
	sent [][2]string
}

func (e *enqueued) Enqueue(_ context.Context, q, dedup string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sent = append(e.sent, [2]string{q, dedup})
	return nil
}

// retried records each Retry, and fails it while err is set.
type retried struct {
	mu   sync.Mutex
	sent []scheduler.Message
	ids  []string
	err  error
}

func (r *retried) Retry(_ context.Context, m scheduler.Message, dedup string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	r.sent = append(r.sent, m)
	r.ids = append(r.ids, dedup)
	return nil
}

// delivered is the message the scheduling queue would deliver for m, as
// message id.
func delivered(id string, m scheduler.Message) events.SQSMessage {
	return events.SQSMessage{MessageId: id, Body: m.Encode()}
}

// failing fails the reads of the queues in fail with err.
type failing struct {
	queues
	fail map[string]bool
	err  error
}

func (f failing) Queue(ctx context.Context, q string) (scheduler.Queue, error) {
	if f.fail[q] {
		return scheduler.Queue{}, f.err
	}
	return f.queues.Queue(ctx, q)
}

// armed records each Arm.
type armed struct {
	mu   sync.Mutex
	arms []timers.Fired
	at   []time.Time
}

func (a *armed) Arm(_ context.Context, kind timers.Kind, entity string, epoch int64, at time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.arms = append(a.arms, timers.Fired{Kind: kind, Entity: entity, Epoch: epoch})
	a.at = append(a.at, at)
	return nil
}

func (a *armed) Disarm(context.Context, timers.Kind, string) error { return nil }

// readHook calls read before each read of a queue's counters.
type readHook struct {
	queues
	read func()
}

func (r readHook) Queue(ctx context.Context, q string) (scheduler.Queue, error) {
	r.read()
	return r.queues.Queue(ctx, q)
}

func message(id, queue string) events.SQSMessage {
	return events.SQSMessage{MessageId: id, Body: scheduler.Encode(queue)}
}

var _ = Describe("the scheduler function", Label(testsupport.Unit, testsupport.Req(17)), func() {
	var (
		qs   queues
		w    *waitingSet
		enq  *enqueued
		rt   *retried
		tm   *armed
		h    *scheduler.Handler
		qa   *queue
		qb   *queue
		qc   *queue
		noop = func(context.Context, time.Duration) error { return nil }
	)

	BeforeEach(func() {
		qa, qb, qc = newQueue(0, 100), newQueue(0, 100), newQueue(0, 100)
		qa.id, qb.id, qc.id = "a", "b", "c"
		qs = queues{"a": qa, "b": qb, "c": qc}
		w = &waitingSet{waiting: map[string]bool{}}
		enq = &enqueued{}
		rt = &retried{}
		tm = &armed{}
		h = &scheduler.Handler{
			Scheduler: &scheduler.Scheduler{Store: qs, Reserver: qs, Sleep: noop},
			Enqueuer:  enq, Retrier: rt, Waiting: w, Timers: tm, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		}
	})

	It("reserves nothing more when a pass message is delivered again", Label(testsupport.Req(20)), func(ctx SpecContext) {
		qa.add("p", 3, 0)
		ev := events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}}
		resp, err := h.Handle(ctx, ev)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(qa.served).To(HaveLen(3))

		resp, err = h.Handle(ctx, ev)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(qa.served).To(HaveLen(3))
		Expect(qa.globalInUse).To(Equal(3))
	})

	It("runs one pass for a queue however many of the batch's messages name it, and schedules another when the pass stops at the Burst cap", func(ctx SpecContext) {
		qa.add("p", 3, 0)
		h.Scheduler.Burst = 1
		resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a"), message("m2", "a")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(qa.served).To(HaveLen(1))
		Expect(enq.sent).To(Equal([][2]string{{"a", scheduler.Dedup("m1", "capped")}}))
	})

	It("serves 5 runnable jobs in 3 passes of at most the backend's Burst of 2, each capped pass scheduling the next", Label(testsupport.Req(19)), func(ctx SpecContext) {
		qa.add("p", 5, 0)
		h.Scheduler.Burst = 2
		next := "m1"
		var passes []int
		for range 5 {
			before, sent := len(qa.served), len(enq.sent)
			resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message(next, "a")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			passes = append(passes, len(qa.served)-before)
			if len(enq.sent) == sent {
				break
			}
			Expect(enq.sent[sent]).To(Equal([2]string{"a", scheduler.Dedup(next, "capped")}))
			next = enq.sent[sent][1]
		}
		Expect(passes).To(Equal([]int{2, 2, 1}))
		Expect(w.waiting).NotTo(HaveKey("a"), "the last pass served everything")
	})

	Describe("a queue whose backend refuses", Label(testsupport.Req(19)), func() {
		var (
			now  time.Time
			disp *timers.Dispatcher
		)
		BeforeEach(func() {
			now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			h.Scheduler.Now = func() time.Time { return now }
			qa.add("p", 1, 0)
			qa.backoff = now.Add(30 * time.Second)
			disp = &timers.Dispatcher{}
			disp.Register(scheduler.BackoffTimer, scheduler.Backoff(qs, enq))
		})

		It("reserves nothing before the backoff ends, keeps the queue waiting, and arms a timer for then", func(ctx SpecContext) {
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(qa.served).To(BeEmpty())
			Expect(w.waiting).To(HaveKey("a"))
			Expect(tm.arms).To(Equal([]timers.Fired{{Kind: scheduler.BackoffTimer, Entity: "a", Epoch: qa.backoff.Unix()}}))
			Expect(tm.at).To(Equal([]time.Time{qa.backoff}))
		})

		It("schedules one pass for the queue when the timer fires, however often it is delivered, and the pass reserves", Label(testsupport.Req(20)), func(ctx SpecContext) {
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}})
			Expect(err).NotTo(HaveOccurred())
			fired := tm.arms[0]
			now = qa.backoff
			Expect(disp.Dispatch(ctx, fired)).To(Succeed())
			Expect(disp.Dispatch(ctx, fired)).To(Succeed())
			Expect(enq.sent).To(HaveLen(2))
			Expect(enq.sent[0]).To(Equal(enq.sent[1]), "one deduplication ID, so the FIFO queue keeps one pass")
			Expect(enq.sent[0][0]).To(Equal("a"))

			_, err = h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message(enq.sent[0][1], "a")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(qa.served).To(HaveLen(1))
			Expect(tm.arms).To(HaveLen(1), "a pass after the backoff arms nothing")
		})

		It("drops a firing for a backoff a later refusal replaced", func(ctx SpecContext) {
			stale := timers.Fired{Kind: scheduler.BackoffTimer, Entity: "a", Epoch: qa.backoff.Unix()}
			qa.backoff = qa.backoff.Add(time.Minute)
			Expect(disp.Dispatch(ctx, stale)).To(Succeed())
			Expect(enq.sent).To(BeEmpty())
		})
	})

	Describe("queues the spending limit stopped", Label(testsupport.Req(14), testsupport.Req(18)), func() {
		var (
			now   time.Time
			disp  *timers.Dispatcher
			start = time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
		)
		BeforeEach(func() {
			now = time.Date(2026, 12, 31, 23, 30, 0, 0, time.FixedZone("PST", -8*3600))
			h.Scheduler.Now = func() time.Time { return now }
			for _, q := range []*queue{qa, qb} {
				q.add("p", 1, 0)
				q.spendable = 0
			}
			disp = &timers.Dispatcher{}
			disp.Register(scheduler.MonthTimer, scheduler.MonthStart(w, enq))
		})

		It("keeps each queue waiting and arms one timer for the start of the next month in UTC", func(ctx SpecContext) {
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a"), message("m2", "b")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(qa.served).To(BeEmpty())
			Expect(w.waiting).To(Equal(map[string]bool{"a": true, "b": true}))
			month := timers.Fired{Kind: scheduler.MonthTimer, Entity: "2027-02", Epoch: start.Unix()}
			Expect(tm.arms).To(Equal([]timers.Fired{month, month}), "2026-12-31 23:30 PST is already January in UTC; every refusal arms the same timer")
			Expect(tm.at).To(Equal([]time.Time{start, start}))
		})

		It("schedules one pass for each waiting queue when the month begins, and nothing new when the firing is delivered again", func(ctx SpecContext) {
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a"), message("m2", "b")}})
			Expect(err).NotTo(HaveOccurred())
			fired := tm.arms[0]
			Expect(disp.Dispatch(ctx, fired)).To(Succeed())
			Expect(enq.sent).To(Equal([][2]string{
				{"a", scheduler.Dedup(string(scheduler.MonthTimer), "2027-02", "a")},
				{"b", scheduler.Dedup(string(scheduler.MonthTimer), "2027-02", "b")},
			}))
			Expect(disp.Dispatch(ctx, fired)).To(Succeed())
			Expect(enq.sent[2:]).To(Equal(enq.sent[:2]), "the same deduplication IDs, so the FIFO queue keeps one pass each")

			By("the new month's ledger admitting the passes' reservations")
			qa.spendable, qb.spendable = -1, -1
			_, err = h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message(enq.sent[0][1], "a"), message(enq.sent[1][1], "b")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(qa.served).To(HaveLen(1))
			Expect(qb.served).To(HaveLen(1))
			Expect(w.waiting).To(BeEmpty())
		})

		It("arms the month after the one the pass began in, when the pass ends after midnight", func(ctx SpecContext) {
			calls := 0
			h.Scheduler.Now = func() time.Time {
				calls++
				if calls == 1 {
					return time.Date(2027, 1, 31, 23, 59, 59, 900_000_000, time.UTC)
				}
				return time.Date(2027, 2, 1, 0, 0, 0, 300_000_000, time.UTC)
			}
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}})
			Expect(err).NotTo(HaveOccurred())
			Expect(calls).To(BeNumerically(">", 1), "the pass read the clock after midnight")
			Expect(tm.arms).To(Equal([]timers.Fired{{Kind: scheduler.MonthTimer, Entity: "2027-02", Epoch: start.Unix()}}),
				"refused by January's ledger, so February's start, not March's")
		})

		It("drops a firing for a month it can't read", func(ctx SpecContext) {
			w.waiting["a"] = true
			Expect(disp.Dispatch(ctx, timers.Fired{Kind: scheduler.MonthTimer, Entity: "January", Epoch: 1})).To(Succeed())
			Expect(enq.sent).To(BeEmpty())
		})
	})

	It("keeps a queue a limit stopped as waiting, and settles one whose pass served everything", func(ctx SpecContext) {
		qa.add("p", 2, 0)
		qa.limit = 1
		qb.add("p", 1, 0)
		w.waiting["b"] = true
		_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a"), message("m2", "b")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(w.waiting).To(Equal(map[string]bool{"a": true}))
	})

	It("marks a queue waiting before its pass reads the counters, so an environment ending during the pass schedules it again", Label(testsupport.Req(11)), func(ctx SpecContext) {
		qa.add("p", 1, 0)
		var waitingAtRead bool
		h.Scheduler.Store = readHook{queues: qs, read: func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			waitingAtRead = w.waiting["a"]
		}}
		_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(waitingAtRead).To(BeTrue())
		Expect(w.waiting).To(BeEmpty(), "a pass that served everything settles its queue")
	})

	It("keeps a queue whose runnable jobs a pipeline's limit turned away as waiting", func(ctx SpecContext) {
		qa.add("p", 2, 0)
		qa.pipeLimit["p"] = 1
		_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", "a")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(qa.served).To(HaveLen(1))
		Expect(w.waiting).To(HaveKey("a"))
	})

	Describe("a pass that ends lagging or fails", Label(testsupport.Req(16)), func() {
		It("isn't reported as a batch item failure, holds back no later queue, and is retried with a message the queue delivers next", func(ctx SpecContext) {
			qa.add("p", 1, 0)
			qb.add("p", 1, 0)
			qb.hidden["p"] = 1
			qc.add("p", 1, 0)
			resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{
				message("m1", "a"), message("m2", "b"), message("m3", "c"), message("m4", "b"),
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			Expect(qa.served).To(HaveLen(1))
			Expect(qc.served).To(HaveLen(1), "a queue after a lagging one is passed")
			Expect(w.waiting).To(HaveKey("b"))
			Expect(rt.sent).To(Equal([]scheduler.Message{{QueueID: "b", Retry: 1}}))
			Expect(rt.ids).To(Equal([]string{scheduler.Dedup("m2", "retry")}), "a deduplication ID no event's message uses")

			By("delivering the retry once the index shows the job")
			qb.hidden["p"] = 0
			resp, err = h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{delivered("r1", rt.sent[0])}})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			Expect(qb.served).To(HaveLen(1))
			Expect(rt.sent).To(HaveLen(1))
		})

		It("retries a pass whose store fails, each retry with its own deduplication ID, and drops it after MaxRetries", func(ctx SpecContext) {
			qa.add("p", 1, 0)
			h.Scheduler.Store = failing{queues: qs, fail: map[string]bool{"a": true}, err: errors.New("throttled")}
			m := events.SQSMessage{MessageId: "m0", Body: scheduler.Encode("a")}
			for i := range scheduler.MaxRetries + 1 {
				resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{m}})
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.BatchItemFailures).To(BeEmpty())
				if i < scheduler.MaxRetries {
					Expect(rt.sent).To(HaveLen(i + 1))
					Expect(rt.sent[i]).To(Equal(scheduler.Message{QueueID: "a", Retry: i + 1}))
					m = delivered(fmt.Sprintf("r%d", i+1), rt.sent[i])
				}
			}
			Expect(rt.sent).To(HaveLen(scheduler.MaxRetries), "the last retry's failure is dropped, for the reconciler's sweep")
			Expect(slices.Compact(slices.Sorted(slices.Values(rt.ids)))).To(HaveLen(scheduler.MaxRetries))
			Expect(qa.served).To(BeEmpty())
		})

		It("counts retries again from an event's own message in the same batch", func(ctx SpecContext) {
			qa.add("p", 1, 0)
			qa.hidden["p"] = 1
			_, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{
				delivered("r1", scheduler.Message{QueueID: "a", Retry: scheduler.MaxRetries}), message("m1", "a"),
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(rt.sent).To(Equal([]scheduler.Message{{QueueID: "a", Retry: 1}}))
		})

		It("is reported as failed, with every message after it, so the FIFO order holds, when its retry can't be sent", func(ctx SpecContext) {
			qa.add("p", 1, 0)
			qb.add("p", 1, 0)
			qb.hidden["p"] = 1
			qc.add("p", 1, 0)
			rt.err = errors.New("unavailable")
			resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{
				message("m1", "a"), message("m2", "b"), message("m3", "c"), message("m4", "b"),
			}})
			Expect(err).NotTo(HaveOccurred())
			var failed []string
			for _, f := range resp.BatchItemFailures {
				failed = append(failed, f.ItemIdentifier)
			}
			Expect(failed).To(ConsistOf("m2", "m4", "m3"))
			Expect(qa.served).To(HaveLen(1))
			Expect(qc.served).To(BeEmpty(), "a queue after a failure isn't passed")
		})
	})

	It("drops a message that names no queue", func(ctx SpecContext) {
		qa.add("p", 1, 0)
		resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{{MessageId: "bad", Body: "{}"}, message("m1", "a")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(qa.served).To(HaveLen(1))
	})
})

// schedules records the reconciler's schedule as Scheduler keeps it.
type schedules struct {
	mu    sync.Mutex
	every map[string]time.Duration
	calls int
}

func (s *schedules) EnsureRate(_ context.Context, name string, every time.Duration, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.every[name] = every
	return nil
}

func (s *schedules) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	delete(s.every, name)
	return nil
}

var _ = Describe("an activity check", Label(testsupport.Unit, testsupport.Req(17), testsupport.Req(23)), func() {
	var (
		activity int
		sched    *schedules
		enq      *enqueued
		w        *waitingSet
		tm       *armed
		h        *scheduler.Handler
	)
	t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	BeforeEach(func() {
		activity, sched, enq, w, tm = 0, &schedules{every: map[string]time.Duration{}}, &enqueued{}, &waitingSet{waiting: map[string]bool{}}, &armed{}
		h = &scheduler.Handler{
			Scheduler: &scheduler.Scheduler{Now: func() time.Time { return t0 }},
			Enqueuer:  enq, Waiting: w, Timers: tm, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Activity:  func(context.Context) (int, error) { return activity, nil },
			Schedules: sched, ReconcileEvery: 5 * time.Minute, DeadLetterQueue: "thresh-scheduling-dlq.fifo",
		}
	})

	It("keeps the reconciler's schedule while any build or environment hasn't ended, and deletes it once none is, whatever the batch repeats", func(ctx SpecContext) {
		activity = 2
		resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", scheduler.ActivityGroup), message("m2", scheduler.ActivityGroup)}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(sched.every).To(Equal(map[string]time.Duration{timers.ReconcilerSchedule: 5 * time.Minute}))
		Expect(sched.calls).To(Equal(1), "a batch's checks run one")
		Expect(w.waiting).To(BeEmpty(), "a check is no queue")

		Expect(tm.arms).To(BeEmpty(), "no final pass while there is work")

		activity = 0
		_, err = h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m3", scheduler.ActivityGroup)}})
		Expect(err).NotTo(HaveOccurred())
		Expect(sched.every).To(BeEmpty())
		Expect(tm.arms).To(Equal([]timers.Fired{{Kind: timers.Reconcile, Entity: timers.FinalPass}}), "one final pass, for what the last work left")
		Expect(tm.at).To(Equal([]time.Time{t0.Add(5 * time.Minute)}))
	})

	It("fails its message, to be retried, when the shards can't be read", func(ctx SpecContext) {
		h.Activity = func(context.Context) (int, error) { return 0, errors.New("throttled") }
		resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{message("m1", scheduler.ActivityGroup)}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(Equal([]events.SQSBatchItemFailure{{ItemIdentifier: "m1"}}))
	})

	It("sends a dead-lettered check again with a new deduplication ID, and drops a dead-lettered pass", func(ctx SpecContext) {
		dead := func(id, queue string) events.SQSMessage {
			m := message(id, queue)
			m.EventSourceARN = "arn:aws:sqs:us-east-1:000000000000:thresh-scheduling-dlq.fifo"
			return m
		}
		activity = 1
		resp, err := h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{dead("d1", scheduler.ActivityGroup), dead("d2", "q")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(enq.sent).To(Equal([][2]string{{scheduler.ActivityGroup, scheduler.Dedup("d1", "redrive")}}))
		Expect(sched.calls).To(BeZero(), "the check runs from the scheduling queue, in its group")
		Expect(w.waiting).To(BeEmpty())
	})
})
