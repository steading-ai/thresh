package timers_test

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

var t0 = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

var _ = Describe("Route", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(17)), func() {
	DescribeTable("picks the mechanism by distance and kind",
		func(kind timers.Kind, in time.Duration, want timers.Mechanism) {
			Expect(timers.Route(kind, t0.Add(in), t0)).To(Equal(want))
		},
		Entry("a heartbeat loss 2 minutes away goes in an SQS delay", timers.Kind("heartbeat_loss"), 2*time.Minute, timers.SQSDelay),
		Entry("a heartbeat loss exactly 15 minutes away still fits a delay", timers.Kind("heartbeat_loss"), 15*time.Minute, timers.SQSDelay),
		Entry("a heartbeat loss 20 minutes away goes to Scheduler", timers.Kind("heartbeat_loss"), 20*time.Minute, timers.Scheduler),
		Entry("a job timeout 2 minutes away goes to Scheduler, to stay cancellable", timers.Kind("job_timeout"), 2*time.Minute, timers.Scheduler),
		Entry("a deadline already past goes in an SQS delay", timers.Kind("teardown_grace"), -time.Minute, timers.SQSDelay),
	)

	It("arms through the mechanism Route picks, and cancels only a Scheduler kind", func(ctx SpecContext) {
		sched, delay := &armed{}, &armed{}
		r := &timers.Router{Scheduler: sched, Delay: delay, Now: func() time.Time { return t0 }}
		Expect(r.Arm(ctx, "heartbeat_loss", "E1", 3, t0.Add(20*time.Minute))).To(Succeed())
		Expect(r.Arm(ctx, "heartbeat_loss", "E1", 4, t0.Add(2*time.Minute))).To(Succeed())
		Expect(r.Arm(ctx, "build_lifetime", "B1", 1, t0.Add(time.Minute))).To(Succeed())
		Expect(r.Disarm(ctx, "build_lifetime", "B1")).To(Succeed())
		Expect(r.Disarm(ctx, "heartbeat_loss", "E1")).To(Succeed())
		Expect(sched.calls).To(Equal([]string{
			"arm heartbeat_loss E1 3 12:20:00",
			"arm build_lifetime B1 1 12:01:00",
			"disarm build_lifetime B1",
		}))
		Expect(delay.calls).To(Equal([]string{
			"arm heartbeat_loss E1 4 12:02:00",
			"disarm heartbeat_loss E1",
		}))
	})
})

var _ = Describe("Dispatcher", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(20)), func() {
	var (
		jobs *entities
		d    *timers.Dispatcher
	)

	BeforeEach(func() {
		jobs = newEntities()
		d = &timers.Dispatcher{}
		d.Register("job_timeout", jobs.handler())
	})

	It("ignores a timer armed at an epoch since re-armed, and applies the newer one", func(ctx SpecContext) {
		first := jobs.arm("J")
		second := jobs.arm("J")
		Expect(d.Dispatch(ctx, timers.Fired{Kind: "job_timeout", Entity: "J", Epoch: first})).To(Succeed())
		Expect(jobs.Applied()).To(BeEmpty(), "the epoch 1 timer changes nothing")
		Expect(d.Dispatch(ctx, timers.Fired{Kind: "job_timeout", Entity: "J", Epoch: second})).To(Succeed())
		Expect(jobs.Applied()).To(Equal([]timers.Fired{{Kind: "job_timeout", Entity: "J", Epoch: second}}))
	})

	It("applies a fired message delivered twice once", func(ctx SpecContext) {
		f := timers.Fired{Kind: "job_timeout", Entity: "K", Epoch: jobs.arm("K")}
		Expect(d.Dispatch(ctx, f)).To(Succeed())
		Expect(d.Dispatch(ctx, f)).To(Succeed())
		Expect(jobs.Applied()).To(HaveLen(1))
	})

	It("reports only the messages it couldn't decode or apply as batch failures", func(ctx SpecContext) {
		epoch := jobs.arm("J")
		failing := &timers.Dispatcher{}
		failing.Register("job_timeout", jobs.handler())
		failing.Register("job_expiry", timers.Handler{
			Epoch: func(context.Context, string) (int64, error) { return 0, errors.New("table unavailable") },
			Fire:  func(context.Context, timers.Fired) error { return nil },
		})
		resp, err := failing.HandleSQS(ctx, events.SQSEvent{Records: []events.SQSMessage{
			{MessageId: "good", Body: `{"kind":"job_timeout","entity":"J","epoch":` + strconv.FormatInt(epoch, 10) + `}`},
			{MessageId: "garbled", Body: `{`},
			{MessageId: "unknown", Body: `{"kind":"no_such_kind","entity":"J","epoch":1}`},
			{MessageId: "erring", Body: `{"kind":"job_expiry","entity":"J","epoch":1}`},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(ConsistOf(
			events.SQSBatchItemFailure{ItemIdentifier: "garbled"},
			events.SQSBatchItemFailure{ItemIdentifier: "unknown"},
			events.SQSBatchItemFailure{ItemIdentifier: "erring"},
		))
		Expect(jobs.Applied()).To(HaveLen(1))
	})

	It("hands a handler when the queue took the message, which every delivery of it shares", func(ctx SpecContext) {
		var got []timers.Fired
		d.Register("pipeline_schedule", timers.Handler{
			Epoch: func(context.Context, string) (int64, error) { return 1, nil },
			Fire:  func(_ context.Context, f timers.Fired) error { got = append(got, f); return nil },
		})
		body := `{"kind":"pipeline_schedule","entity":"P/S","epoch":1}`
		resp, err := d.HandleSQS(ctx, events.SQSEvent{Records: []events.SQSMessage{
			{MessageId: "sent", Body: body, Attributes: map[string]string{"SentTimestamp": "1797606000123"}},
			{MessageId: "unknown", Body: body},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		Expect(got).To(HaveLen(2))
		Expect(got[0].Sent).To(Equal(time.UnixMilli(1797606000123).UTC()))
		Expect(got[1].Sent).To(BeZero())
	})

	It("refuses a handler missing Epoch or Fire when it is registered", func() {
		Expect(func() { d.Register("job_expiry", timers.Handler{Fire: jobs.handler().Fire}) }).To(PanicWith(ContainSubstring("needs Epoch and Fire")))
	})

	It("runs a reconciler pass for the reconciler's own message", Label(testsupport.Req(17)), func(ctx SpecContext) {
		c := &clock{now: t0}
		step := &items{keys: []string{"a", "b"}, clock: c}
		d.Reconciler = &timers.Reconciler{Steps: []timers.Step{step}, Cursors: timers.MemoryCursors{}, PageSize: 10, Budget: time.Minute, Now: c.Now}
		Expect(d.Dispatch(ctx, timers.Fired{Kind: timers.Reconcile})).To(Succeed())
		Expect(step.seen).To(Equal([]string{"a", "b"}))
	})
})

var _ = Describe("The reconciler", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(17)), func() {
	It("keeps one schedule however often it is armed, and none once disarmed but one final pass", func(ctx SpecContext) {
		s := &schedules{byName: map[string]string{}}
		Expect(timers.ArmReconciler(ctx, s, 5*time.Minute)).To(Succeed())
		Expect(timers.ArmReconciler(ctx, s, 5*time.Minute)).To(Succeed())
		Expect(s.byName).To(Equal(map[string]string{timers.ReconcilerSchedule: `rate 5m0s {"kind":"reconcile"}`}))
		Expect(s.created).To(Equal(1))
		a := &armed{}
		final := t0.Add(5 * time.Minute)
		Expect(timers.DisarmReconciler(ctx, s, a, final)).To(Succeed())
		Expect(timers.DisarmReconciler(ctx, s, a, final)).To(Succeed())
		Expect(s.byName).To(BeEmpty())
		Expect(a.calls).To(Equal([]string{"arm reconcile final 0 12:05:00", "arm reconcile final 0 12:05:00"}), "each disarm arms the final pass again, as one schedule")
		Expect(timers.IsSchedulerKind(timers.Reconcile)).To(BeTrue(), "so the final pass is one schedule, however many checks arm it")
	})

	var (
		c    *clock
		step *items
		r    *timers.Reconciler
	)

	BeforeEach(func() {
		c = &clock{now: t0}
		step = &items{keys: []string{"a", "b", "c", "d", "e", "f", "g"}, clock: c}
		r = &timers.Reconciler{Steps: []timers.Step{step}, Cursors: timers.MemoryCursors{}, PageSize: 3, Budget: time.Hour, Now: c.Now}
	})

	It("stops at its page size and resumes from its cursor on the next pass, starting over after the end", func(ctx SpecContext) {
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep).To(Equal([]timers.StepReport{{Step: "items", Handled: 3, Cursor: "c"}}))
		Expect(step.seen).To(Equal([]string{"a", "b", "c"}))

		rep, err = r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep[0].Handled).To(Equal(3))
		Expect(step.seen).To(Equal([]string{"a", "b", "c", "d", "e", "f"}))

		rep, err = r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep).To(Equal([]timers.StepReport{{Step: "items", Handled: 1, Cursor: ""}}))

		_, err = r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(step.seen[len(step.seen)-3:]).To(Equal([]string{"a", "b", "c"}))
	})

	It("stops when its time budget is spent and resumes from its cursor on the next pass", func(ctx SpecContext) {
		r.PageSize = 100
		r.Budget = 3 * time.Second
		step.cost = time.Second
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		// The second sweep call ends at 4 s, past the budget, so the
		// pass stops before a third.
		Expect(rep).To(Equal([]timers.StepReport{{Step: "items", Handled: 4, Cursor: "d", OutOfTime: true}}))

		rep, err = r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep[0].OutOfTime).To(BeFalse())
		Expect(step.seen).To(Equal([]string{"a", "b", "c", "d", "e", "f", "g"}))
		Expect(rep[0].Cursor).To(BeEmpty(), "the sweep reached the end")
	})

	It("moves past a run of items that need no repair instead of starting over", func(ctx SpecContext) {
		step.healthy = map[string]bool{"a": true, "b": true, "c": true, "d": true}
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep).To(Equal([]timers.StepReport{{Step: "items", Handled: 3, Cursor: ""}}))
		Expect(step.seen).To(Equal([]string{"e", "f", "g"}))
	})

	It("stops a step that makes no progress, keeping its cursor", func(ctx SpecContext) {
		s := &stuck{}
		cursors := timers.MemoryCursors{"stuck": "x"}
		r.Steps, r.Cursors = []timers.Step{s}, cursors
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(s.calls).To(Equal(1))
		Expect(rep).To(Equal([]timers.StepReport{{Step: "stuck", Cursor: "x"}}))
		Expect(cursors).To(Equal(timers.MemoryCursors{"stuck": "x"}))
	})

	It("gives each step a share of the budget, so a slow step can't starve the next", func(ctx SpecContext) {
		slow := &items{name: "slow", keys: []string{"a", "b", "c", "d", "e", "f"}, clock: c, cost: time.Second}
		fast := &items{name: "fast", keys: []string{"x", "y"}, clock: c}
		r.Steps, r.PageSize, r.Budget = []timers.Step{slow, fast}, 100, 4*time.Second
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep).To(Equal([]timers.StepReport{
			{Step: "slow", Handled: 2, Cursor: "b", OutOfTime: true},
			{Step: "fast", Handled: 2, Cursor: ""},
		}))
	})

	It("hands each sweep a context that ends with the step's share of the budget", func(ctx SpecContext) {
		var got time.Time
		r.Now = time.Now
		r.Budget = time.Minute
		r.Steps = []timers.Step{stepFunc(func(ctx context.Context) {
			got, _ = ctx.Deadline()
		})}
		_, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeTemporally("~", time.Now().Add(time.Minute), 5*time.Second))
	})

	It("reports a sweep cut off by the step's share of the budget as out of time, not as a failure", func(ctx SpecContext) {
		r.Now = time.Now
		r.Budget = 50 * time.Millisecond
		r.Steps = []timers.Step{stepFunc(func(ctx context.Context) { <-ctx.Done() })}
		rep, err := r.Pass(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rep).To(Equal([]timers.StepReport{{Step: "func", OutOfTime: true}}))
	})

	It("saves a failing step's progress and still runs the steps after it", func(ctx SpecContext) {
		step.failAt = "e"
		after := &items{name: "after", keys: []string{"x"}, clock: c}
		cursors := timers.MemoryCursors{}
		r.Steps, r.Cursors, r.PageSize = []timers.Step{step, after}, cursors, 100
		rep, err := r.Pass(ctx)
		Expect(err).To(MatchError(ContainSubstring("reconciler step items: a poison item")))
		Expect(rep[0].Handled).To(Equal(4))
		Expect(rep[0].Cursor).To(Equal("d"))
		Expect(rep[1]).To(Equal(timers.StepReport{Step: "after", Handled: 1, Cursor: ""}))
		Expect(cursors).To(HaveKeyWithValue("items", "d"))
	})
})

// stepFunc is a reconciler step that calls f once and reaches its end.
type stepFunc func(ctx context.Context)

func (stepFunc) Name() string { return "func" }

func (f stepFunc) Sweep(ctx context.Context, _ string, _ int) (string, int, error) {
	f(ctx)
	return "", 0, ctx.Err()
}
