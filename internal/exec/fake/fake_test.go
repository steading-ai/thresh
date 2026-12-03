package fake_test

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var clock *fake.Clock

var _ = contract.Describe("fake",
	func(sink exec.Sink) exec.Backend {
		clock = fake.NewClock(time.Unix(0, 0))
		return fake.New(sink, fake.Options{Limits: exec.Limits{Rate: 2, Burst: 3}, Now: clock.Now})
	},
	contract.Options{
		Spec: func(b exec.Backend, id string, s contract.Scenario) exec.EnvSpec {
			switch s {
			case contract.StaysBooting:
				b.(*fake.Backend).Script(id, fake.Script{StayBooting: true})
			case contract.FailsToLaunch:
				b.(*fake.Backend).Script(id, fake.Script{FailReason: "image pull failed"})
			}
			return exec.EnvSpec{ID: id, JobID: "job-" + id, Queue: "default", Endpoint: "http://edge/v3"}
		},
		Close:   func(b exec.Backend) { b.(*fake.Backend).Close() },
		Advance: func(d time.Duration) { clock.Advance(d) },
		Settle:  20 * time.Millisecond,
		Labels:  Labels{testsupport.Unit},
	},
)

var _ = Describe("Fake backend", Label(testsupport.Unit, testsupport.Req(4)), func() {
	var (
		b   *fake.Backend
		rec *contract.Recorder
		ctx = context.Background()
	)
	BeforeEach(func() {
		rec = &contract.Recorder{}
		b = fake.New(rec, fake.Options{})
		DeferCleanup(b.Close)
	})

	It("returns a scripted Provision error and starts nothing", func() {
		boom := errors.New("boom")
		b.Script("e1", fake.Script{ProvisionErr: boom})
		_, err := b.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).To(MatchError(boom))
		b.Flush()
		Expect(rec.All()).To(BeEmpty())
		Expect(b.Live()).To(BeEmpty())
	})

	It("lets its sink call back into it", func() {
		var nested *fake.Backend
		nested = fake.New(exec.SinkFunc(func(e exec.Event) {
			rec.Emit(e)
			if e.Kind == exec.Running {
				Expect(nested.Terminate(ctx, e.EnvID)).To(Succeed())
			}
		}), fake.Options{})
		DeferCleanup(nested.Close)
		_, err := nested.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() []exec.EventKind { return rec.Kinds("e1") }).
			Should(Equal([]exec.EventKind{exec.Launched, exec.Running, exec.Terminated}))
	})

	It("refuses every Provision, not retryably, when its rate never refills", func() {
		zero := fake.New(rec, fake.Options{Limits: exec.Limits{Burst: 1}})
		DeferCleanup(zero.Close)
		_, err := zero.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).NotTo(HaveOccurred())
		_, err = zero.Provision(ctx, exec.EnvSpec{ID: "e2"})
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue())
		Expect(capErr.Retryable).To(BeFalse())
	})

	It("reports exit, loss and interruption of live environments", func() {
		for _, id := range []string{"e1", "e2"} {
			_, err := b.Provision(ctx, exec.EnvSpec{ID: id})
			Expect(err).NotTo(HaveOccurred())
		}
		notice := time.Unix(120, 0)
		Expect(b.Interrupt("e1", notice)).To(Succeed())
		Expect(b.Exit("e1", 3)).To(Succeed())
		Expect(b.Lose("e2", "host vanished")).To(Succeed())
		b.Flush()

		Expect(rec.Kinds("e1")).To(Equal([]exec.EventKind{exec.Launched, exec.Running, exec.Interrupted, exec.Exited}))
		e1 := rec.For("e1")
		Expect(e1[0].Ref).To(Equal("fake-e1"))
		Expect(e1[2].NoticeAt).To(Equal(notice))
		Expect(e1[3].Code).To(Equal(3))
		Expect(rec.For("e2")[2].Reason).To(Equal("host vanished"))
		Expect(contract.CheckOrder(e1)).To(Succeed())

		By("refusing events for an environment that has ended or is unknown")
		Expect(b.Exit("e1", 0)).To(MatchError(ContainSubstring("has ended")))
		Expect(b.Lose("nope", "x")).To(MatchError(exec.ErrUnknown))

		By("listing environments until they are terminated")
		Expect(b.Live()).To(ConsistOf("e1", "e2"))
		Expect(b.Terminate(ctx, "e1")).To(Succeed())
		Expect(b.Live()).To(ConsistOf("e2"))
	})
})
