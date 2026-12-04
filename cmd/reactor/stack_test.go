package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// recorded collects the events a sink or observe received.
type recorded struct {
	mu     sync.Mutex
	events []exec.Event
}

func (r *recorded) add(e exec.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// kinds lists the kinds of the events received, in order.
func (r *recorded) kinds() []exec.EventKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ks []exec.EventKind
	for _, e := range r.events {
		ks = append(ks, e.Kind)
	}
	return ks
}

var _ = Describe("the reactor's fake backend across replicas", Label(testsupport.Unit, testsupport.Req(1), testsupport.Req(20), testsupport.Op("job.finish")), func() {
	var (
		sunk, observed *recorded
		observeErr     error
		replica        func() stackBackend
	)

	BeforeEach(func() {
		sunk, observed, observeErr = &recorded{}, &recorded{}, nil
		replica = func() stackBackend {
			f := fake.New(exec.SinkFunc(sunk.add), fake.Options{})
			DeferCleanup(f.Close)
			return stackBackend{Backend: f, observe: func(_ context.Context, e exec.Event) error {
				observed.add(e)
				return observeErr
			}}
		}
	})

	It("terminates an environment another replica provisioned by applying its termination itself", func(ctx SpecContext) {
		a, b := replica(), replica()
		_, err := a.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Terminate(ctx, "e1")).To(Succeed())
		Expect(observed.kinds()).To(Equal([]exec.EventKind{exec.Terminated}))
	})

	It("returns the error applying the termination failed with, so the record is delivered again", func(ctx SpecContext) {
		observeErr = errors.New("throttled")
		Expect(replica().Terminate(ctx, "e1")).To(MatchError("throttled"))
	})

	It("terminates an environment it provisioned through the fake, and applies the termination itself, retrying it until it applies", func(ctx SpecContext) {
		a := replica()
		_, err := a.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).NotTo(HaveOccurred())
		observeErr = errors.New("throttled")
		Expect(a.Terminate(ctx, "e1")).To(MatchError("throttled"))
		observeErr = nil
		Expect(a.Terminate(ctx, "e1")).To(Succeed(), "the record asking for it, delivered again")
		a.Flush()
		Expect(sunk.kinds()).To(ContainElement(exec.Terminated))
		Expect(observed.kinds()).To(Equal([]exec.EventKind{exec.Terminated, exec.Terminated}))
	})

	It("delivers every event an invocation caused before the invocation returns", func(ctx SpecContext) {
		slow := &recorded{}
		f := fake.New(exec.SinkFunc(func(e exec.Event) {
			time.Sleep(20 * time.Millisecond)
			slow.add(e)
		}), fake.Options{})
		DeferCleanup(f.Close)
		_, err := f.Provision(ctx, exec.EnvSpec{ID: "e1"})
		Expect(err).NotTo(HaveOccurred())
		fn := &function{reactor: &reactor.Reactor{Registry: &reactor.Registry{}}, flush: f.Flush}
		_, err = fn.Handle(ctx, events.DynamoDBEvent{})
		Expect(err).NotTo(HaveOccurred())
		Expect(slow.kinds()).To(Equal([]exec.EventKind{exec.Launched, exec.Running}))
	})
})
