// Package contract is the normative test of the execution contract
// (docs/adr/0002-execution-model.md): a Ginkgo suite every backend's specs
// run with Describe, so every backend keeps the same promises (R5).
package contract

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// Scenario is how an environment the suite provisions should behave.
type Scenario int

const (
	// Boots: the environment launches and runs the agent's entry point.
	Boots Scenario = iota
	// StaysBooting: the environment launches and never reaches running.
	StaysBooting
	// FailsToLaunch: the environment can't be started.
	FailsToLaunch
)

func (s Scenario) String() string {
	switch s {
	case Boots:
		return "boots"
	case StaysBooting:
		return "stays booting"
	case FailsToLaunch:
		return "fails to launch"
	}
	return fmt.Sprintf("Scenario(%d)", int(s))
}

// Options adapt the suite to one backend.
type Options struct {
	// Spec returns a valid EnvSpec with the given ID that makes the backend
	// behave as s. It is called after New, with the backend New returned.
	Spec func(b exec.Backend, id string, s Scenario) exec.EnvSpec
	// Advance moves the backend's clock forward by d. When it is nil the
	// suite waits d of real time.
	Advance func(d time.Duration)
	// Within bounds how long the suite waits for an event; 5 seconds when
	// zero.
	Within time.Duration
	// Settle is how long the suite watches for an event that must not
	// happen; 200 milliseconds when zero.
	Settle time.Duration
	// Labels are added to the suite's container, such as the backend's
	// test label.
	Labels ginkgo.Labels
}

// Describe declares the contract suite for the backend newBackend builds.
// Each spec builds a fresh backend whose events go to a recorder.
func Describe(name string, newBackend func(exec.Sink) exec.Backend, opts Options) bool {
	within, settle := opts.Within, opts.Settle
	if within == 0 {
		within = 5 * time.Second
	}
	if settle == 0 {
		settle = 200 * time.Millisecond
	}
	labels := append(ginkgo.Labels{testsupport.Req(4), testsupport.Req(5), testsupport.Req(19)}, opts.Labels...)

	return ginkgo.Describe("Execution contract: "+name, labels, func() {
		var (
			b   exec.Backend
			rec *Recorder
			ctx context.Context
			n   int
		)
		ginkgo.BeforeEach(func() {
			ctx = context.Background()
			rec = &Recorder{}
			b = newBackend(rec)
			n = 0
		})
		// provision starts an environment the spec terminates afterwards.
		provision := func(s Scenario) (exec.EnvSpec, exec.Handle) {
			ginkgo.GinkgoHelper()
			n++
			spec := opts.Spec(b, envID(n), s)
			h, err := b.Provision(ctx, spec)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			ginkgo.DeferCleanup(func() { _ = b.Terminate(context.Background(), spec.ID) })
			return spec, h
		}
		kinds := func(id string) func() []exec.EventKind {
			return func() []exec.EventKind { return rec.Kinds(id) }
		}
		legal := func(id string) {
			ginkgo.GinkgoHelper()
			gomega.Expect(CheckOrder(rec.For(id))).To(gomega.Succeed())
		}

		ginkgo.It("reports a booting environment as launched, then running", func() {
			spec, h := provision(Boots)
			gomega.Expect(h.EnvID).To(gomega.Equal(spec.ID))
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.Equal([]exec.EventKind{exec.Launched, exec.Running}))
			legal(spec.ID)
			described, err := b.Describe(ctx, spec.ID)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(described.EnvID).To(gomega.Equal(spec.ID))
		})

		ginkgo.It("provisions one environment however often Provision is called for its ID", func() {
			spec, first := provision(Boots)
			second, err := b.Provision(ctx, spec)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			third, err := b.Provision(ctx, spec)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(second.EnvID).To(gomega.Equal(first.EnvID))
			gomega.Expect(third).To(gomega.Equal(second))
			gomega.Consistently(func() int { return rec.Count(spec.ID, exec.Launched) }).WithTimeout(settle).Should(gomega.Equal(1))
			legal(spec.ID)
		})

		ginkgo.It("terminates a running environment, and reports nothing after", func() {
			spec, _ := provision(Boots)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.HaveLen(3))
			gomega.Consistently(kinds(spec.ID)).WithTimeout(settle).Should(gomega.Equal([]exec.EventKind{exec.Launched, exec.Running, exec.Terminated}))
		})

		ginkgo.It("terminates an environment while it boots, and never reports it running", func() {
			spec, _ := provision(StaysBooting)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Launched))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			gomega.Consistently(kinds(spec.ID)).WithTimeout(settle).ShouldNot(gomega.ContainElement(exec.Running))
			legal(spec.ID)
		})

		ginkgo.It("succeeds terminating an unknown or terminated environment, reporting nothing more", func() {
			gomega.Expect(b.Terminate(ctx, "env-never-provisioned")).To(gomega.Succeed())
			spec, _ := provision(Boots)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Consistently(func() int { return rec.Count(spec.ID, exec.Terminated) }).WithTimeout(settle).Should(gomega.Equal(1))
			gomega.Expect(rec.For("env-never-provisioned")).To(gomega.BeEmpty())
			for _, e := range rec.All() {
				gomega.Expect(e.Kind).NotTo(gomega.BeElementOf(exec.Failed, exec.Lost), "event %+v", e)
			}
			legal(spec.ID)
		})

		ginkgo.It("reports an environment that can't start as failed, with a reason", func() {
			spec, _ := provision(FailsToLaunch)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Failed))
			failed := rec.For(spec.ID)
			gomega.Expect(failed[len(failed)-1].Reason).NotTo(gomega.BeEmpty())
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Consistently(kinds(spec.ID)).WithTimeout(settle).ShouldNot(gomega.ContainElement(exec.Running))
			legal(spec.ID)
		})

		ginkgo.It("answers Describe for an unknown environment with ErrUnknown", func() {
			_, err := b.Describe(ctx, "env-never-provisioned")
			gomega.Expect(err).To(gomega.MatchError(exec.ErrUnknown))
		})

		ginkgo.It("refuses provisioning beyond its rate-limit hint until a token refills", func() {
			l := b.Limits()
			gomega.Expect(l.Rate).To(gomega.BeNumerically(">", 0))
			gomega.Expect(l.Burst).To(gomega.BeNumerically(">=", 1))
			var first exec.EnvSpec
			for i := range l.Burst {
				spec, _ := provision(Boots)
				if i == 0 {
					first = spec
				}
			}
			n++
			over := opts.Spec(b, envID(n), Boots)
			ginkgo.DeferCleanup(func() { _ = b.Terminate(context.Background(), over.ID) })
			_, err := b.Provision(ctx, over)
			var capErr *exec.CapacityError
			gomega.Expect(errors.As(err, &capErr)).To(gomega.BeTrue(), "Provision beyond the burst returned %v", err)
			gomega.Expect(capErr.Retryable).To(gomega.BeTrue())
			gomega.Expect(capErr.RetryAfter).To(gomega.BeNumerically(">", 0))
			gomega.Expect(capErr.RetryAfter).To(gomega.BeNumerically("<=", time.Duration(float64(time.Second)/l.Rate)+time.Millisecond))
			_, err = b.Describe(ctx, over.ID)
			gomega.Expect(err).To(gomega.MatchError(exec.ErrUnknown))
			gomega.Consistently(func() []exec.Event { return rec.For(over.ID) }).WithTimeout(settle).Should(gomega.BeEmpty())

			ginkgo.By("still answering a repeat for an environment it already has")
			_, err = b.Provision(ctx, first)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			ginkgo.By("accepting it once RetryAfter has passed")
			if opts.Advance != nil {
				opts.Advance(capErr.RetryAfter)
			} else {
				time.Sleep(capErr.RetryAfter)
			}
			_, err = b.Provision(ctx, over)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Eventually(kinds(over.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Launched))
		})
	})
}

// envID returns an ID no other spec uses, so a backend whose environments
// outlive a spec, such as containers, never sees one twice.
func envID(n int) string {
	return fmt.Sprintf("env-%d-%d-%d", time.Now().UnixNano(), ginkgo.GinkgoParallelProcess(), n)
}

// Recorder is a Sink that keeps every event, safe for concurrent use.
type Recorder struct {
	mu     sync.Mutex
	events []exec.Event
}

// Emit records e.
func (r *Recorder) Emit(e exec.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// All returns every event, in the order they were emitted.
func (r *Recorder) All() []exec.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// For returns the events of one environment.
func (r *Recorder) For(envID string) []exec.Event {
	var out []exec.Event
	for _, e := range r.All() {
		if e.EnvID == envID {
			out = append(out, e)
		}
	}
	return out
}

// Kinds returns the kinds of one environment's events.
func (r *Recorder) Kinds(envID string) []exec.EventKind {
	var out []exec.EventKind
	for _, e := range r.For(envID) {
		out = append(out, e.Kind)
	}
	return out
}

// Count returns how many of one environment's events are of kind k.
func (r *Recorder) Count(envID string, k exec.EventKind) int {
	n := 0
	for _, e := range r.For(envID) {
		if e.Kind == k {
			n++
		}
	}
	return n
}

// CheckOrder reports whether one environment's events, in the order a
// backend emitted them, are a legal sequence:
//
//   - Launched comes at most once, before any event but Failed and
//     Terminated;
//   - Running comes at most once, after Launched;
//   - Failed comes at most once, never after Running;
//   - after Exited, Lost or Failed, only Terminated may follow;
//   - Terminated comes at most once, and last.
func CheckOrder(events []exec.Event) error {
	seen := map[exec.EventKind]bool{}
	ended := exec.EventKind("")
	for i, e := range events {
		fail := func(why string) error {
			return fmt.Errorf("event %d, %s: %s", i, e.Kind, why)
		}
		if seen[exec.Terminated] {
			return fail("follows terminated")
		}
		if ended != "" && e.Kind != exec.Terminated {
			return fail("follows " + string(ended))
		}
		switch e.Kind {
		case exec.Launched:
			if seen[exec.Launched] {
				return fail("repeats")
			}
		case exec.Running:
			if seen[exec.Running] {
				return fail("repeats")
			}
			if !seen[exec.Launched] {
				return fail("before launched")
			}
		case exec.Exited, exec.Lost, exec.Interrupted:
			if !seen[exec.Launched] {
				return fail("before launched")
			}
		case exec.Failed:
			if seen[exec.Running] {
				return fail("after running")
			}
		case exec.Terminated:
		default:
			return fail("unknown kind")
		}
		if e.Kind == exec.Exited || e.Kind == exec.Lost || e.Kind == exec.Failed {
			ended = e.Kind
		}
		seen[e.Kind] = true
	}
	return nil
}
