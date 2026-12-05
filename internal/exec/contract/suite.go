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
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// Scenario is how an environment the suite provisions should behave.
type Scenario int

const (
	// Boots means the environment launches and runs the agent's entry point.
	Boots Scenario = iota
	// StaysBooting means the environment launches and never reaches running.
	StaysBooting
	// FailsToLaunch means the environment can't be started.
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
	// behave as s. For FailsToLaunch it must be a spec the backend accepts
	// and then reports as failed, not one Provision refuses.
	Spec func(b exec.Backend, id string, s Scenario) exec.EnvSpec
	// NewID returns a fresh environment ID; one unique across specs and
	// processes when nil.
	NewID func() string
	// Close releases a backend after its spec, once its environments are
	// terminated. Nothing is done when it is nil.
	Close func(b exec.Backend)
	// Advance moves the backend's clock forward by d. When it is nil the
	// suite waits d of real time.
	Advance func(d time.Duration)
	// Within bounds how long the suite waits for an event; 5 seconds when
	// zero.
	Within time.Duration
	// Settle is how long the suite watches for an event that must not
	// happen; 200 milliseconds when zero.
	Settle time.Duration
	// Labels are added to the suite's container. They must include the
	// backend's test label, such as unit or integration.
	Labels ginkgo.Labels
}

// maxBurst is the largest rate-limit burst the suite exhausts. A backend
// with a larger hint runs the suite with a smaller one configured, and with
// a rate low enough that tokens don't refill as fast as it provisions.
const maxBurst = 20

// Describe declares the contract suite for the backend newBackend builds.
// Each spec builds a fresh backend whose events go to a Recorder.
func Describe(name string, newBackend func(exec.Sink) exec.Backend, opts Options) bool {
	if !slices.ContainsFunc(opts.Labels, isTestLabel) {
		panic("contract.Describe: Options.Labels names no test label")
	}
	within, settle := opts.Within, opts.Settle
	if within == 0 {
		within = 5 * time.Second
	}
	if settle == 0 {
		settle = 200 * time.Millisecond
	}
	newID := opts.NewID
	if newID == nil {
		newID = envID
	}
	labels := append(ginkgo.Labels{testsupport.Req(4), testsupport.Req(5), testsupport.Req(19)}, opts.Labels...)

	return ginkgo.Describe("Execution contract: "+name, labels, func() {
		var (
			b   exec.Backend
			rec *Recorder
			ctx context.Context
		)
		kinds := func(id string) func() []exec.EventKind {
			return func() []exec.EventKind { return rec.Kinds(id) }
		}
		ginkgo.BeforeEach(func() {
			ctx = context.Background()
			rec = &Recorder{}
			b = newBackend(rec)
			if opts.Close != nil {
				backend := b
				ginkgo.DeferCleanup(func() { opts.Close(backend) })
			}
		})
		// track terminates an environment after the spec and waits until
		// the backend reports it gone.
		track := func(id string) {
			backend, r := b, rec
			ginkgo.DeferCleanup(func() {
				gomega.Expect(backend.Terminate(context.Background(), id)).To(gomega.Succeed())
				if len(r.For(id)) > 0 {
					gomega.Eventually(func() []exec.EventKind { return r.Kinds(id) }).WithTimeout(within).
						Should(gomega.ContainElement(exec.Terminated), "environment %s", id)
				}
			})
		}
		// provision starts an environment the spec terminates afterwards.
		provision := func(s Scenario) (exec.EnvSpec, exec.Handle) {
			ginkgo.GinkgoHelper()
			spec := opts.Spec(b, newID(), s)
			h, err := b.Provision(ctx, spec)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			track(spec.ID)
			return spec, h
		}
		legal := func(id string) {
			ginkgo.GinkgoHelper()
			gomega.Expect(CheckOrder(rec.For(id))).To(gomega.Succeed())
		}
		// quiet asserts that an environment gets no event of the kinds
		// given, or none at all when none are given, for the settle time.
		quiet := func(id string, ks ...exec.EventKind) {
			ginkgo.GinkgoHelper()
			gomega.Consistently(func() []exec.EventKind {
				var out []exec.EventKind
				for _, k := range rec.Kinds(id) {
					if len(ks) == 0 || slices.Contains(ks, k) {
						out = append(out, k)
					}
				}
				return out
			}).WithTimeout(settle).Should(gomega.BeEmpty())
		}

		ginkgo.It("reports a booting environment as launched, then running", func() {
			spec, h := provision(Boots)
			gomega.Expect(h.EnvID).To(gomega.Equal(spec.ID))
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElements(exec.Launched, exec.Running))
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
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			gomega.Consistently(func() exec.EventKind {
				ks := rec.Kinds(spec.ID)
				return ks[len(ks)-1]
			}).WithTimeout(settle).Should(gomega.Equal(exec.Terminated))
			legal(spec.ID)
		})

		ginkgo.It("terminates an environment while it boots, and never reports it running", func() {
			spec, _ := provision(StaysBooting)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Launched))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			quiet(spec.ID, exec.Running)
			legal(spec.ID)
		})

		ginkgo.It("succeeds terminating an unknown or terminated environment, reporting nothing more", func() {
			unknown := newID()
			gomega.Expect(b.Terminate(ctx, unknown)).To(gomega.Succeed())
			spec, _ := provision(Boots)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Consistently(func() int { return rec.Count(spec.ID, exec.Terminated) }).WithTimeout(settle).Should(gomega.Equal(1))
			quiet(unknown)
			quiet(spec.ID, exec.Failed, exec.Lost)
			legal(spec.ID)
		})

		ginkgo.It("answers a repeat Provision after Terminate with the same handle, starting nothing", func() {
			spec, h := provision(Boots)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			again, err := b.Provision(ctx, spec)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(again.EnvID).To(gomega.Equal(h.EnvID))
			gomega.Consistently(func() int { return rec.Count(spec.ID, exec.Launched) }).WithTimeout(settle).Should(gomega.Equal(1))
			legal(spec.ID)
		})

		ginkgo.It("reports an environment that can't start as failed, with a reason", func() {
			spec, _ := provision(FailsToLaunch)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Failed))
			for _, e := range rec.For(spec.ID) {
				if e.Kind == exec.Failed {
					gomega.Expect(e.Reason).NotTo(gomega.BeEmpty())
				}
			}
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			quiet(spec.ID, exec.Running)
			legal(spec.ID)
		})

		ginkgo.It("answers Describe for a terminated environment with ErrUnknown", func() {
			spec, _ := provision(Boots)
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Running))
			gomega.Expect(b.Terminate(ctx, spec.ID)).To(gomega.Succeed())
			gomega.Eventually(kinds(spec.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Terminated))
			gomega.Eventually(func() error {
				_, err := b.Describe(ctx, spec.ID)
				return err
			}).WithTimeout(within).Should(gomega.MatchError(exec.ErrUnknown))
		})

		ginkgo.It("answers Describe for an unknown environment with ErrUnknown", func() {
			_, err := b.Describe(ctx, newID())
			gomega.Expect(err).To(gomega.MatchError(exec.ErrUnknown))
		})

		ginkgo.It("refuses provisioning beyond its rate-limit hint until a token refills", func() {
			l := b.Limits()
			gomega.Expect(l.Rate).To(gomega.BeNumerically(">", 0))
			gomega.Expect(l.Burst).To(gomega.BeNumerically(">=", 1))
			gomega.Expect(l.Burst).To(gomega.BeNumerically("<=", maxBurst), "configure the backend with a burst of at most %d for the suite", maxBurst)

			// Tokens refill while environments start, so keep provisioning
			// until one is refused, within twice the burst.
			var first exec.EnvSpec
			var over exec.EnvSpec
			var capErr *exec.CapacityError
			for i := range 2*l.Burst + 1 {
				spec := opts.Spec(b, newID(), Boots)
				if i == 0 {
					first = spec
				}
				_, err := b.Provision(ctx, spec)
				if errors.As(err, &capErr) {
					over = spec
					break
				}
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				track(spec.ID)
			}
			gomega.Expect(capErr).NotTo(gomega.BeNil(), "Provision was never refused within %d calls", 2*l.Burst+1)
			gomega.Expect(capErr.Retryable).To(gomega.BeTrue())
			gomega.Expect(capErr.RetryAfter).To(gomega.BeNumerically(">", 0))
			gomega.Expect(capErr.RetryAfter).To(gomega.BeNumerically("<=", time.Duration(float64(time.Second)/l.Rate)+10*time.Millisecond))
			_, err := b.Describe(ctx, over.ID)
			gomega.Expect(err).To(gomega.MatchError(exec.ErrUnknown))
			quiet(over.ID)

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
			track(over.ID)
			gomega.Eventually(kinds(over.ID)).WithTimeout(within).Should(gomega.ContainElement(exec.Launched))
		})
	})
}

// isTestLabel reports whether l is one of the test labels every spec
// carries (internal/testsupport).
func isTestLabel(l string) bool {
	switch l {
	case testsupport.Unit, testsupport.Integration, testsupport.E2E, testsupport.Load, testsupport.Acceptance:
		return true
	}
	return false
}

// envID returns an ID no other spec uses, so a backend whose environments
// outlive a spec, such as containers, never sees one twice.
func envID() string {
	return fmt.Sprintf("env-%d-%d-%d", time.Now().UnixNano(), ginkgo.GinkgoParallelProcess(), idSeq.Add(1))
}

var idSeq atomic.Int64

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
//   - Launched comes at most once;
//   - Running and Interrupted come only after Launched, Running at most
//     once;
//   - Exited and Lost may come before Launched, as when an environment
//     ends before the backend has named it;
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
		case exec.Exited, exec.Lost:
		case exec.Interrupted:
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
