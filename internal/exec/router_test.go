package exec_test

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

// recording is a backend that records the environments it terminates.
type recording struct {
	exec.Backend
	terminated []string
}

func (b *recording) Terminate(ctx context.Context, id string) error {
	b.terminated = append(b.terminated, id)
	return b.Backend.Terminate(ctx, id)
}

// unreachable is a backend that can't be asked about any environment.
type unreachable struct{ exec.Backend }

func (unreachable) Describe(context.Context, string) (exec.Handle, error) {
	return exec.Handle{}, errors.New("unreachable")
}

var _ = Describe("Router", Label(testsupport.Unit, testsupport.Req(4)), func() {
	var (
		local, synth *fake.Backend
		r            exec.Router
		located      map[string]string
		rec          *contract.Recorder
	)

	BeforeEach(func() {
		rec = &contract.Recorder{}
		local = fake.New(rec, fake.Options{})
		synth = fake.New(rec, fake.Options{})
		DeferCleanup(local.Close)
		DeferCleanup(synth.Close)
		located = map[string]string{"b": "synthetic"}
		r = exec.Router{Default: local, Named: map[string]exec.Backend{"synthetic": synth}, Locate: func(_ context.Context, id string) (string, error) {
			if id == "broken" {
				return "", errors.New("throttled")
			}
			return located[id], nil
		}}
	})

	spec := func(id, backend string) exec.EnvSpec {
		return exec.EnvSpec{ID: id, JobID: "j-" + id, Queue: "q", Template: exec.Template{Backend: backend}, Endpoint: "http://edge/v3"}
	}

	It("provisions on the backend the template names, the default for none", func(ctx context.Context) {
		_, err := r.Provision(ctx, spec("a", ""))
		Expect(err).NotTo(HaveOccurred())
		_, err = r.Provision(ctx, spec("b", "synthetic"))
		Expect(err).NotTo(HaveOccurred())
		Expect(local.Live()).To(ConsistOf("a"))
		Expect(synth.Live()).To(ConsistOf("b"))
	})

	It("refuses for good a backend name the deployment doesn't run", func(ctx context.Context) {
		_, err := r.Provision(ctx, spec("c", "ec2"))
		var capacityErr *exec.CapacityError
		Expect(errors.As(err, &capacityErr)).To(BeTrue())
		Expect(capacityErr.Retryable).To(BeFalse())
		Expect(capacityErr.Reason).To(ContainSubstring(`no backend named "ec2"`))
	})

	It("terminates a named backend's environment there alone, and the default's on the default while a named backend can't be reached", func(ctx context.Context) {
		_, err := r.Provision(ctx, spec("b", "synthetic"))
		Expect(err).NotTo(HaveOccurred())
		d := &recording{Backend: local}
		r.Default = d
		Expect(r.Terminate(ctx, "b")).To(Succeed())
		Expect(d.terminated).To(BeEmpty(), "the default never hears of it")

		r.Named["synthetic"] = unreachable{Backend: synth}
		Expect(r.Terminate(ctx, "other")).To(Succeed())
		Expect(d.terminated).To(ConsistOf("other"))
		_, err = r.Describe(ctx, "other")
		Expect(err).To(MatchError(exec.ErrUnknown), "the default answers")
		_, err = r.Describe(ctx, "b")
		Expect(err).To(MatchError("unreachable"), "only the named backend's own environments wait for it")
	})

	It("fails while it can't tell which backend runs an environment", func(ctx context.Context) {
		Expect(r.Terminate(ctx, "broken")).To(MatchError("throttled"))
		_, err := r.Describe(ctx, "broken")
		Expect(err).To(MatchError("throttled"))
	})

	It("terminates and describes an environment on whichever backend runs it", func(ctx context.Context) {
		_, err := r.Provision(ctx, spec("b", "synthetic"))
		Expect(err).NotTo(HaveOccurred())
		h, err := r.Describe(ctx, "b")
		Expect(err).NotTo(HaveOccurred())
		Expect(h.EnvID).To(Equal("b"))
		Expect(r.Terminate(ctx, "b")).To(Succeed())
		Eventually(synth.Live).WithTimeout(time.Second).Should(BeEmpty())
		Expect(r.Terminate(ctx, "never")).To(Succeed())
		_, err = r.Describe(ctx, "never")
		Expect(err).To(MatchError(exec.ErrUnknown))
	})
})
