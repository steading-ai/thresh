package ec2_test

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the EC2 backend", Label(testsupport.Unit, testsupport.Req(4), testsupport.Req(5)), func() {
	var (
		f   *fakeEC2
		b   *ec2.Backend
		rec *contract.Recorder
		ctx context.Context
	)
	BeforeEach(func() {
		ctx = context.Background()
		f = newFakeEC2()
		rec = &contract.Recorder{}
		b = f.attach(ec2.New(ec2.Config{API: f, Limits: exec.Limits{Rate: 100, Burst: 100}}, rec))
		DeferCleanup(f.close)
	})

	It("launches one Spot instance of the queue's arch and size, and lets only it read the token", func() {
		s := spec("env-1", imageBoots)
		h, err := b.Provision(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		Expect(h.Ref).To(HavePrefix("i-"))
		Expect(f.launches).To(HaveLen(1))
		l := f.launches[0]
		Expect(l).To(Equal(ec2.Launch{
			EnvID: "env-1", JobID: "job-env-1", Queue: "default", Credential: s.BootstrapCredential,
			Endpoint: "https://ci.example.com", Arch: "arm64", Image: imageBoots,
			Types: []string{"c7g.large", "m7g.large", "c7g.xlarge", "m7g.xlarge"}, DiskGiB: 50,
		}))
		Expect(f.bound).To(Equal(map[string]string{s.BootstrapCredential: h.Ref}))
		Expect(rec.For("env-1")).To(ContainElement(And(
			HaveField("Kind", exec.Launched), HaveField("Ref", h.Ref),
		)))
	})

	It("refuses for now, retryably, a fleet that found no capacity, and starts nothing", func() {
		_, err := b.Provision(ctx, spec("env-1", imageNoCapacity))
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeTrue())
		Expect(capErr.RetryAfter).To(Equal(ec2.CapacityRetry))
		Expect(capErr.Reason).To(ContainSubstring("InsufficientInstanceCapacity"))
		Expect(rec.For("env-1")).To(BeEmpty())
	})

	It("refuses for now, retryably, a fleet some of whose pools lacked capacity, whatever the others said", func() {
		_, err := b.Provision(ctx, spec("env-1", imagePartial))
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeTrue())
		Expect(capErr.Reason).To(ContainSubstring("Unsupported"))
		Expect(rec.For("env-1")).To(BeEmpty())
	})

	It("refuses for now, retryably, a queue naming the newest image before one is built", func() {
		_, err := b.Provision(ctx, spec("env-1", imageUnbuilt))
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeTrue())
		Expect(capErr.Reason).To(ContainSubstring("no environment image"))
		Expect(rec.For("env-1")).To(BeEmpty())
	})

	It("refuses for now, retryably, a request EC2 throttled", func() {
		f.launchErr = &ec2.ThrottledError{Err: errors.New("RequestLimitExceeded")}
		_, err := b.Provision(ctx, spec("env-1", imageBoots))
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeTrue())
	})

	It("refuses outright a template no instance type fits", func() {
		s := spec("env-1", imageBoots)
		s.Template.Resources.MemoryMiB = 64 * 1024
		_, err := b.Provision(ctx, s)
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeFalse())
		Expect(f.launches).To(BeEmpty())
	})

	It("leaves an instance it couldn't yet let read its token for a repeated Provision to bind", func() {
		s := spec("env-1", imageBoots)
		f.bindErr = errors.New("AccessDenied")
		_, err := b.Provision(ctx, s)
		Expect(err).To(MatchError(ContainSubstring("AccessDenied")))
		Expect(f.bound).To(BeEmpty())
		f.mu.Lock()
		f.bindErr = nil
		f.mu.Unlock()
		h, err := b.Provision(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		Expect(f.launches).To(HaveLen(1), "the instance the first launched")
		Expect(f.bound).To(Equal(map[string]string{s.BootstrapCredential: h.Ref}))
		Consistently(func() []exec.EventKind { return rec.Kinds("env-1") }, "100ms").ShouldNot(ContainElement(exec.Terminated))
	})

	It("passes the attempt to the fleet, and launches no second instance for a later attempt of an environment that already has one", Label(testsupport.Req(19), testsupport.Req(20)), func() {
		s := spec("env-1", imageBoots)
		s.Attempt = 2
		first, err := b.Provision(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		Expect(f.launches).To(HaveLen(1))
		Expect(f.launches[0].Attempt).To(Equal(2))
		s.Attempt = 3
		again, err := b.Provision(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.Ref).To(Equal(first.Ref))
		Expect(f.launches).To(HaveLen(1), "found by its environment's tag, whatever the attempt")
	})

	It("refuses for now, retryably, a binding EC2 throttled", func() {
		f.bindErr = &ec2.ThrottledError{Err: errors.New("ThrottlingException")}
		_, err := b.Provision(ctx, spec("env-1", imageBoots))
		var capErr *exec.CapacityError
		Expect(errors.As(err, &capErr)).To(BeTrue(), "%v", err)
		Expect(capErr.Retryable).To(BeTrue())
	})

	It("reports a Spot interruption warning with the time EC2 will reclaim the instance", func() {
		h, err := b.Provision(ctx, spec("env-1", imageBoots))
		Expect(err).NotTo(HaveOccurred())
		at := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
		Expect(b.Observe(ctx, ec2.Notice{InstanceID: h.Ref, Interruption: true, At: at})).To(Succeed())
		Expect(rec.For("env-1")).To(ContainElement(And(
			HaveField("Kind", exec.Interrupted), HaveField("NoticeAt", at.Add(2*time.Minute)),
		)))
	})

	It("reports an instance that ended itself as exited, then terminated", func() {
		h, err := b.Provision(ctx, spec("env-1", imageBoots))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() []exec.EventKind { return rec.Kinds("env-1") }).Should(ContainElement(exec.Running))
		Expect(b.Observe(ctx, ec2.Notice{InstanceID: h.Ref, State: "shutting-down", At: time.Now()})).To(Succeed())
		Expect(b.Observe(ctx, ec2.Notice{InstanceID: h.Ref, State: "terminated", At: time.Now()})).To(Succeed())
		Expect(rec.Kinds("env-1")).To(Equal([]exec.EventKind{exec.Launched, exec.Running, exec.Exited, exec.Terminated}))
		Expect(contract.CheckOrder(rec.For("env-1"))).To(Succeed())
	})

	It("drops a notice about an instance Thresh didn't launch", func() {
		f.instances["i-foreign"] = ec2.Instance{ID: "i-foreign", State: "running"}
		Expect(b.Observe(ctx, ec2.Notice{InstanceID: "i-foreign", State: "running", At: time.Now()})).To(Succeed())
		Expect(rec.All()).To(BeEmpty())
	})

	It("fails a notice about an instance EC2 doesn't describe yet, so it is delivered again", func() {
		Expect(b.Observe(ctx, ec2.Notice{InstanceID: "i-unknown", State: "running", At: time.Now()})).To(MatchError(ContainSubstring("isn't described yet")))
		Expect(rec.All()).To(BeEmpty())
	})

	It("fails a notice whose event it couldn't record, so it is delivered again", func() {
		h, err := b.Provision(ctx, spec("env-1", imageBoots))
		Expect(err).NotTo(HaveOccurred())
		var reported []exec.EventKind
		r := ec2.New(ec2.Config{API: f, Limits: exec.Limits{Rate: 1, Burst: 1}, Report: func(_ context.Context, ev exec.Event) error {
			reported = append(reported, ev.Kind)
			if ev.Kind == exec.Terminated {
				return errors.New("throttled")
			}
			return nil
		}}, rec)
		Expect(r.Observe(ctx, ec2.Notice{InstanceID: h.Ref, State: "terminated", At: time.Now()})).To(MatchError(ContainSubstring("throttled")))
		Expect(reported).To(Equal([]exec.EventKind{exec.Exited, exec.Terminated}))
	})
})

var _ = Describe("choosing instance types and disk", Label(testsupport.Unit, testsupport.Req(4)), func() {
	DescribeTable("offers the types of the arch that fit, up to twice the smallest's vCPUs",
		func(r exec.Resources, want []string) {
			got, err := ec2.Types(r)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(want))
		},
		Entry("a small arm64 job", exec.Resources{MilliCPU: 1000, MemoryMiB: 2048, Arch: "arm64"},
			[]string{"c7g.large", "m7g.large", "c7g.xlarge", "m7g.xlarge"}),
		Entry("an arm64 job needing memory", exec.Resources{MilliCPU: 2000, MemoryMiB: 8192, Arch: "arm64"},
			[]string{"m7g.large", "c7g.xlarge", "m7g.xlarge"}),
		Entry("a large amd64 job", exec.Resources{MilliCPU: 6000, MemoryMiB: 12 * 1024, Arch: "amd64"},
			[]string{"c7i.2xlarge"}),
		Entry("a small amd64 job", exec.Resources{MilliCPU: 2000, MemoryMiB: 4096, Arch: "amd64"},
			[]string{"c7i.large", "c7i.xlarge", "m7i.xlarge"}),
	)

	It("refuses an arch it has no types for", func() {
		_, err := ec2.Types(exec.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "riscv64"})
		Expect(err).To(HaveOccurred())
	})

	It("sizes the root volume in whole GiB, never below the image's own", func() {
		Expect(ec2.DiskGiB(0)).To(Equal(ec2.MinDiskGiB))
		Expect(ec2.DiskGiB(80 * 1024)).To(Equal(80))
		Expect(ec2.DiskGiB(80*1024 + 1)).To(Equal(81))
	})
})
