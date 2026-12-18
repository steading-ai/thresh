package workload_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var cfg = workload.Config{RoleARN: "arn:aws:iam::123456789012:role/thresh-job-runner", Bucket: "thresh-example", CacheBucket: "thresh-example-cache"}

// fakeSTS records each AssumeRole and answers a session of the requested
// duration.
type fakeSTS struct {
	mu    sync.Mutex
	calls []workload.Request
	now   func() time.Time
	err   error
	// gate, when set, holds each call after it is recorded until it is
	// closed.
	gate chan struct{}
}

func (f *fakeSTS) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeSTS) AssumeRole(_ context.Context, r workload.Request) (workload.Session, error) {
	f.mu.Lock()
	f.calls = append(f.calls, r)
	f.mu.Unlock()
	if f.gate != nil {
		<-f.gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return workload.Session{}, f.err
	}
	n := len(f.calls)
	return workload.Session{
		AccessKeyID: "ASIA" + strings.Repeat("A", n), SecretAccessKey: "secret", SessionToken: "token",
		Expiration: f.now().Add(r.Duration),
	}, nil
}

var _ = Describe("Workload identity", Label(testsupport.Unit, testsupport.Req(28)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("narrows a session to its job with the golden session policy", func() {
		p, err := workload.Policy(cfg, workload.Job{ID: "01JOBEXAMPLE0000000000000", PipelineID: "01PIPELINEEXAMPLE000000000"})
		Expect(err).NotTo(HaveOccurred())
		var got bytes.Buffer
		Expect(json.Indent(&got, []byte(p), "", "  ")).To(Succeed())
		got.WriteByte('\n')
		want, err := os.ReadFile("testdata/policy.golden.json")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.String()).To(Equal(string(want)))
		Expect(len(p)).To(BeNumerically("<=", workload.MaxPolicy))
	})

	It("keeps the policy under STS's limit for the longest bucket name and job ID", func() {
		long := workload.Config{RoleARN: "arn:aws-us-gov:iam::123456789012:role/r", Bucket: strings.Repeat("b", 63), CacheBucket: strings.Repeat("c", 63)}
		_, err := workload.Policy(long, workload.Job{ID: strings.Repeat("j", 64), PipelineID: strings.Repeat("p", 26)})
		Expect(err).NotTo(HaveOccurred())
	})

	DescribeTable("refuses a configuration that can't issue sessions",
		func(c workload.Config) {
			Expect(c.Validate()).To(MatchError(workload.ErrConfig))
			_, err := workload.Policy(c, workload.Job{ID: "j", PipelineID: "p"})
			Expect(err).To(MatchError(workload.ErrConfig))
		},
		Entry("no role", workload.Config{Bucket: "b"}),
		Entry("a user, not a role", workload.Config{RoleARN: "arn:aws:iam::123456789012:user/u", Bucket: "b"}),
		Entry("no account", workload.Config{RoleARN: "arn:aws:iam:::role/r", Bucket: "b"}),
		Entry("no bucket", workload.Config{RoleARN: cfg.RoleARN, CacheBucket: "c"}),
		Entry("no cache bucket", workload.Config{RoleARN: cfg.RoleARN, Bucket: "b"}),
	)

	DescribeTable("lasts until the job's timeout, at most an hour and at least 15 minutes",
		func(left time.Duration, want time.Duration) {
			now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
			j := workload.Job{ID: "j"}
			if left != 0 {
				j.TimeoutDue = now.Add(left)
			}
			Expect(workload.Duration(now, j)).To(Equal(want))
		},
		Entry("no timeout", time.Duration(0), time.Hour),
		Entry("three hours left", 3*time.Hour, time.Hour),
		Entry("40 minutes and a half second left", 40*time.Minute+500*time.Millisecond, 40*time.Minute),
		Entry("5 minutes left", 5*time.Minute, 15*time.Minute),
		Entry("past its timeout", -time.Minute, 15*time.Minute),
	)

	DescribeTable("tags a session with its build's branch and whether a pull request started it",
		func(branch string, pr bool, want map[string]string) {
			j := workload.Job{ID: "J", PipelineSlug: "web", QueueKey: "deploy", Branch: branch, PullRequest: pr}
			base := map[string]string{"thresh:job": "J", "thresh:pipeline": "web", "thresh:queue": "deploy"}
			for k, v := range want {
				base[k] = v
			}
			Expect(workload.Tags(j)).To(Equal(base))
		},
		Entry("a push to main", "main", false, map[string]string{"thresh:branch": "main", "thresh:pull_request": "false"}),
		Entry("a pull request's branch", "renovate/fedora-44", true, map[string]string{"thresh:branch": "renovate/fedora-44", "thresh:pull_request": "true"}),
		Entry("a pull request whose branch is named main", "main", true, map[string]string{"thresh:branch": "main", "thresh:pull_request": "true"}),
		Entry("a branch with every character a tag allows", "feat/ü-1_2.3:4=5+6@7 8", false,
			map[string]string{"thresh:branch": "feat/ü-1_2.3:4=5+6@7 8", "thresh:pull_request": "false"}),
		Entry("a branch with a character a tag refuses: no branch tag, not a shortened one", "fix#12", false, map[string]string{"thresh:pull_request": "false"}),
		Entry("a branch longer than a tag holds", strings.Repeat("b", 257), false, map[string]string{"thresh:pull_request": "false"}),
		Entry("no branch", "", false, map[string]string{"thresh:pull_request": "false"}),
	)

	It("takes 256 characters, counted as characters, in a tag value and no more", func() {
		Expect(workload.TagValue(strings.Repeat("ü", 256))).To(BeTrue())
		Expect(workload.TagValue(strings.Repeat("ü", 257))).To(BeFalse())
	})

	It("refuses a value over 256 UTF-16 code units, though under 256 characters", func() {
		Expect(workload.TagValue(strings.Repeat("𝒜", 128))).To(BeTrue())
		Expect(workload.TagValue(strings.Repeat("𝒜", 129))).To(BeFalse())
	})

	It("refuses a value with a space at either end, which might be trimmed into another branch's name", func() {
		Expect(workload.TagValue("main ")).To(BeFalse())
		Expect(workload.TagValue(" main")).To(BeFalse())
		Expect(workload.TagValue("a b")).To(BeTrue())
	})

	Describe("IssueFor", func() {
		var (
			now time.Time
			sts *fakeSTS
			iss *workload.Issuer
			job = workload.Job{ID: "01JOB", PipelineID: "01PIPE", PipelineSlug: "web", QueueKey: "deploy"}
		)
		BeforeEach(func() {
			now = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
			sts = &fakeSTS{now: func() time.Time { return now }}
			iss = &workload.Issuer{STS: sts, Config: cfg, Now: func() time.Time { return now }}
		})

		It("assumes the role with the job's policy, tags, session name and duration", func() {
			s, err := iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			Expect(s.Expiration).To(Equal(now.Add(time.Hour)))
			Expect(sts.calls).To(HaveLen(1))
			r := sts.calls[0]
			Expect(r.RoleARN).To(Equal(cfg.RoleARN))
			Expect(r.SessionName).To(Equal("thresh-job-01JOB"))
			Expect(r.Tags).To(Equal(map[string]string{"thresh:job": "01JOB", "thresh:pipeline": "web", "thresh:queue": "deploy", "thresh:pull_request": "false"}))
			Expect(r.Duration).To(Equal(time.Hour))
			policy, err := workload.Policy(cfg, workload.Job{ID: "01JOB", PipelineID: "01PIPE"})
			Expect(err).NotTo(HaveOccurred())
			Expect(r.Policy).To(Equal(policy))
		})

		It("keeps a session until 5 minutes before it expires, then issues another", func() {
			first, err := iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			now = now.Add(54 * time.Minute)
			again, err := iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			Expect(again).To(Equal(first))
			Expect(sts.calls).To(HaveLen(1))
			now = now.Add(time.Minute)
			next, err := iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			Expect(next.AccessKeyID).NotTo(Equal(first.AccessKeyID))
			Expect(sts.calls).To(HaveLen(2))
		})

		It("keeps each job's session apart", func() {
			a, err := iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			b, err := iss.IssueFor(context.Background(), workload.Job{ID: "01OTHER", PipelineID: "01PIPE"})
			Expect(err).NotTo(HaveOccurred())
			Expect(a.AccessKeyID).NotTo(Equal(b.AccessKeyID))
			Expect(sts.calls[1].SessionName).To(Equal("thresh-job-01OTHER"))
		})

		It("makes one AssumeRole call for a job's concurrent requests", func() {
			sts.gate = make(chan struct{})
			var wg sync.WaitGroup
			got := make([]workload.Session, 8)
			for n := range got {
				wg.Go(func() {
					defer GinkgoRecover()
					s, err := iss.IssueFor(context.Background(), job)
					Expect(err).NotTo(HaveOccurred())
					got[n] = s
				})
			}
			Eventually(sts.count).Should(Equal(1))
			Consistently(sts.count, 100*time.Millisecond, 10*time.Millisecond).Should(Equal(1), "the others wait for the first call")
			close(sts.gate)
			wg.Wait()
			for _, s := range got {
				Expect(s).To(Equal(got[0]))
			}
			Expect(sts.count()).To(Equal(1))
		})

		It("keeps no session STS refused", func() {
			sts.err = errors.New("AccessDenied")
			_, err := iss.IssueFor(context.Background(), job)
			Expect(err).To(MatchError(ContainSubstring("AccessDenied")))
			sts.err = nil
			_, err = iss.IssueFor(context.Background(), job)
			Expect(err).NotTo(HaveOccurred())
			Expect(sts.calls).To(HaveLen(2))
		})
	})
})
