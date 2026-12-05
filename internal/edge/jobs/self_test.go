package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	"github.com/steading-ai/thresh/internal/edge/jobs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("What a running job does to itself", Label(testsupport.Unit, testsupport.Req(25)), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		store  *memStore
		router *edge.Router
	)

	client := func(token string) *api.Client {
		return api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
	}
	jobClient := func(envID, jobID string) *api.Client {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return client(t)
	}
	updated := func(_ *api.JobUpdateResponse, resp *api.Response, err error) (*api.Response, error) { return resp, err }
	status := func(resp *api.Response, err error) int {
		GinkgoHelper()
		Expect(err).To(HaveOccurred())
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), err.Error())
		return resp.StatusCode
	}
	finish := func(c *api.Client, jobID, exit string) {
		GinkgoHelper()
		_, err := c.FinishJob(ctx, &api.Job{ID: jobID, ExitStatus: exit, FinishedAt: "2026-12-05T10:00:00Z"}, nil)
		Expect(err).NotTo(HaveOccurred())
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = newMemStore()
		store.seed("env-1", state.EnvBound, "job-1", state.JobRunning)
		store.seed("env-2", state.EnvBound, "job-2", state.JobRunning)
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		jobs.Register(router, jobs.Options{Log: log.Discard(), Jobs: &job.Service{Store: store, Tokens: svc}})
	})

	Describe("job.update", Label(testsupport.Op("job.update")), func() {
		It("sets the timeout from stdin's trailing newline and answers the job's ID", func() {
			out, _, err := jobClient("env-1", "job-1").UpdateJob(ctx, "job-1", map[string]string{"timeout": "3\n"})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.ID).To(Equal("job-1"))
			Expect(store.job("job-1").TimeoutMinutes).To(Equal(3))
		})

		DescribeTable("refuses what it doesn't take with 422, naming it",
			func(attrs map[string]string, why string) {
				resp, err := updated(jobClient("env-1", "job-1").UpdateJob(ctx, "job-1", attrs))
				Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
				Expect(err).To(MatchError(ContainSubstring(why)))
				Expect(store.job("job-1").TimeoutMinutes).To(BeZero())
			},
			Entry("another attribute", map[string]string{"priority": "3"}, `attribute "priority"`),
			Entry("a timeout that isn't a number", map[string]string{"timeout": "soon"}, `timeout "soon"`),
			Entry("a timeout under a minute", map[string]string{"timeout": "0"}, "at least 1"),
			Entry("a timeout past a year, whose deadline would overflow", map[string]string{"timeout": "9000000000000"}, "at most 525600"),
		)

		It("refuses a job that has stopped running", func() {
			store.set("job-1", state.JobFinished)
			code := status(updated(jobClient("env-1", "job-1").UpdateJob(ctx, "job-1", map[string]string{"timeout": "3"})))
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
		})
	})

	Describe("job.promise_failure", Label(testsupport.Op("job.promise_failure"), testsupport.Op("job.finish")), func() {
		It("records the promised status when the job then exits 0, and accepts the same promise again", func() {
			c := jobClient("env-1", "job-1")
			resp, err := c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 42, Reason: "tests failed"})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.StatusCode).To(Equal(http.StatusNoContent))
			_, err = c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 42})
			Expect(err).NotTo(HaveOccurred())
			finish(c, "job-1", "0")
			Expect(store.job("job-1").Finish.ExitStatus).To(Equal("42"))
			finish(c, "job-1", "0")
			_, err = c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 42})
			Expect(err).NotTo(HaveOccurred(), "a retry after the job ended, of the promise it made")
		})

		It("answers 409 for another status, and 422 for a first promise of a job that stopped", func() {
			c := jobClient("env-1", "job-1")
			_, err := c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 42})
			Expect(err).NotTo(HaveOccurred())
			code := status(c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 7}))
			Expect(code).To(Equal(http.StatusConflict))
			store.set("job-2", state.JobFinished)
			code = status(jobClient("env-2", "job-2").PromiseFailure(ctx, "job-2", &api.JobPromiseFailureRequest{ExitStatus: 7}))
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
		})

		It("refuses a status that isn't 1 to 255 with 400, which the agent doesn't retry", func() {
			for _, n := range []int{0, -1, 256} {
				code := status(jobClient("env-1", "job-1").PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: n}))
				Expect(code).To(Equal(http.StatusBadRequest), "%d", n)
			}
			Expect(store.job("job-1").Promise).To(BeNil())
		})

		It("keeps a failure no better than the promise, and records the promise over a soft failure", func() {
			c := jobClient("env-1", "job-1")
			_, err := c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 3})
			Expect(err).NotTo(HaveOccurred())
			store.ctx.Step.SoftFail = &pipeline.SoftFail{ExitStatuses: []pipeline.ExitStatus{{Codes: []int{9}}}}
			finish(c, "job-1", "9")
			Expect(store.job("job-1").Finish.ExitStatus).To(Equal("3"))

			c2 := jobClient("env-2", "job-2")
			_, err = c2.PromiseFailure(ctx, "job-2", &api.JobPromiseFailureRequest{ExitStatus: 3})
			Expect(err).NotTo(HaveOccurred())
			finish(c2, "job-2", "5")
			Expect(store.job("job-2").Finish.ExitStatus).To(Equal("5"))
		})
	})

	It("keeps a failure soft_fail: true allows when it allows the promise too, and keeps a promise through a cancel",
		Label(testsupport.Op("job.promise_failure"), testsupport.Op("job.finish")), func() {
			store.ctx.Step.SoftFail = &pipeline.SoftFail{All: true}
			c := jobClient("env-1", "job-1")
			_, err := c.PromiseFailure(ctx, "job-1", &api.JobPromiseFailureRequest{ExitStatus: 3})
			Expect(err).NotTo(HaveOccurred())
			finish(c, "job-1", "5")
			Expect(store.job("job-1").Finish.ExitStatus).To(Equal("5"), "both are soft failures, so the job's own stands")

			c2 := jobClient("env-2", "job-2")
			_, err = c2.PromiseFailure(ctx, "job-2", &api.JobPromiseFailureRequest{ExitStatus: 3})
			Expect(err).NotTo(HaveOccurred())
			store.set("job-2", state.JobCanceling)
			finish(c2, "job-2", "0")
			Expect(store.job("job-2").Finish.ExitStatus).To(Equal("3"))
		})

	Describe("job.errors.capture", Label(testsupport.Op("job.errors.capture")), func() {
		report := func(key string) *api.JobCapturedError {
			return &api.JobCapturedError{Code: "buildkite.command_failed", Message: "boom", Timestamp: time.Now(), IdempotencyKey: key}
		}

		It("stores a report once for a key sent twice", func() {
			c := jobClient("env-1", "job-1")
			for range 2 {
				resp, err := c.CaptureJobError(ctx, "job-1", report("k1"))
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.StatusCode).To(Equal(http.StatusCreated))
			}
			got, err := (&job.Service{Store: store}).CapturedErrors(ctx, "job-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(HaveExactElements(HaveField("Key", "k1")))
		})

		It("answers 422 once the quota is full, and 400 for a report that isn't one", func() {
			c := jobClient("env-1", "job-1")
			for i := range job.ErrorQuota {
				_, err := c.CaptureJobError(ctx, "job-1", report(fmt.Sprintf("k%d", i)))
				Expect(err).NotTo(HaveOccurred())
			}
			code := status(c.CaptureJobError(ctx, "job-1", report("over")))
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
			code = status(jobClient("env-2", "job-2").CaptureJobError(ctx, "job-2", &api.JobCapturedError{Message: "no code", IdempotencyKey: "x"}))
			Expect(code).To(Equal(http.StatusBadRequest))
		})
	})

	It("answers 403 to a job token for another job, and to an agent whose environment doesn't hold it (R25)",
		Label(testsupport.Op("job.update"), testsupport.Op("job.promise_failure"), testsupport.Op("job.errors.capture")), func() {
			agent, err := svc.IssueAgent(ctx, "env-1")
			Expect(err).NotTo(HaveOccurred())
			for _, c := range []*api.Client{jobClient("env-1", "job-1"), client(agent)} {
				code := status(updated(c.UpdateJob(ctx, "job-2", map[string]string{"timeout": "5"})))
				Expect(code).To(Equal(http.StatusForbidden))
				code = status(c.PromiseFailure(ctx, "job-2", &api.JobPromiseFailureRequest{ExitStatus: 1}))
				Expect(code).To(Equal(http.StatusForbidden))
				code = status(c.CaptureJobError(ctx, "job-2", report2()))
				Expect(code).To(Equal(http.StatusForbidden))
			}
			Expect(store.job("job-2").TimeoutMinutes).To(BeZero())
			Expect(store.job("job-2").Promise).To(BeNil())
			Expect(store.reports["job-2"]).To(BeEmpty())
		})
})

func report2() *api.JobCapturedError {
	return &api.JobCapturedError{Code: "c", Message: "m", Timestamp: time.Now(), IdempotencyKey: "k"}
}
