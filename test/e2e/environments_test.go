package e2e_test

import (
	"context"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/testing/protocmp"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Terminating an environment through the native API", Label(testsupport.E2E, testsupport.Req(1), testsupport.Req(22), testsupport.Req(31)), func() {
	It("drains and terminates a long job's environment, losing the job its agent was running", func(ctx SpecContext) {
		bearer := strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "operate", "-description", "environments_test.go"))
		as := func(ctx context.Context) context.Context {
			ctx, info := connect.NewClientContext(ctx)
			info.RequestHeader().Set("Authorization", "Bearer "+bearer)
			return ctx
		}
		c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway))
		operator, jobs := threshv1connect.NewOperatorServiceClient(c), threshv1connect.NewJobServiceClient(c)

		job := running(ctx, start(ctx, "hello", "terminate.yml"), 0)
		j, err := jobs.GetJob(as(ctx), &threshv1.GetJobRequest{JobId: job})
		Expect(err).NotTo(HaveOccurred())
		envID := j.GetJob().GetEnvironmentId()
		Expect(envID).NotTo(BeEmpty())
		bound, err := operator.GetEnvironment(as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: envID})
		Expect(err).NotTo(HaveOccurred())
		Expect(bound.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND))
		Expect(bound.GetEnvironment().GetJobId()).To(Equal(job))
		Expect(bound.GetEnvironment().GetAgentId()).NotTo(BeEmpty())

		By("terminating it, which answers it draining, alike when repeated")
		req := &threshv1.TerminateEnvironmentRequest{EnvironmentId: envID, RequestId: ids.ULID(time.Now())}
		first, err := operator.TerminateEnvironment(as(ctx), req)
		Expect(err).NotTo(HaveOccurred())
		Expect(first.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_DRAINING))
		again, err := operator.TerminateEnvironment(as(ctx), req)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(BeComparableTo(first, protocmp.Transform()))

		By("seeing it terminated and its job lost")
		// The reactor tears a draining environment down at once, so a later
		// read may already find it terminated: draining is the answer above.
		Eventually(ctx, func(g Gomega) {
			got, err := operator.GetEnvironment(as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: envID})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED))
			g.Expect(got.GetEnvironment().GetEndedAt()).NotTo(BeNil())
			j, err := jobs.GetJob(as(ctx), &threshv1.GetJobRequest{JobId: job})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_LOST))
		}).WithTimeout(2 * time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
		Eventually(ctx, func() []string { return environments(ctx, "thresh.job_id", job) }).
			WithTimeout(time.Minute).WithPolling(time.Second).Should(BeEmpty(), "its container is gone")
	}, SpecTimeout(5*time.Minute))
})
