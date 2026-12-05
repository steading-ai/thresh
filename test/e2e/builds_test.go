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

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// submitter is a native API client with a submit token, which reads too.
type submitter struct {
	builds    threshv1connect.BuildServiceClient
	jobs      threshv1connect.JobServiceClient
	logs      threshv1connect.LogServiceClient
	reports   threshv1connect.ReportServiceClient
	artifacts threshv1connect.ArtifactServiceClient
	bearer    string
}

func newSubmitter(ctx SpecContext) *submitter {
	GinkgoHelper()
	bearer := strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "submit", "-description", "builds_test.go"))
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway))
	return &submitter{
		builds: threshv1connect.NewBuildServiceClient(c), jobs: threshv1connect.NewJobServiceClient(c),
		logs: threshv1connect.NewLogServiceClient(c), reports: threshv1connect.NewReportServiceClient(c),
		artifacts: threshv1connect.NewArtifactServiceClient(c), bearer: bearer,
	}
}

func (u *submitter) as(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+u.bearer)
	return ctx
}

// graphJob waits until GetBuildGraph shows the job of the step labelled
// label in state, and returns it with the graph's edges.
func (u *submitter) graphJob(ctx SpecContext, build, label string, want threshv1.JobState) (*threshv1.Job, []*threshv1.JobEdge) {
	GinkgoHelper()
	var (
		job   *threshv1.Job
		edges []*threshv1.JobEdge
	)
	Eventually(ctx, func(g Gomega) {
		got, err := u.builds.GetBuildGraph(u.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
		g.Expect(err).NotTo(HaveOccurred())
		job = nil
		for _, j := range got.GetJobs() {
			if j.GetLabel() == label {
				job = j
			}
		}
		g.Expect(job).NotTo(BeNil())
		g.Expect(job.GetState()).To(Equal(want))
		edges = got.GetEdges()
	}).WithTimeout(3 * time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
	return job, edges
}

// buildState waits for build to reach want through GetBuild.
func (u *submitter) buildState(ctx SpecContext, build string, want threshv1.BuildState) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		got, err := u.builds.GetBuild(u.as(ctx), &threshv1.GetBuildRequest{BuildId: build})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.GetBuild().GetState()).To(Equal(want))
	}).WithTimeout(3 * time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
}

var _ = Describe("Running a build through the native API", Label(testsupport.E2E), func() {
	It("submits a build with a wait and a block, shows the block step blocked in the graph, unblocks it, and the build passes", Label(testsupport.Req(30)), func(ctx SpecContext) {
		u := newSubmitter(ctx)
		got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{
			PipelineSlug: "hello", Message: "builds_test.go",
			PipelineYaml: "steps:\n  - label: build\n    command: echo built\n  - wait\n  - block: Release\n    key: release\n    fields:\n      - {text: Version, key: version}\n",
		})
		Expect(err).NotTo(HaveOccurred())
		build := got.GetBuild().GetBuildId()
		Expect(got.GetBuild().GetPipelineSlug()).To(Equal("hello"))

		built, _ := u.graphJob(ctx, build, "build", threshv1.JobState_JOB_STATE_FINISHED)
		Expect(built.GetExitStatus()).To(Equal(int32(0)))
		release, edges := u.graphJob(ctx, build, "Release", threshv1.JobState_JOB_STATE_BLOCKED)
		Expect(release.GetType()).To(Equal(threshv1.JobType_JOB_TYPE_BLOCK))
		Expect(release.GetWaitReason()).To(Equal("waiting to be unblocked"))
		Expect(edges).To(ContainElement(And(HaveField("FromJobId", built.GetJobId()), HaveField("ToJobId", release.GetJobId()))), "the block step waits for the build step, through the wait")
		u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_BLOCKED)

		_, err = u.builds.UnblockJob(u.as(ctx), &threshv1.UnblockJobRequest{JobId: release.GetJobId(), Fields: map[string]string{}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument), "the step's version field is required")
		unblocked, err := u.builds.UnblockJob(u.as(ctx), &threshv1.UnblockJobRequest{JobId: release.GetJobId(), Fields: map[string]string{"version": "v1"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(unblocked.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_UNBLOCKED))
		u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
	}, SpecTimeout(8*time.Minute))

	It("cancels a running build, which its agent sees through job.state and stops the job's command", Label(testsupport.Req(22), testsupport.Op("job.state")), func(ctx SpecContext) {
		u := newSubmitter(ctx)
		got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{
			PipelineSlug: "hello", Message: "builds_test.go",
			PipelineYaml: "steps:\n  - label: forever\n    command: \"trap 'echo got TERM; exit 3' TERM; echo started; while true; do sleep 1; done\"\n",
		})
		Expect(err).NotTo(HaveOccurred())
		build := got.GetBuild().GetBuildId()
		job, _ := u.graphJob(ctx, build, "forever", threshv1.JobState_JOB_STATE_RUNNING)
		Eventually(ctx, func(g Gomega) {
			l, err := u.logs.GetLog(u.as(ctx), &threshv1.GetLogRequest{JobId: job.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(string(l.GetContent())).To(ContainSubstring("started"))
		}).WithTimeout(time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())

		canceled, err := u.builds.CancelBuild(u.as(ctx), &threshv1.CancelBuildRequest{BuildId: build})
		Expect(err).NotTo(HaveOccurred())
		Expect(canceled.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_CANCELING))

		Eventually(ctx, func(g Gomega) {
			j, err := u.jobs.GetJob(u.as(ctx), &threshv1.GetJobRequest{JobId: job.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_CANCELED))
		}).WithTimeout(2 * time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
		Eventually(ctx, func(g Gomega) {
			l, err := u.logs.GetLog(u.as(ctx), &threshv1.GetLogRequest{JobId: job.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(string(l.GetContent())).To(ContainSubstring("got TERM"), "the agent signalled the command, which it does only on a canceling job.state")
		}).WithTimeout(time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
		u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_CANCELED)
	}, SpecTimeout(8*time.Minute))
})
