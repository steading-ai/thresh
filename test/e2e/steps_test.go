package e2e_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// stepsPipeline changes its own step's label by key and reads it back.
const stepsPipeline = `steps:
  - key: build-step
    label: Build
    command: |
      set -eu
      buildkite-agent step update label "new" --step build-step
      echo "label=$(buildkite-agent step get label --step build-step)"
`

// cancelPipeline has one job cancel its build once its sibling is running.
// The sibling's agent reads canceling from job.state and signals the
// command, which says so, so a sibling ended by the termination grace
// instead never prints it.
const cancelPipeline = `steps:
  - key: sibling
    label: sibling
    command: |
      trap 'echo saw-cancel; exit 0' TERM
      sleep 600 &
      wait
  - label: canceler
    command: |
      set -eu
      until [ "$(buildkite-agent step get state --step sibling)" = running ]; do sleep 1; done
      buildkite-agent build cancel
      sleep 600
`

var _ = Describe("Steps", Label(testsupport.E2E, testsupport.Req(25)), func() {
	It("changes a step's label with step update and reads it with step get",
		Label(testsupport.Op("step.update"), testsupport.Op("step.export")),
		func(ctx SpecContext) {
			u := newSubmitter(ctx)
			got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{
				PipelineSlug: "hello", Message: "steps_test.go", PipelineYaml: stepsPipeline,
			})
			Expect(err).NotTo(HaveOccurred())
			build := got.GetBuild().GetBuildId()
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			j, _ := u.graphJob(ctx, build, "new", threshv1.JobState_JOB_STATE_FINISHED)
			Expect(string(output(ctx, j.GetJobId()))).To(ContainSubstring("label=new\n"))
		}, SpecTimeout(10*time.Minute))

	It("cancels its build with build cancel, which its running sibling sees",
		Label(testsupport.Req(22), testsupport.Op("build.cancel"), testsupport.Op("step.export")),
		func(ctx SpecContext) {
			u := newSubmitter(ctx)
			got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{
				PipelineSlug: "hello", Message: "steps_test.go", PipelineYaml: cancelPipeline,
			})
			Expect(err).NotTo(HaveOccurred())
			build := got.GetBuild().GetBuildId()
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_CANCELED)
			sibling, _ := u.graphJob(ctx, build, "sibling", threshv1.JobState_JOB_STATE_CANCELED)
			Expect(string(output(ctx, sibling.GetJobId()))).To(ContainSubstring("saw-cancel"))
		}, SpecTimeout(10*time.Minute))
})
