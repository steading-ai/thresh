package e2e_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// extendPipeline outlives its one-minute timeout by extending it to
// ten. The suite's minute is timeoutMinute, so the sleep outlasts one
// minute and not ten.
const extendPipeline = `steps:
  - label: extend
    timeout_in_minutes: 1
    command: |
      set -eu
      echo 10 | buildkite-agent job update timeout
      sleep 60
`

// promisePipeline promises a failure, then a different one, which is
// refused, and exits 0.
const promisePipeline = `steps:
  - label: promise
    command: |
      buildkite-agent job promise-failure 42 --reason "tests failed"
      if buildkite-agent job promise-failure 7 2>&1; then echo second-accepted; else echo second-refused; fi
      exit 0
`

var _ = Describe("What a job does to itself", Label(testsupport.E2E, testsupport.Req(7)), func() {
	run := func(ctx SpecContext, yaml string) (*submitter, string) {
		u := newSubmitter(ctx)
		got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Message: "jobs_self_test.go", PipelineYaml: yaml})
		Expect(err).NotTo(HaveOccurred())
		return u, got.GetBuild().GetBuildId()
	}

	It("passes past its first timeout once job update extends it", Label(testsupport.Op("job.update")), func(ctx SpecContext) {
		u, build := run(ctx, extendPipeline)
		j, _ := u.graphJob(ctx, build, "extend", threshv1.JobState_JOB_STATE_FINISHED)
		Expect(j.GetExitStatus()).To(BeZero())
		u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
	}, SpecTimeout(10*time.Minute))

	It("records a promised failure over a later exit 0, and refuses a different promise", Label(testsupport.Req(2), testsupport.Op("job.promise_failure")), func(ctx SpecContext) {
		u, build := run(ctx, promisePipeline)
		j, _ := u.graphJob(ctx, build, "promise", threshv1.JobState_JOB_STATE_FINISHED)
		Expect(j.GetExitStatus()).To(BeEquivalentTo(42))
		u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_FAILED)
		log := string(output(ctx, j.GetJobId()))
		Expect(log).To(ContainSubstring("second-refused"))
		Expect(log).To(ContainSubstring("a different promised exit status has already been declared"), "the agent's report of a 409")
	}, SpecTimeout(10*time.Minute))
})
