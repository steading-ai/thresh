package e2e_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// annotationsPipeline annotates, waits at a block step while the spec reads
// the annotation, then removes it, and removes one that never existed.
const annotationsPipeline = `steps:
  - label: annotate
    command: |
      buildkite-agent annotate "hello" --context c1
      buildkite-agent annotate " world" --context c1 --append
  - wait
  - block: Check
    key: check
  - label: remove
    command: |
      buildkite-agent annotation remove --context c1
      buildkite-agent annotation remove --context never-made
`

var _ = Describe("Annotations", Label(testsupport.E2E, testsupport.Req(7)), func() {
	It("stores what annotate and an append write, and removes it, a remove of nothing succeeding too",
		Label(testsupport.Op("annotations.create"), testsupport.Op("annotations.remove")),
		func(ctx SpecContext) {
			u := newSubmitter(ctx)
			got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{
				PipelineSlug: "hello", Message: "annotations_test.go", PipelineYaml: annotationsPipeline,
			})
			Expect(err).NotTo(HaveOccurred())
			build := got.GetBuild().GetBuildId()

			annotated, _ := u.graphJob(ctx, build, "annotate", threshv1.JobState_JOB_STATE_FINISHED)
			Expect(annotated.GetExitStatus()).To(Equal(int32(0)))
			check, _ := u.graphJob(ctx, build, "Check", threshv1.JobState_JOB_STATE_BLOCKED)
			list, err := u.reports.ListAnnotations(u.as(ctx), &threshv1.ListAnnotationsRequest{BuildId: build})
			Expect(err).NotTo(HaveOccurred())
			Expect(list.GetAnnotations()).To(HaveExactElements(And(
				HaveField("Context", "c1"), HaveField("Body", "hello world"), HaveField("JobId", ""), HaveField("Priority", int32(3)),
			)))

			_, err = u.builds.UnblockJob(u.as(ctx), &threshv1.UnblockJobRequest{JobId: check.GetJobId()})
			Expect(err).NotTo(HaveOccurred())
			removed, _ := u.graphJob(ctx, build, "remove", threshv1.JobState_JOB_STATE_FINISHED)
			Expect(removed.GetExitStatus()).To(Equal(int32(0)), "annotation remove exits 0, for a context that never existed too (Q-011-08)")
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			list, err = u.reports.ListAnnotations(u.as(ctx), &threshv1.ListAnnotationsRequest{BuildId: build})
			Expect(err).NotTo(HaveOccurred())
			Expect(list.GetAnnotations()).To(BeEmpty())
		}, SpecTimeout(10*time.Minute))
})
