package build_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// submissions is a build.SubmitStore holding one pipeline, on a cluster
// with one default queue, that records what it creates.
type submissions struct {
	created []build.NewBuild
}

func (s *submissions) PipelineSlugged(_ context.Context, slug string) (config.Pipeline, error) {
	if slug != "hello" {
		return config.Pipeline{}, config.ErrNotFound
	}
	return config.Pipeline{ID: "p1", ClusterID: "c1", Slug: slug, Priority: 3}, nil
}

func (s *submissions) Cluster(_ context.Context, id string) (targeting.Cluster, error) {
	return targeting.Cluster{ID: id, Queues: []config.Queue{{ID: "q1", ClusterID: id, Key: "default", Default: true}}}, nil
}

func (s *submissions) Create(_ context.Context, b build.NewBuild) (uint64, error) {
	s.created = append(s.created, b)
	return uint64(len(s.created)), nil
}

var _ = Describe("submitting a build", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		store *submissions
		u     *build.Submitter
	)

	BeforeEach(func() {
		store = &submissions{}
		n := 0
		u = &build.Submitter{Store: store, NewID: func() string { n++; return fmt.Sprintf("id%d", n) }}
	})

	It("creates a scheduled build with one pending job per command step, in one write", func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "abc", Branch: "main", YAML: `
steps:
  - command: echo one
  - command: echo two
    priority: 5
    agents: {queue: nowhere}
`})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.created).To(HaveLen(1))
		b := store.created[0]
		Expect(out).To(Equal(build.Submitted{BuildID: b.ID, Number: 1, JobIDs: []string{b.Jobs[0].ID, b.Jobs[1].ID}}))
		Expect(b.State.State).To(Equal(state.BuildScheduled))
		Expect(b.PipelineID).To(Equal("p1"))
		Expect(b.Graph.Nodes).To(HaveLen(2))
		Expect(b.Steps).To(HaveLen(2))
		Expect(b.Steps[0].Step.Command.Command).To(Equal("echo one"))
		for i, j := range b.Jobs {
			Expect(j.State.State).To(Equal(state.JobPending))
			Expect(j.StepID).To(Equal(b.Steps[i].ID))
			Expect(int(j.Node)).To(Equal(i))
			Expect(j.UploadOrder).To(Equal(uint64(i + 1)))
		}
		Expect(b.Jobs[0].Placement.QueueID).To(Equal("q1"))
		Expect(b.Jobs[0].Priority).To(Equal(3), "the pipeline's priority, for a step that sets none")
		Expect(b.Jobs[1].Placement.QueueID).To(BeEmpty(), "a job no queue matches is created waiting for one")
		Expect(b.Jobs[1].Placement.Reason).NotTo(BeEmpty())
		Expect(b.Jobs[1].Priority).To(Equal(5))
	})

	It("takes block and input steps, each with one job", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: `
steps:
  - block: Release?
    fields:
      - {text: Version, key: release}
  - input: Notes
    fields:
      - {text: Notes, key: notes}
`})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.created[0].Jobs).To(HaveLen(2))
		Expect(store.created[0].Graph.Nodes[0].Fields).To(HaveLen(1))
	})

	DescribeTable("refuses what submission doesn't take, naming it, and creates nothing",
		func(ctx SpecContext, yaml, names string) {
			_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: yaml})
			Expect(err).To(MatchError(build.ErrUnsupported))
			Expect(err.Error()).To(ContainSubstring(names))
			Expect(store.created).To(BeEmpty())
		},
		Entry("a wait step", "steps:\n  - command: a\n  - wait\n  - command: b\n", "a wait step"),
		Entry("a trigger step", "steps:\n  - trigger: other\n", "a trigger step"),
		Entry("a dependent step", "steps:\n  - command: a\n    key: a\n  - command: b\n    depends_on: a\n", "dependent"),
		Entry("a parallel step", "steps:\n  - command: a\n    parallelism: 2\n", "parallel"),
		Entry("a skipped step", "steps:\n  - command: a\n    skip: true\n  - command: b\n", "skipped"),
		Entry("a branch-filtered step", "steps:\n  - command: a\n    branches: main\n", "branch-filtered"),
		Entry("no steps", "steps: []\n", "at least one step"),
	)

	It("takes a step in a concurrency group, keeping its limit, group and method on the step", Label(testsupport.Req(15)), func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n    concurrency: {limit: 1, group: prod/deploy, method: eager}\n"})
		Expect(err).NotTo(HaveOccurred())
		c := store.created[0].Steps[0].Step.Concurrency
		Expect(c).NotTo(BeNil())
		Expect(*c.Limit).To(Equal(1))
		Expect(c.Group).To(Equal("prod/deploy"))
		Expect(c.Method).To(Equal(pipeline.MethodEager))
	})

	It("refuses a positive concurrency limit with no group, as Buildkite's upload does", Label(testsupport.Req(15)), func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n    concurrency: 2\n"})
		Expect(err).To(MatchError(ContainSubstring("concurrency_group_id")))
		Expect(err).To(MatchError(ContainSubstring("A positive concurrency limit requires a group name")))
		Expect(store.created).To(BeEmpty())
	})

	It("refuses YAML that isn't a pipeline", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps: {"})
		var perr *pipeline.Error
		var perrs pipeline.Errors
		Expect(errors.As(err, &perr) || errors.As(err, &perrs)).To(BeTrue(), "%v", err)
		Expect(store.created).To(BeEmpty())
	})

	It("refuses a pipeline that doesn't exist", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "nope", YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(config.ErrNotFound))
	})
})
