package build_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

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
	created  []build.NewBuild
	receipts []idempotency.Write
}

func (s *submissions) PipelineSlugged(_ context.Context, slug string) (config.Pipeline, error) {
	switch slug {
	case "hello":
		return config.Pipeline{ID: "p1", ClusterID: "c1", Slug: slug, Priority: 3, DefaultBranch: "main"}, nil
	case "stepped":
		return config.Pipeline{ID: "p2", ClusterID: "c1", Slug: slug, DefaultBranch: "main", Steps: "steps:\n  - command: from the pipeline\n"}, nil
	}
	return config.Pipeline{}, config.ErrNotFound
}

func (s *submissions) Cluster(_ context.Context, id string) (targeting.Cluster, error) {
	return targeting.Cluster{ID: id, Queues: []config.Queue{{ID: "q1", ClusterID: id, Key: "default", Default: true}}}, nil
}

func (s *submissions) Create(_ context.Context, b build.NewBuild, receipt func(uint64) (idempotency.Write, error)) (uint64, error) {
	n := uint64(len(s.created)) + 1
	w, err := receipt(n)
	if err != nil {
		return 0, err
	}
	s.receipts = append(s.receipts, w)
	s.created = append(s.created, b)
	return n, nil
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

	It("takes wait steps, which have a graph node and no job", func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n  - wait\n  - block: go?\n  - command: b\n"})
		Expect(err).NotTo(HaveOccurred())
		b := store.created[0]
		Expect(b.Graph.Nodes).To(HaveLen(4))
		Expect(b.Jobs).To(HaveLen(3))
		Expect(b.Steps).To(HaveLen(3))
		Expect(out.JobIDs).To(HaveLen(3))
		var nodes []int
		var orders []uint64
		for _, j := range b.Jobs {
			nodes, orders = append(nodes, int(j.Node)), append(orders, j.UploadOrder)
		}
		Expect(nodes).To(Equal([]int{0, 2, 3}), "each job names its own step's node, past the wait")
		Expect(orders).To(Equal([]uint64{1, 2, 3}))
	})

	It("runs the upload step when no YAML is given", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello"})
		Expect(err).NotTo(HaveOccurred())
		b := store.created[0]
		Expect(b.Steps).To(HaveLen(1))
		Expect(b.Steps[0].Step.Command.Command).To(Equal("buildkite-agent pipeline upload"))
	})

	It("gives each step the pipeline's env under the build's, under the step's own, and keeps the build's env and meta-data", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{
			PipelineSlug: "hello",
			Env:          map[string]string{"FROM_BUILD": "build", "BOTH": "build", "ALL": "build"},
			MetaData:     map[string]string{"release": "v1"},
			YAML:         "env:\n  FROM_PIPELINE: pipeline\n  BOTH: pipeline\n  ALL: pipeline\nsteps:\n  - command: a\n    env: {ALL: step}\n  - wait\n  - command: b\n",
		})
		Expect(err).NotTo(HaveOccurred())
		b := store.created[0]
		Expect(b.Steps[0].Step.Env).To(Equal(map[string]string{"FROM_BUILD": "build", "FROM_PIPELINE": "pipeline", "BOTH": "build", "ALL": "step"}))
		Expect(b.Steps[1].Step.Env).To(Equal(map[string]string{"FROM_BUILD": "build", "FROM_PIPELINE": "pipeline", "BOTH": "build", "ALL": "build"}))
		Expect(b.Env).To(Equal(map[string]string{"FROM_BUILD": "build", "BOTH": "build", "ALL": "build"}))
		Expect(b.MetaData).To(Equal(map[string]string{"release": "v1"}))
	})

	It("refuses more meta-data than the build's transaction has room for", func(ctx SpecContext) {
		meta := map[string]string{}
		for i := range 93 {
			meta[fmt.Sprint("k", i)] = "v"
		}
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", MetaData: meta, YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(build.ErrUnsupported))
		Expect(err.Error()).To(ContainSubstring("meta_data: 93 entries; a build of 1 steps with a job takes at most 92"))
		delete(meta, "k0")
		Expect(u.Submit(ctx, build.Submission{PipelineSlug: "hello", MetaData: meta, YAML: "steps:\n  - command: a\n"})).Error().NotTo(HaveOccurred())
	})

	It("refuses an environment past its size bound", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Env: map[string]string{"BIG": strings.Repeat("x", build.MaxEnvBytes)}, YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(build.ErrUnsupported))
		Expect(err.Error()).To(ContainSubstring("env: 16387 bytes; submission takes at most 16384"))
		Expect(store.created).To(BeEmpty())
	})

	It("refuses a step whose stored definition passes its bound, naming it, and a message, commit or branch past its bound", func(ctx SpecContext) {
		yaml := "steps:\n  - command: a\n  - wait\n  - command: " + strings.Repeat("x", 310<<10) + "\n"
		Expect(len(yaml)).To(BeNumerically(">", 300<<10))
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: yaml})
		Expect(err).To(MatchError(build.ErrUnsupported))
		var un *build.Unsupported
		Expect(errors.As(err, &un)).To(BeTrue())
		Expect(un.Path).To(Equal("steps[2]"))
		Expect(un.Reason).To(HaveSuffix(fmt.Sprintf("Thresh stores at most %d for a step", build.MaxStepBytes)))

		_, err = u.Submit(ctx, build.Submission{PipelineSlug: "hello", Message: strings.Repeat("m", build.MaxMessageBytes+1), YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(build.ErrUnsupported))
		Expect(err.Error()).To(HavePrefix(fmt.Sprintf("message: %d bytes; submission takes at most %d", build.MaxMessageBytes+1, build.MaxMessageBytes)))
		long := strings.Repeat("r", build.MaxRefBytes+1)
		_, err = u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: long, YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(HavePrefix("commit: ")))
		_, err = u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: long, YAML: "steps:\n  - command: a\n"})
		Expect(err).To(MatchError(HavePrefix("branch: ")))
		Expect(store.created).To(BeEmpty())
	})

	It("takes a definition past 300 KB spread over steps each within the bound", func(ctx SpecContext) {
		yaml := "steps:\n"
		for range 3 {
			yaml += "  - command: " + strings.Repeat("x", 120<<10) + "\n"
		}
		Expect(len(yaml)).To(BeNumerically(">", 300<<10))
		Expect(u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: yaml})).Error().NotTo(HaveOccurred())
		Expect(store.created[0].Steps).To(HaveLen(3))
	})

	It("runs the pipeline's own steps when the submission brings none, and the submission's when it does", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "stepped"})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.created[0].Steps[0].Step.Command.Command).To(Equal("from the pipeline"))
		_, err = u.Submit(ctx, build.Submission{PipelineSlug: "stepped", YAML: "steps:\n  - command: from the submission\n"})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.created[1].Steps[0].Step.Command.Command).To(Equal("from the submission"))
	})

	It("builds the pipeline's default branch when the submission names none", func(ctx SpecContext) {
		_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n"})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.created[0].Branch).To(Equal("main"))
	})

	DescribeTable("makes a submitted build the origin of its chain: its branch, and whether BUILDKITE_PULL_REQUEST names a pull request",
		func(ctx SpecContext, branch string, env map[string]string, want build.Origin) {
			_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: branch, Env: env, YAML: "steps:\n  - command: a\n"})
			Expect(err).NotTo(HaveOccurred())
			Expect(store.created[0].Origin).To(Equal(want))
		},
		Entry("a push", "main", map[string]string{"BUILDKITE_PULL_REQUEST": "false"}, build.Origin{Branch: "main"}),
		Entry("a build without the variable", "", nil, build.Origin{Branch: "main"}),
		Entry("a pull request", "renovate/x", map[string]string{"BUILDKITE_PULL_REQUEST": "42"}, build.Origin{Branch: "renovate/x", PullRequest: true}),
	)

	DescribeTable("refuses what submission doesn't take, naming it, and creates nothing",
		func(ctx SpecContext, yaml, names string) {
			_, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: yaml})
			Expect(err).To(MatchError(build.ErrUnsupported))
			Expect(err.Error()).To(ContainSubstring(names))
			Expect(store.created).To(BeEmpty())
		},
		Entry("a group step", "steps:\n  - group: g\n    steps:\n      - command: a\n", "a group step"),
		Entry("a dependent step", "steps:\n  - command: a\n    key: a\n  - command: b\n    depends_on: a\n", "dependent"),
		Entry("a parallel step", "steps:\n  - command: a\n    parallelism: 2\n", "parallel"),
		Entry("a skipped step", "steps:\n  - command: a\n    skip: true\n  - command: b\n", "skipped"),
		Entry("a branch-filtered step", "steps:\n  - command: a\n    branches: main\n", "branch-filtered"),
		Entry("no steps", "steps: []\n", "at least one step"),
		Entry("only a wait step", "steps:\n  - wait\n", "at least one step with a job"),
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
