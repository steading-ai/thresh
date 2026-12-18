package build_test

import (
	"context"
	"errors"
	"fmt"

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

// triggered is what a trigger store recorded of one job's outcome.
type triggered struct {
	child  build.NewBuild
	to     state.JobState
	reason string
}

// triggers is a build.TriggerStore holding one trigger job and the
// pipelines named in pipelines, which records each outcome it writes.
type triggers struct {
	job       build.TriggerJob
	pipelines map[string]config.Pipeline
	// stale is how many writes fail with build.ErrStale, each moving the
	// job to movedTo, as another write that got there first would.
	stale   int
	movedTo state.JobState
	// createErr is what CreateChild returns, writing nothing, when set.
	createErr error
	outcomes  []triggered
	resolved  map[string]bool
}

func (t *triggers) PipelineSlugged(_ context.Context, slug string) (config.Pipeline, error) {
	if p, ok := t.pipelines[slug]; ok {
		return p, nil
	}
	return config.Pipeline{}, config.ErrNotFound
}

func (t *triggers) Cluster(_ context.Context, id string) (targeting.Cluster, error) {
	return targeting.Cluster{ID: id, Queues: []config.Queue{{ID: "q1", ClusterID: id, Key: "default", Default: true}}}, nil
}

func (t *triggers) Create(context.Context, build.NewBuild, func(uint64) (idempotency.Write, error)) (uint64, error) {
	return 0, fmt.Errorf("a trigger creates its child with CreateChild")
}

func (t *triggers) TriggerJob(_ context.Context, id string) (build.TriggerJob, error) {
	if id != t.job.ID {
		return build.TriggerJob{}, build.ErrNotFound
	}
	return t.job, nil
}

// moved reports a write another write got to first.
func (t *triggers) moved() bool {
	if t.stale == 0 {
		return false
	}
	t.stale--
	t.job.State = t.movedTo
	t.job.Version = t.job.Version.Next()
	return true
}

func (t *triggers) CreateChild(_ context.Context, child build.NewBuild, j build.TriggerJob, ev state.JobEvent) error {
	if t.moved() {
		return build.ErrStale
	}
	if t.createErr != nil {
		return t.createErr
	}
	to, _, err := state.Job.Next(j.State, ev)
	if err != nil {
		return err
	}
	t.outcomes = append(t.outcomes, triggered{child: child, to: to})
	return nil
}

func (t *triggers) FailTrigger(_ context.Context, _ build.TriggerJob, reason string) error {
	if t.moved() {
		return build.ErrStale
	}
	t.outcomes = append(t.outcomes, triggered{to: state.JobFinished, reason: reason})
	return nil
}

func (t *triggers) ResolveTrigger(_ context.Context, id string, passed bool) error {
	if t.job.State != state.JobTriggered {
		return nil
	}
	if t.moved() {
		return build.ErrStale
	}
	if t.resolved == nil {
		t.resolved = map[string]bool{}
	}
	t.resolved[id] = passed
	return nil
}

func (t *triggers) ChildOf(context.Context, string) (string, error) { return "", nil }

var _ = Describe("running a trigger step", Label(testsupport.Unit, testsupport.Req(20), testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		store *triggers
		t     *build.Triggerer
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		store = &triggers{
			job: build.TriggerJob{
				ID: "j1", State: state.JobTriggering, Version: state.First,
				Trigger: pipeline.Trigger{Pipeline: "deploy"},
				Build:   build.TriggerBuild{ID: "b1", Number: 7, PipelineSlug: "app", Message: "ship it"},
			},
			pipelines: map[string]config.Pipeline{
				"deploy": {ID: "p2", ClusterID: "c1", Slug: "deploy", DefaultBranch: "main", Steps: "steps:\n  - command: ./deploy\n"},
				"broken": {ID: "p3", ClusterID: "c1", Slug: "broken", Steps: "steps:\n  - command: a\n    parallelism: 2\n"},
			},
		}
		n := 0
		t = &build.Triggerer{Store: store, Submitter: &build.Submitter{Store: store, NewID: func() string { n++; return fmt.Sprintf("id%d", n) }}}
	})

	It("names the child build after the step's label, as Buildkite's default message", func(ctx SpecContext) {
		store.job.Label = ":rocket: Deploy"
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		Expect(store.outcomes[0].child.Message).To(Equal(":rocket: Deploy"))
	})

	It("creates a synchronous step's child build, with the parent's message for a step without a label and the target's steps, and leaves the job triggered", func(ctx SpecContext) {
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		o := store.outcomes[0]
		Expect(o.to).To(Equal(state.JobTriggered))
		Expect(o.child.PipelineID).To(Equal("p2"))
		Expect(o.child.Message).To(Equal("ship it"))
		Expect(o.child.Commit).To(Equal("HEAD"))
		Expect(o.child.Branch).To(Equal("main"), "the target pipeline's default branch")
		Expect(o.child.Steps).To(HaveLen(1))
		Expect(o.child.Steps[0].Step.Command.Command).To(Equal("./deploy"))
		Expect(o.child.Source).To(Equal(build.SourceTrigger))
		Expect(o.child.Parent).To(Equal(&build.Parent{BuildID: "b1", JobID: "j1", Depth: 1}))
		Expect(o.child.Env).To(Equal(map[string]string{
			"BUILDKITE_TRIGGERED_FROM_BUILD_ID":            "b1",
			"BUILDKITE_TRIGGERED_FROM_BUILD_NUMBER":        "7",
			"BUILDKITE_TRIGGERED_FROM_BUILD_PIPELINE_SLUG": "app",
		}))
	})

	It("gives the child its parent's origin, whatever branch and environment its step names", func(ctx SpecContext) {
		store.job.Build.Origin = build.Origin{Branch: "evil", PullRequest: true}
		store.job.Trigger.Build = map[string]any{"branch": "main", "env": map[string]any{"BUILDKITE_PULL_REQUEST": "false"}}
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		c := store.outcomes[0].child
		Expect(c.Branch).To(Equal("main"))
		Expect(c.Origin).To(Equal(build.Origin{Branch: "evil", PullRequest: true}))
	})

	It("finishes an asynchronous step's job once the child exists", func(ctx SpecContext) {
		store.job.Trigger.Async = true
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		Expect(store.outcomes[0].to).To(Equal(state.JobFinished))
		Expect(store.outcomes[0].child.ID).NotTo(BeEmpty())
	})

	It("applies the step's build attributes", func(ctx SpecContext) {
		store.job.Trigger.Build = map[string]any{
			"message": "deploy v2", "commit": "def", "branch": "release",
			"env":       map[string]any{"STAGE": "prod", "REPLICAS": 3, "DRY": false},
			"meta_data": map[string]any{"release": "v2"},
		}
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		c := store.outcomes[0].child
		Expect(c.Message).To(Equal("deploy v2"))
		Expect(c.Commit).To(Equal("def"))
		Expect(c.Branch).To(Equal("release"))
		Expect(c.Env).To(HaveKeyWithValue("STAGE", "prod"))
		Expect(c.Env).To(HaveKeyWithValue("REPLICAS", "3"))
		Expect(c.Env).To(HaveKeyWithValue("DRY", "false"))
		Expect(c.Env).To(HaveKeyWithValue("BUILDKITE_TRIGGERED_FROM_BUILD_ID", "b1"))
		Expect(c.MetaData).To(Equal(map[string]string{"release": "v2"}))
	})

	DescribeTable("fails the step's job, when it runs, with a reason",
		func(ctx SpecContext, change func(*triggers, *build.Triggerer), reason string) {
			change(store, t)
			Expect(t.Trigger(ctx, "j1")).To(Succeed())
			Expect(store.outcomes).To(HaveLen(1))
			Expect(store.outcomes[0].to).To(Equal(state.JobFinished))
			Expect(store.outcomes[0].child.ID).To(BeEmpty(), "no child build")
			Expect(store.outcomes[0].reason).To(ContainSubstring(reason))
		},
		Entry("for a pipeline that doesn't exist", func(s *triggers, _ *build.Triggerer) { s.job.Trigger.Pipeline = "nope" }, `pipeline "nope" doesn't exist`),
		Entry("for a pipeline whose steps submission doesn't take", func(s *triggers, _ *build.Triggerer) { s.job.Trigger.Pipeline = "broken" }, "a matrix or parallel step"),
		Entry("for a build attribute of the wrong type", func(s *triggers, _ *build.Triggerer) {
			s.job.Trigger.Build = map[string]any{"env": []any{"A=1"}}
		}, "build.env is a []interface {}, not a map"),
		Entry("past the default depth limit, naming it", func(s *triggers, _ *build.Triggerer) { s.job.Build.Depth = build.DefaultTriggerDepth }, "the trigger depth limit of 10 builds"),
		Entry("past the deployment's depth limit, naming it", func(s *triggers, t *build.Triggerer) { s.job.Build.Depth, t.MaxDepth = 3, 3 }, "the trigger depth limit of 3 builds"),
		Entry("for a child the store refuses, naming the limit", func(s *triggers, _ *build.Triggerer) {
			s.createErr = fmt.Errorf("%w: %w", errors.New("the build's graph is too large to store"), &build.Unsupported{Path: "steps", Reason: "the graph takes more than 100 records"})
		}, `pipeline "deploy" won't build: the build's graph is too large to store: steps: the graph takes more than 100 records`),
	)

	It("returns an error writing the child that isn't a refusal, for the event to be redelivered", func(ctx SpecContext) {
		unavailable := errors.New("table unavailable")
		store.createErr = unavailable
		Expect(t.Trigger(ctx, "j1")).To(MatchError(unavailable))
		Expect(store.outcomes).To(BeEmpty(), "the job is left triggering")
	})

	It("creates a child at the depth limit itself", func(ctx SpecContext) {
		store.job.Build.Depth, t.MaxDepth = 2, 3
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		Expect(store.outcomes[0].child.Parent.Depth).To(Equal(3))
	})

	It("leaves a job that isn't triggering as it is, so a redelivered record creates no second child", func(ctx SpecContext) {
		for _, s := range []state.JobState{state.JobTriggered, state.JobFinished, state.JobCanceled} {
			store.job.State = s
			Expect(t.Trigger(ctx, "j1")).To(Succeed())
		}
		Expect(store.outcomes).To(BeEmpty())
	})

	It("reads a job another write moved on again, and leaves it when it is no longer triggering", func(ctx SpecContext) {
		store.stale, store.movedTo = 1, state.JobCanceled
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(BeEmpty())
	})

	It("writes again when a write that left the job triggering got there first", func(ctx SpecContext) {
		store.stale, store.movedTo = 1, state.JobTriggering
		Expect(t.Trigger(ctx, "j1")).To(Succeed())
		Expect(store.outcomes).To(HaveLen(1))
		store.job.State, store.stale, store.movedTo = state.JobTriggered, 1, state.JobTriggered
		Expect(t.Resolve(ctx, "j1", state.BuildPassed)).To(Succeed())
		Expect(store.resolved).To(Equal(map[string]bool{"j1": true}))
	})

	It("returns ErrStale when every attempt loses", func(ctx SpecContext) {
		store.stale, store.movedTo = 10, state.JobTriggering
		Expect(t.Trigger(ctx, "j1")).To(MatchError(build.ErrStale))
		store.job.State, store.movedTo = state.JobTriggered, state.JobTriggered
		Expect(t.Resolve(ctx, "j1", state.BuildPassed)).To(MatchError(build.ErrStale))
	})

	It("returns a job it can't read", func(ctx SpecContext) {
		Expect(t.Trigger(ctx, "other")).To(MatchError(build.ErrNotFound))
	})

	DescribeTable("resolves a synchronous step's job with its child's outcome",
		func(ctx SpecContext, child state.BuildState, passed bool) {
			store.job.State = state.JobTriggered
			Expect(t.Resolve(ctx, "j1", child)).To(Succeed())
			Expect(store.resolved).To(Equal(map[string]bool{"j1": passed}))
		},
		Entry("passed", state.BuildPassed, true),
		Entry("failed", state.BuildFailed, false),
		Entry("canceled", state.BuildCanceled, false),
		Entry("not run", state.BuildNotRun, false),
	)
})
