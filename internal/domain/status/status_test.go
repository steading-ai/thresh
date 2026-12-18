package status_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type recorder struct {
	repo   status.Repo
	sha    string
	posted []status.Status
	err    error
}

func (r *recorder) CreateStatus(_ context.Context, repo status.Repo, sha string, s status.Status) error {
	if r.err != nil {
		return r.err
	}
	r.repo, r.sha = repo, sha
	r.posted = append(r.posted, s)
	return nil
}

type missingPipeline struct{}

func (missingPipeline) Pipeline(context.Context, string) (config.Pipeline, error) {
	return config.Pipeline{}, config.ErrNotFound
}

type pipelineOf string

func (p pipelineOf) Pipeline(context.Context, string) (config.Pipeline, error) {
	return config.Pipeline{ID: "p1", Slug: "app", Repository: string(p)}, nil
}

// commitBuilds holds a pipeline's webhook builds: NewerOfCommit finds one
// above b of b's commit.
type commitBuilds struct {
	builds []build.View
	err    error
}

func (c *commitBuilds) NewerOfCommit(_ context.Context, b build.View, _ int) (bool, error) {
	for _, o := range c.builds {
		if o.PipelineID == b.PipelineID && o.Number > b.Number && o.Commit == b.Commit {
			return true, nil
		}
	}
	return false, c.err
}

var _ = Describe("a build's commit status", Label(testsupport.Unit, testsupport.Req(20)), func() {
	DescribeTable("maps each build state to GitHub's", func(s state.BuildState, want string) {
		got, desc := status.Of(s)
		Expect(got).To(Equal(want))
		Expect(desc).NotTo(BeEmpty())
	},
		Entry(nil, state.BuildScheduled, status.Pending),
		Entry(nil, state.BuildRunning, status.Pending),
		Entry(nil, state.BuildFailing, status.Pending),
		Entry(nil, state.BuildBlocked, status.Pending),
		Entry(nil, state.BuildCanceling, status.Pending),
		Entry(nil, state.BuildPassed, status.Success),
		Entry(nil, state.BuildFailed, status.Failure),
		Entry(nil, state.BuildCanceled, status.Error),
		Entry(nil, state.BuildSkipped, status.Error),
		Entry(nil, state.BuildNotRun, status.Error),
	)

	webhook := func(s state.BuildState) build.View {
		return build.View{ID: "b1", PipelineID: "p1", State: s, Source: build.SourceWebhook, Commit: "c0ffee"}
	}

	DescribeTable("is posted when", func(old *build.View, cur build.View, want bool) {
		var o build.View
		if old != nil {
			o = *old
		}
		Expect(status.Changed(o, old != nil, cur)).To(Equal(want))
	},
		Entry("a webhook build is created", nil, webhook(state.BuildScheduled), true),
		Entry("it ends", new(webhook(state.BuildRunning)), webhook(state.BuildPassed), true),
		Entry("a retry reopens it", new(webhook(state.BuildFailed)), webhook(state.BuildRunning), true),
		Entry("it starts running, to say so", new(webhook(state.BuildScheduled)), webhook(state.BuildRunning), true),
		Entry("it waits at a block step, to say so", new(webhook(state.BuildRunning)), webhook(state.BuildBlocked), true),
		Entry("a block step's unblocking reopens it", new(webhook(state.BuildBlocked)), webhook(state.BuildRunning), true),
		Entry("not when it starts failing, still running", new(webhook(state.BuildRunning)), webhook(state.BuildFailing), false),
		Entry("not for a build from the API", nil, build.View{State: state.BuildScheduled, Commit: "c0ffee"}, false),
		Entry("not for a webhook build with no commit", nil, build.View{State: state.BuildScheduled, Source: build.SourceWebhook}, false),
	)

	It("posts to the pipeline's GitHub repository, at the build's commit, under the pipeline's context", func(ctx SpecContext) {
		r := &recorder{}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git"), Builds: &commitBuilds{}}
		Expect(s.Report(ctx, webhook(state.BuildFailed))).To(Succeed())
		Expect(r.repo).To(Equal(status.Repo{Owner: "ivy", Name: "app"}))
		Expect(r.sha).To(Equal("c0ffee"))
		Expect(r.posted).To(Equal([]status.Status{{State: status.Failure, Description: "Failed", Context: "thresh/app"}}))
	})

	It("drops a status GitHub refuses for good, so its record isn't retried", func(ctx SpecContext) {
		r := &recorder{err: fmt.Errorf("not installed: %w", status.ErrRefused)}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git"), Builds: &commitBuilds{}}
		Expect(s.Report(ctx, webhook(state.BuildPassed))).To(Succeed())
	})

	It("fails, for its record to be retried, on any other error", func(ctx SpecContext) {
		r := &recorder{err: errors.New("connection reset")}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git"), Builds: &commitBuilds{}}
		Expect(s.Report(ctx, webhook(state.BuildPassed))).To(MatchError(ContainSubstring("connection reset")))
		Expect((&status.Service{GitHub: &recorder{}, Pipelines: missingPipeline{}, Builds: &commitBuilds{}}).Report(ctx, webhook(state.BuildPassed))).To(MatchError(config.ErrNotFound))
	})

	It("posts nothing for a commit that isn't a hex name", func(ctx SpecContext) {
		r := &recorder{}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git"), Builds: &commitBuilds{}}
		b := webhook(state.BuildPassed)
		b.Commit = "../../x"
		Expect(s.Report(ctx, b)).To(Succeed())
		Expect(r.posted).To(BeEmpty())
	})

	It("posts nothing for a pipeline whose repository isn't on GitHub", func(ctx SpecContext) {
		r := &recorder{}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("https://gitlab.com/ivy/app.git"), Builds: &commitBuilds{}}
		Expect(s.Report(ctx, webhook(state.BuildPassed))).To(Succeed())
		Expect(r.posted).To(BeEmpty())
	})

	Describe("of a commit two builds build", func() {
		var (
			r          *recorder
			s          *status.Service
			push, pull build.View
		)
		BeforeEach(func() {
			r = &recorder{}
			push = build.View{ID: "push", PipelineID: "p1", Number: 26, Source: build.SourceWebhook, Commit: "c0ffee"}
			pull = build.View{ID: "pull", PipelineID: "p1", Number: 27, Source: build.SourceWebhook, Commit: "c0ffee"}
			s = &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git"), Builds: &commitBuilds{builds: []build.View{push, pull}}}
		})
		at := func(b build.View, st state.BuildState) build.View {
			b.State = st
			return b
		}

		It("leaves the newer build's state when the older is canceled as superseded after it", func(ctx SpecContext) {
			Expect(s.Report(ctx, at(pull, state.BuildRunning))).To(Succeed())
			Expect(s.Report(ctx, at(push, state.BuildCanceled))).To(Succeed())
			Expect(r.posted).To(Equal([]status.Status{{State: status.Pending, Description: "Running", Context: "thresh/app"}}))
		})

		It("leaves the newer build's state whichever ends last", func(ctx SpecContext) {
			Expect(s.Report(ctx, at(push, state.BuildFailed))).To(Succeed())
			Expect(s.Report(ctx, at(pull, state.BuildPassed))).To(Succeed())
			Expect(s.Report(ctx, at(push, state.BuildFailed))).To(Succeed(), "a redelivered record of the older build")
			Expect(r.posted).To(Equal([]status.Status{{State: status.Success, Description: "Passed", Context: "thresh/app"}}))
		})

		It("still reports an older build whose commit no newer build builds", func(ctx SpecContext) {
			other := push
			other.Commit = "facade"
			Expect(s.Report(ctx, at(other, state.BuildCanceled))).To(Succeed())
			Expect(r.posted).To(Equal([]status.Status{{State: status.Error, Description: "Canceled", Context: "thresh/app"}}))
		})

		It("fails, for its record to be retried, when it can't tell", func(ctx SpecContext) {
			s.Builds = &commitBuilds{err: errors.New("throttled")}
			Expect(s.Report(ctx, at(push, state.BuildPassed))).To(MatchError(ContainSubstring("throttled")))
			Expect(r.posted).To(BeEmpty())
		})
	})

	DescribeTable("reads a GitHub repository from", func(raw string, want status.Repo, ok bool) {
		got, found := status.GitHubRepo(raw)
		Expect(found).To(Equal(ok))
		Expect(got).To(Equal(want))
	},
		Entry("an HTTPS clone URL", "https://github.com/ivy/app.git", status.Repo{Owner: "ivy", Name: "app"}, true),
		Entry("scp's SSH form", "git@github.com:ivy/app.git", status.Repo{Owner: "ivy", Name: "app"}, true),
		Entry("an SSH URL", "ssh://git@github.com/ivy/app", status.Repo{Owner: "ivy", Name: "app"}, true),
		Entry("but not another host", "https://github.com.evil.example/ivy/app", status.Repo{}, false),
		Entry("nor a path deeper than owner/name", "https://github.com/ivy/app/tree/main", status.Repo{}, false),
		Entry("nor an empty repository", "", status.Repo{}, false),
		Entry("nor a dot-dot path", "https://github.com/../..", status.Repo{}, false),
		Entry("nor an escaped one", "https://github.com/%2e%2e/app", status.Repo{}, false),
		Entry("nor a name of other characters", "https://github.com/ivy/a%20pp", status.Repo{}, false),
	)
})
