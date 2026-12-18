package status_test

import (
	"context"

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
}

func (r *recorder) CreateStatus(_ context.Context, repo status.Repo, sha string, s status.Status) error {
	r.repo, r.sha = repo, sha
	r.posted = append(r.posted, s)
	return nil
}

type pipelineOf string

func (p pipelineOf) Pipeline(context.Context, string) (config.Pipeline, error) {
	return config.Pipeline{ID: "p1", Slug: "app", Repository: string(p)}, nil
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
		Entry("not when it starts running, still pending", new(webhook(state.BuildScheduled)), webhook(state.BuildRunning), false),
		Entry("not for a build from the API", nil, build.View{State: state.BuildScheduled, Commit: "c0ffee"}, false),
		Entry("not for a webhook build with no commit", nil, build.View{State: state.BuildScheduled, Source: build.SourceWebhook}, false),
	)

	It("posts to the pipeline's GitHub repository, at the build's commit, under the pipeline's context", func(ctx SpecContext) {
		r := &recorder{}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("git@github.com:ivy/app.git")}
		Expect(s.Report(ctx, webhook(state.BuildFailed))).To(Succeed())
		Expect(r.repo).To(Equal(status.Repo{Owner: "ivy", Name: "app"}))
		Expect(r.sha).To(Equal("c0ffee"))
		Expect(r.posted).To(Equal([]status.Status{{State: status.Failure, Description: "Failed", Context: "thresh/app"}}))
	})

	It("posts nothing for a pipeline whose repository isn't on GitHub", func(ctx SpecContext) {
		r := &recorder{}
		s := &status.Service{GitHub: r, Pipelines: pipelineOf("https://gitlab.com/ivy/app.git")}
		Expect(s.Report(ctx, webhook(state.BuildPassed))).To(Succeed())
		Expect(r.posted).To(BeEmpty())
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
	)
})
