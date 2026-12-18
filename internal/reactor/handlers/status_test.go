package handlers_test

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// posted records each commit status, as GitHub would show them, failing
// the next fail posts.
type posted struct {
	statuses []status.Status
	fail     int
}

func (p *posted) CreateStatus(_ context.Context, _ status.Repo, _ string, s status.Status) error {
	if p.fail > 0 {
		p.fail--
		return errors.New("github: HTTP 502")
	}
	p.statuses = append(p.statuses, s)
	return nil
}

// noNewer finds no newer build of any commit.
type noNewer struct{}

func (noNewer) NewerOfCommit(context.Context, build.View, int) (bool, error) { return false, nil }

type onePipeline struct{}

func (onePipeline) Pipeline(context.Context, string) (config.Pipeline, error) {
	return config.Pipeline{ID: "p1", Slug: "app", Repository: "git@github.com:ivy/app.git"}, nil
}

var _ = Describe("reporting a webhook build's state to GitHub", Label(testsupport.Unit, testsupport.Req(20)), func() {
	var (
		reg *reactor.Registry
		gh  *posted
	)
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		reg, gh = &reactor.Registry{}, &posted{}
		handlers.Status(reg, &status.Service{GitHub: gh, Pipelines: onePipeline{}, Builds: noNewer{}})
	})

	view := func(source string, s state.BuildState) build.View {
		return build.View{ID: "b1", PipelineID: "p1", State: s, Source: source, Commit: "c0ffee"}
	}
	change := func(old *build.View, cur build.View) reactor.Change {
		c := reactor.Change{Entity: reactor.EntityBuild, New: cur}
		if old != nil {
			c.Old = *old
		}
		return c
	}
	states := func() []string {
		var out []string
		for _, s := range gh.statuses {
			out = append(out, s.State)
		}
		return out
	}

	It("posts pending when a webhook build is created, and its outcome once when it ends", func(ctx SpecContext) {
		scheduled, running, passed := view(build.SourceWebhook, state.BuildScheduled), view(build.SourceWebhook, state.BuildRunning), view(build.SourceWebhook, state.BuildPassed)
		for _, c := range []reactor.Change{change(nil, scheduled), change(&scheduled, running), change(&running, passed)} {
			Expect(reg.Dispatch(ctx, c)).To(Succeed())
		}
		Expect(states()).To(Equal([]string{status.Pending, status.Pending, status.Success}))
		Expect(gh.statuses[1].Description).To(Equal("Running"))
		Expect(gh.statuses[0].Context).To(Equal("thresh/app"))
	})

	It("posts the same status again for a record delivered twice, which only repeats what GitHub shows", func(ctx SpecContext) {
		running, failed := view(build.SourceWebhook, state.BuildRunning), view(build.SourceWebhook, state.BuildFailed)
		Expect(reg.Dispatch(ctx, change(&running, failed))).To(Succeed())
		Expect(reg.Dispatch(ctx, change(&running, failed))).To(Succeed())
		Expect(states()).To(Equal([]string{status.Failure, status.Failure}))
	})

	It("fails a record whose status can't be posted, and posts it when the record is retried", func(ctx SpecContext) {
		running, passed := view(build.SourceWebhook, state.BuildRunning), view(build.SourceWebhook, state.BuildPassed)
		gh.fail = 1
		Expect(reg.Dispatch(ctx, change(&running, passed))).To(MatchError(ContainSubstring("502")))
		Expect(reg.Dispatch(ctx, change(&running, passed))).To(Succeed())
		Expect(states()).To(Equal([]string{status.Success}))
	})

	It("posts pending again for a build a retry reopens", func(ctx SpecContext) {
		failed, running := view(build.SourceWebhook, state.BuildFailed), view(build.SourceWebhook, state.BuildRunning)
		Expect(reg.Dispatch(ctx, change(&failed, running))).To(Succeed())
		Expect(states()).To(Equal([]string{status.Pending}))
	})

	It("posts nothing for a build the webhook didn't submit", func(ctx SpecContext) {
		for _, source := range []string{"", build.SourceTrigger} {
			running, passed := view(source, state.BuildRunning), view(source, state.BuildPassed)
			Expect(reg.Dispatch(ctx, change(nil, view(source, state.BuildScheduled)))).To(Succeed())
			Expect(reg.Dispatch(ctx, change(&running, passed))).To(Succeed())
		}
		Expect(gh.statuses).To(BeEmpty())
	})
})
