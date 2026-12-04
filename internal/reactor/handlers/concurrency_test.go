package handlers_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// groups records the reads and releases the handlers ask of a store whose
// groups are empty.
type groups struct {
	reads    []string
	released []string
}

func (g *groups) Group(_ context.Context, name string) (concurrency.Group, error) {
	g.reads = append(g.reads, name)
	return concurrency.Group{Name: name}, nil
}

func (g *groups) Groups(context.Context, string, int) ([]string, string, error) { return nil, "", nil }

func (g *groups) Acquire(context.Context, string, concurrency.Member) error { return nil }

func (g *groups) Wait(context.Context, concurrency.Member) error { return nil }

func (g *groups) Release(_ context.Context, group, id string) error {
	g.released = append(g.released, group+"/"+id)
	return nil
}

var _ = Describe("the concurrency group triggers", Label(testsupport.Unit, testsupport.Req(15)), func() {
	var (
		reg *reactor.Registry
		g   *groups
	)
	BeforeEach(func() {
		reg = &reactor.Registry{}
		g = &groups{}
		handlers.Concurrency(reg, &concurrency.Service{Store: g})
	})
	dispatch := func(ctx context.Context, group string, from, to state.JobState) {
		GinkgoHelper()
		c := reactor.Change{
			Entity: reactor.EntityJob, Key: reactor.Key{PK: "JOB#j", SK: "JOB"},
			New: provision.Job{ID: "j", Group: group, State: to},
		}
		if from != "" {
			c.Old = provision.Job{ID: "j", Group: group, State: from}
		}
		Expect(reg.Dispatch(ctx, c)).To(Succeed())
	}

	It("offers the group's slots when its job enters limiting or limited", func(ctx SpecContext) {
		dispatch(ctx, "deploy", state.JobPending, state.JobLimiting)
		dispatch(ctx, "deploy", state.JobLimiting, state.JobLimited)
		dispatch(ctx, "deploy", state.JobLimited, state.JobLimited)
		Expect(g.reads).To(Equal([]string{"deploy", "deploy"}))
		Expect(g.released).To(BeEmpty())
	})

	It("releases a job of a group that ends, wherever it was, and offers what that frees", func(ctx SpecContext) {
		dispatch(ctx, "deploy", state.JobRunning, state.JobFinished)
		dispatch(ctx, "deploy", state.JobLimited, state.JobCanceled)
		dispatch(ctx, "deploy", state.JobFinished, state.JobFinished)
		Expect(g.released).To(Equal([]string{"deploy/j", "deploy/j"}))
		Expect(g.reads).To(Equal([]string{"deploy", "deploy"}))
	})

	It("ignores a job of no group", func(ctx SpecContext) {
		dispatch(ctx, "", state.JobPending, state.JobLimiting)
		dispatch(ctx, "", state.JobRunning, state.JobFinished)
		Expect(g.reads).To(BeEmpty())
		Expect(g.released).To(BeEmpty())
	})
})
