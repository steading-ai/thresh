package integration_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a job's steps against the table", Label(testsupport.Integration, testsupport.Req(25)), func() {
	var (
		table     *store.Table
		submitter *build.Submitter
		evaluator *build.Evaluator
		steps     *step.Service
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-steps")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)

		svc := &config.Service{Store: items.Config{Table: table}}
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "default", Default: true, Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "app", Repository: "r", DefaultBranch: "main", Steps: "steps: []\n"}, nil)
		Expect(err).NotTo(HaveOccurred())

		submitter = &build.Submitter{Store: items.Submissions{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		evaluator = &build.Evaluator{Store: items.Builds{Table: table}}
		steps = &step.Service{Store: items.Steps{Table: table}, Receipts: store.Receipts{Table: table}}
	})

	jobOf := func(ctx context.Context, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}
	start := func(ctx context.Context, yaml string) build.Submitted {
		GinkgoHelper()
		out, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Message: "m", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Evaluate(ctx, out.BuildID)).To(Succeed())
		return out
	}

	It("updates a label by key once per idempotency_uuid and reads it back", Label(testsupport.Op("step.update"), testsupport.Op("step.export")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: build-step\n    label: Build\n    command: make\n")
		me := step.Caller{JobID: b.JobIDs[0]}
		ref := step.Ref{IDOrKey: "build-step"}
		Expect(steps.Update(ctx, me, ref, step.Update{Attribute: "label", Value: "new"})).To(Succeed())
		Expect(steps.Export(ctx, me, ref, "label", "")).To(Equal("new"))
		u := step.Update{Attribute: "label", Value: "!", Append: true, UUID: "u1"}
		Expect(steps.Update(ctx, me, ref, u)).To(Succeed())
		Expect(steps.Update(ctx, me, ref, u)).To(Succeed())
		Expect(steps.Export(ctx, me, ref, "label", "")).To(Equal("new!"))
		Expect(steps.Update(ctx, me, ref, step.Update{Attribute: "label", Value: "?", UUID: "u1"})).To(MatchError(step.ErrReused))
		Expect(steps.Export(ctx, me, step.Ref{IDOrKey: jobOf(ctx, b.JobIDs[0]).StepID}, "state", "")).To(Equal("waiting"))
	})

	It("moves a runnable job's place in the runnable index with its step's priority", Label(testsupport.Op("step.update")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: k\n    command: a\n  - command: other\n")
		var mine []items.Job
		for _, id := range b.JobIDs {
			if j := jobOf(ctx, id); j.State == state.JobRunnable && j.StepID == jobOf(ctx, b.JobIDs[0]).StepID {
				mine = append(mine, j)
			}
		}
		Expect(mine).To(HaveLen(1))
		before := mine[0].RunnableSK
		Expect(steps.Update(ctx, step.Caller{JobID: mine[0].ID}, step.Ref{IDOrKey: "k"}, step.Update{Attribute: "priority", Value: "7"})).To(Succeed())
		for _, j := range mine {
			after := jobOf(ctx, j.ID)
			Expect(after.Priority).To(BeEquivalentTo(7))
			Expect(after.Version).To(Equal(j.Version.Next()), "a write that read the job before reads it again")
			Expect(after.RunnableSK < j.RunnableSK).To(BeTrue(), "a higher priority sorts first: %s, was %s", after.RunnableSK, j.RunnableSK)
		}
		Expect(jobOf(ctx, mine[0].ID).RunnableSK).NotTo(Equal(before))
		Expect(steps.Export(ctx, step.Caller{JobID: mine[0].ID}, step.Ref{IDOrKey: "k"}, "priority", "")).To(Equal("7"))
	})

	It("cancels the caller's build, which every sibling then sees (R22)", Label(testsupport.Req(22), testsupport.Op("build.cancel")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - command: a\n  - command: b\n")
		me := step.Caller{JobID: b.JobIDs[0]}
		Expect(steps.Reach(ctx, me, b.BuildID)).To(Succeed())
		canceler := &cancel.Service{Store: items.Builds{Table: table}}
		Expect(canceler.CancelBuild(ctx, b.BuildID, build.Cancel{Reason: "canceled by build cancel", Actor: "job " + me.JobID}, nil)).To(Succeed())
		it, err := table.Get(ctx, items.BuildKey(b.BuildID), true)
		Expect(err).NotTo(HaveOccurred())
		got, err := items.Decode[items.Build](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(state.BuildCanceling), "the reactor then cancels its jobs")
		Expect(got.Canceled.CanceledBy).To(Equal("job " + me.JobID))
	})
})
