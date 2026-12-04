package items_test

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Concurrency groups in the table", Ordered, Label(testsupport.Integration, "concurrency", testsupport.Req(15)), func() {
	var (
		table *store.Table
		s     items.Concurrency
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-concurrency")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		s = items.Concurrency{Table: table}
	})

	// queued writes job id of group, in s, scheduled at the minute given.
	queued := func(ctx SpecContext, group, id string, s state.JobState, minute, limit int) {
		GinkgoHelper()
		j := items.Job{
			ID: id, BuildID: "b", StepID: id, Attempt: 1, PipelineID: "p", QueueID: "q", State: s, Version: state.First,
			ScheduledAt: items.Time(time.Date(2026, 12, 4, 9, minute, 0, 0, time.UTC)), UploadOrder: 1,
			ConcurrencyGroup: group, ConcurrencyLimit: limit,
		}
		j.SetQueued()
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
	}
	job := func(ctx SpecContext, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}
	// group reads name once the index shows want members.
	group := func(ctx SpecContext, name string, want int) concurrency.Group {
		GinkgoHelper()
		var g concurrency.Group
		Eventually(func(gm Gomega) {
			var err error
			g, err = s.Group(ctx, name)
			gm.Expect(err).NotTo(HaveOccurred())
			gm.Expect(g.Members).To(HaveLen(want))
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		return g
	}
	member := func(g concurrency.Group, id string) concurrency.Member {
		for _, m := range g.Members {
			if m.JobID == id {
				return m
			}
		}
		Fail("no member " + id)
		return concurrency.Member{}
	}

	It("gives a limiting job a slot and makes it runnable in its queue, and refuses a second over the limit", func(ctx SpecContext) {
		queued(ctx, "g1", "g1-a", state.JobLimiting, 1, 1)
		queued(ctx, "g1", "g1-b", state.JobLimiting, 2, 1)
		g := group(ctx, "g1", 2)
		Expect(s.Acquire(ctx, "g1", member(g, "g1-a"))).To(Succeed())
		a := job(ctx, "g1-a")
		Expect(a.State).To(Equal(state.JobRunnable))
		Expect(a.RunnablePK).To(Equal(items.RunnablePartition("q")))
		Expect(a.LimitedPK).To(BeEmpty())

		Expect(s.Acquire(ctx, "g1", member(g, "g1-b"))).To(MatchError(concurrency.ErrLost))
		Expect(job(ctx, "g1-b").State).To(Equal(state.JobLimiting))

		g = group(ctx, "g1", 1)
		Expect(g.Holders).To(Equal([]string{"g1-a"}))
		Expect(g.Members[0].JobID).To(Equal("g1-b"))
	})

	It("refuses a slot to a job that moved on since it was read", func(ctx SpecContext) {
		queued(ctx, "g2", "g2-a", state.JobLimiting, 1, 1)
		m := member(group(ctx, "g2", 1), "g2-a")
		Expect(s.Wait(ctx, m)).To(Succeed())
		Expect(job(ctx, "g2-a").State).To(Equal(state.JobLimited))
		Expect(s.Wait(ctx, m)).To(MatchError(concurrency.ErrLost))
		Expect(s.Acquire(ctx, "g2", m)).To(MatchError(concurrency.ErrLost))
	})

	It("releases a slot once however often the release is repeated, and leaves out a member that ended", func(ctx SpecContext) {
		queued(ctx, "g3", "g3-a", state.JobLimiting, 1, 2)
		queued(ctx, "g3", "g3-b", state.JobLimiting, 2, 2)
		g := group(ctx, "g3", 2)
		Expect(s.Acquire(ctx, "g3", member(g, "g3-a"))).To(Succeed())
		Expect(s.Acquire(ctx, "g3", member(g, "g3-b"))).To(Succeed())
		for range 2 {
			Expect(s.Release(ctx, "g3", "g3-a")).To(Succeed())
		}
		g = group(ctx, "g3", 0)
		Expect(g.Holders).To(Equal([]string{"g3-b"}))

		queued(ctx, "g3", "g3-c", state.JobCanceled, 3, 2)
		Consistently(func(gm Gomega) {
			g, err := s.Group(ctx, "g3")
			gm.Expect(err).NotTo(HaveOccurred())
			gm.Expect(g.Members).To(BeEmpty())
		}).WithContext(ctx).WithTimeout(time.Second).Should(Succeed())
		Expect(s.Release(ctx, "g3", "g3-c")).To(Succeed())
		Expect(job(ctx, "g3-c").LimitedPK).To(BeEmpty())
		Expect(s.Release(ctx, "never-used", "no-such-job")).To(Succeed())
	})

	It("releases a holder whose job ended without the stream's release, when the group is next read", func(ctx SpecContext) {
		queued(ctx, "g4", "g4-a", state.JobLimiting, 1, 1)
		Expect(s.Acquire(ctx, "g4", member(group(ctx, "g4", 1), "g4-a"))).To(Succeed())
		a := job(ctx, "g4-a")
		_, err := table.Transition(ctx, items.JobKey("g4-a"), a.Version, func(m *store.Mutation) {
			m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished))
		})
		Expect(err).NotTo(HaveOccurred())
		queued(ctx, "g4", "g4-b", state.JobLimiting, 2, 1)
		g := group(ctx, "g4", 1)
		Expect(g.Holders).To(BeEmpty())
		Expect(s.Acquire(ctx, "g4", member(g, "g4-b"))).To(Succeed())
	})

	It("lists each group that has held a slot, by name, a page at a time", func(ctx SpecContext) {
		Eventually(func(g Gomega) {
			names, next, err := s.Groups(ctx, "", 10)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(names).To(Equal([]string{"g1", "g3", "g4"}))
			g.Expect(next).To(BeEmpty())
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		names, next, err := s.Groups(ctx, "", 1)
		Expect(err).NotTo(HaveOccurred())
		Expect(names).To(Equal([]string{"g1"}))
		Expect(next).To(Equal("g1"))
		names, _, err = s.Groups(ctx, next, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(names).To(Equal([]string{"g3", "g4"}))
	})
})
