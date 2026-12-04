package items_test

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Unplaced jobs in the table", Ordered, Label(testsupport.Integration, testsupport.Req(14)), func() {
	var (
		table *store.Table
		tg    items.Targeting
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-targeting")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		tg = items.Targeting{Table: table}
	})

	// unplaced writes a waiting job no queue matched in cluster, with its
	// marker, and returns its ID.
	unplaced := func(ctx SpecContext, cluster string) string {
		GinkgoHelper()
		j := items.Job{ID: testkit.RunName("job"), BuildID: "b", StepID: "s", Attempt: 1, State: state.JobWaiting, Version: state.First}
		for _, v := range items.PlacedJob(j, cluster, targeting.Placement{Rules: targeting.Rules{"os": "windows"}, Reason: "no queue"}) {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		return j.ID
	}

	job := func(ctx SpecContext, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}

	marked := func(ctx SpecContext, cluster, id string) bool {
		GinkgoHelper()
		_, err := table.Get(ctx, items.UnplacedJobKey(cluster, id), true)
		if err == nil {
			return true
		}
		Expect(err).To(MatchError(store.ErrNotFound))
		return false
	}

	It("lists a cluster's unplaced jobs with their rules, places one once, and refuses a second placement as stale", func(ctx SpecContext) {
		cluster := testkit.RunName("c")
		id := unplaced(ctx, cluster)
		got, err := tg.Unplaced(ctx, cluster)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal([]targeting.Unplaced{{JobID: id, Rules: targeting.Rules{"os": "windows"}, Version: state.First}}))

		Expect(tg.Place(ctx, cluster, got[0], "q1")).To(Succeed())
		j := job(ctx, id)
		Expect(j.QueueID).To(Equal("q1"))
		Expect(j.WaitReason).To(BeEmpty())
		Expect(j.Version).To(Equal(state.First.Next()))
		Expect(marked(ctx, cluster, id)).To(BeFalse())

		Expect(tg.Place(ctx, cluster, got[0], "q2")).To(MatchError(targeting.ErrStale))
		Expect(job(ctx, id).QueueID).To(Equal("q1"))
	})

	It("never places a job that ended unplaced, and forgets its marker", func(ctx SpecContext) {
		cluster := testkit.RunName("c")
		id := unplaced(ctx, cluster)
		got, err := tg.Unplaced(ctx, cluster)
		Expect(err).NotTo(HaveOccurred())
		_, err = table.Transition(ctx, items.JobKey(id), state.First, func(m *store.Mutation) {
			m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobCanceled))
		})
		Expect(err).NotTo(HaveOccurred())

		stale := got[0]
		stale.Version = state.First.Next()
		Expect(tg.Place(ctx, cluster, stale, "q1")).To(MatchError(targeting.ErrStale), "a canceled job is never placed, even at its version")
		Expect(job(ctx, id).QueueID).To(BeEmpty())

		got, err = tg.Unplaced(ctx, cluster)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeEmpty())
		Expect(marked(ctx, cluster, id)).To(BeFalse())
		_, waiting, err := tg.Waiting(ctx, id)
		Expect(err).NotTo(HaveOccurred())
		Expect(waiting).To(BeFalse(), "an ended job no longer waits")
	})

	It("reads a cluster's queues as they are the moment after they are written, and a waiting job", func(ctx SpecContext) {
		svc := &config.Service{Store: items.Config{Table: table}}
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: testkit.RunName("c")}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{
			ClusterID: c.ID, Key: "mac", Default: true,
			Template: config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}},
		}, nil)
		Expect(err).NotTo(HaveOccurred())
		q.Template.Tags = map[string]string{"os": "macos"}
		q, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		got, err := tg.Cluster(ctx, c.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Queues).To(ConsistOf(q))

		id := unplaced(ctx, c.ID)
		u, waiting, err := tg.Waiting(ctx, id)
		Expect(err).NotTo(HaveOccurred())
		Expect(waiting).To(BeTrue())
		Expect(u).To(Equal(targeting.Unplaced{JobID: id, Rules: targeting.Rules{"os": "windows"}, Version: state.First}))
		_, waiting, err = tg.Waiting(ctx, "no-such-job")
		Expect(err).NotTo(HaveOccurred())
		Expect(waiting).To(BeFalse())
	})
})
