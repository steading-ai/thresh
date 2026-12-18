package items_test

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Pipeline schedules in the table", Ordered, Label(testsupport.Integration, testsupport.Req(30)), func() {
	var s items.Schedules

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-schedules")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		s = items.Schedules{Table: store.New(db, def.Name)}
	})

	It("keeps a pipeline's schedules apart from another's, writes each at its epoch, and deletes one once", func(ctx SpecContext) {
		at := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
		sc := schedule.Schedule{ID: "S1", PipelineID: "P1", Label: "Nightly", Cronline: "17 9 * * *", Env: map[string]string{"A": "1"}, Enabled: true, Epoch: 1, CreatedAt: at, UpdatedAt: at}
		Expect(s.Put(ctx, sc, 0, nil)).To(Succeed())
		Expect(s.Put(ctx, sc, 0, nil)).To(MatchError(schedule.ErrStale), "a create of one that exists")
		Expect(s.Put(ctx, schedule.Schedule{ID: "S2", PipelineID: "P2", Label: "x", Cronline: "@daily", Epoch: 1, CreatedAt: at, UpdatedAt: at}, 0, nil)).To(Succeed())
		Expect(s.Schedule(ctx, "P1", "S1")).To(Equal(sc))
		_, err := s.Schedule(ctx, "P2", "S1")
		Expect(err).To(MatchError(schedule.ErrNotFound))
		Expect(s.PipelineScheduleIDs(ctx, "P1")).To(Equal([]string{"S1"}))

		up := sc
		up.Epoch, up.Enabled = 2, false
		Expect(s.Put(ctx, up, 1, nil)).To(Succeed())
		Expect(s.Put(ctx, up, 1, nil)).To(MatchError(schedule.ErrStale), "an update read at an epoch since moved")
		Expect(s.Schedule(ctx, "P1", "S1")).To(Equal(up))

		Expect(s.Delete(ctx, "P1", "S1", nil)).To(Succeed())
		Expect(s.Delete(ctx, "P1", "S1", nil)).To(MatchError(schedule.ErrNotFound))
		Expect(s.Put(ctx, up, 2, nil)).To(MatchError(schedule.ErrNotFound), "an update of one deleted since")
		Expect(s.Schedules(ctx, "P1")).To(BeEmpty())
	})
})
