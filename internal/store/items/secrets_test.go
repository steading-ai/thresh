package items_test

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Secret records in the table", Ordered, Label(testsupport.Integration, testsupport.Req(27), testsupport.Req(31)), func() {
	var (
		table *store.Table
		recs  items.Secrets
		scope secret.Scope
		t0    = time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-secrets")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		recs = items.Secrets{Table: table}
		scope = secret.Scope{Kind: secret.Cluster, ID: testkit.RunName("cluster")}
	})

	It("reads a job's pipeline, cluster and repository, and a job of a deleted pipeline without its repository", Label(testsupport.Req(24)), func(ctx SpecContext) {
		for _, v := range []items.Keyed{
			items.Pipeline{ID: "se-p", Slug: "app", ClusterID: "se-c", Repository: "git@github.com:ivy/app.git", Version: state.First},
			items.Job{ID: "se-j", BuildID: "B", StepID: "s", Attempt: 1, PipelineID: "se-p", ClusterID: "se-c", State: state.JobRunning, Version: state.First},
			items.Job{ID: "se-gone", BuildID: "B", StepID: "s", Attempt: 1, PipelineID: "se-deleted", ClusterID: "se-c", State: state.JobRunning, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		j, err := recs.Job(ctx, "se-j")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(secret.Job{ID: "se-j", PipelineID: "se-p", ClusterID: "se-c", Repository: "git@github.com:ivy/app.git"}))
		j, err = recs.Job(ctx, "se-gone")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(secret.Job{ID: "se-gone", PipelineID: "se-deleted", ClusterID: "se-c"}))
		_, err = recs.Job(ctx, "se-none")
		Expect(err).To(MatchError(secret.ErrNotFound))
	})

	It("begins, finishes, lists and removes a scope's records, refusing to create one whose value was written", func(ctx SpecContext) {
		Expect(recs.Begin(ctx, scope, "B", t0, true)).To(Succeed())
		Expect(recs.Begin(ctx, scope, "B", t0.Add(time.Minute), true)).To(Succeed(), "a write that never finished is begun again")
		receipt, err := store.Receipts{Table: table}.ReceiptWrite(idempotency.Key{Principal: "op", Procedure: "/create", RequestID: "r1"}, [32]byte{}, []byte("B"), t0.Add(time.Hour))
		Expect(err).NotTo(HaveOccurred())
		Expect(recs.Written(ctx, secret.Info{Scope: scope, Key: "B", UpdatedAt: t0.Add(time.Minute)}, receipt)).To(Succeed())
		_, ok, err := store.Receipts{Table: table}.Lookup(ctx, idempotency.Key{Principal: "op", Procedure: "/create", RequestID: "r1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue(), "the receipt lands with the record's write")
		Expect(recs.Begin(ctx, scope, "B", t0, true)).To(MatchError(secret.ErrExists))
		Expect(recs.Begin(ctx, scope, "B", t0.Add(2*time.Minute), false)).To(Succeed(), "a put keeps its record")

		Expect(recs.Begin(ctx, scope, "A", t0, false)).To(Succeed())
		list, err := recs.List(ctx, scope)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(Equal([]secret.Info{
			{Scope: scope, Key: "A", CreatedAt: t0},
			{Scope: scope, Key: "B", CreatedAt: t0.Add(time.Minute), UpdatedAt: t0.Add(time.Minute)},
		}))
		got, err := recs.Info(ctx, scope, "B")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(list[1]))

		Expect(recs.Remove(ctx, scope, "A", nil)).To(Succeed())
		Expect(recs.Remove(ctx, scope, "A", nil)).To(MatchError(secret.ErrNotFound))
		_, err = recs.Info(ctx, scope, "A")
		Expect(err).To(MatchError(secret.ErrNotFound))
		Expect(recs.Written(ctx, secret.Info{Scope: scope, Key: "A", UpdatedAt: t0}, nil)).To(MatchError(secret.ErrNotFound))
		other, err := recs.List(ctx, secret.Scope{Kind: secret.Pipeline, ID: scope.ID})
		Expect(err).NotTo(HaveOccurred())
		Expect(other).To(BeEmpty(), "a pipeline's records are its own")
	})
})
