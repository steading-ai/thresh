package store_test

import (
	"crypto/sha256"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// receiptOf is a receipt for request id under principal, recording
// response.
func receiptOf(r store.Receipts, principal, id, request, response string) (idempotency.Key, idempotency.Write) {
	GinkgoHelper()
	k := idempotency.Key{Principal: principal, Procedure: "/thresh.v1.BuildService/CreateBuild", RequestID: id}
	w, err := r.ReceiptWrite(k, sha256.Sum256([]byte(request)), []byte(response), time.Now().Add(time.Hour))
	Expect(err).NotTo(HaveOccurred())
	return k, w
}

var _ = Describe("A transaction carrying an idempotency receipt", Label(testsupport.Unit, testsupport.Req(8)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("counts the receipt toward the 100-action limit", func(ctx SpecContext) {
		api := &fakeAPI{}
		_, w := receiptOf(store.Receipts{}, "token:t1", "r1", "req", "resp")
		tx := &store.Tx{}
		for i := range store.MaxTxActions {
			tx.Update(jobKey(i), setState("x"), expression.ConditionBuilder{})
		}
		Expect(tx.Receipt(w).Len()).To(Equal(store.MaxTxActions + 1))
		Expect(store.New(api, "t").Write(ctx, tx)).To(MatchError(store.ErrTooManyActions))
		Expect(api.calls).To(BeZero())
	})

	It("adds nothing for no receipt, and refuses a write Receipts didn't make before any call", func(ctx SpecContext) {
		Expect((&store.Tx{}).Receipt(nil).Len()).To(BeZero())
		api := &fakeAPI{}
		tx := (&store.Tx{}).Update(jobKey(1), setState("x"), expression.ConditionBuilder{}).Receipt("not a receipt")
		Expect(store.New(api, "t").Write(ctx, tx)).To(MatchError(ContainSubstring("string is not a receipt Receipts made")))
		Expect(api.calls).To(BeZero())
	})
})

var _ = Describe("Idempotency receipts in the table", Ordered, Label(testsupport.Integration, testsupport.Req(8)), func() {
	var (
		table    *store.Table
		receipts store.Receipts
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-receipts")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		receipts = store.Receipts{Table: table}
	})

	// job creates a job at version 1 and returns its key.
	job := func(ctx SpecContext) store.Key {
		GinkgoHelper()
		j := items.Job{ID: testkit.RunName("job"), State: state.JobRunnable, Version: state.First}
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		return j.Key()
	}
	// move moves the job at key on from version v, with receipt.
	move := func(ctx SpecContext, key store.Key, v state.Version, receipt idempotency.Write) error {
		tx := (&store.Tx{}).
			Update(key, setState(string(state.JobProvisioning)).Set(expression.Name("version"), expression.Value(v.Next())),
				expression.Name("version").Equal(expression.Value(v))).
			Receipt(receipt)
		return table.Write(ctx, tx)
	}
	// cancelledBy asserts that err is the transaction cancelled by the
	// condition of action index.
	cancelledBy := func(err error, index int, action store.Action) {
		GinkgoHelper()
		var txErr *store.TxError
		Expect(errors.As(err, &txErr)).To(BeTrue(), "%v", err)
		Expect(txErr.Index).To(Equal(index))
		Expect(txErr.Action).To(Equal(action))
		Expect(txErr.Code).To(Equal("ConditionalCheckFailed"))
	}
	version := func(ctx SpecContext, key store.Key) string {
		GinkgoHelper()
		it, err := table.Get(ctx, key, true)
		Expect(err).NotTo(HaveOccurred())
		return it["version"].(*types.AttributeValueMemberN).Value
	}

	It("commits a receipt with the mutation it records, and finds its response for a replay", func(ctx SpecContext) {
		key := job(ctx)
		k, w := receiptOf(receipts, "token:t1", testkit.RunName("req"), "create", "created")
		Expect(move(ctx, key, state.First, w)).To(Succeed())
		r, ok, err := receipts.Lookup(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(string(r.Response)).To(Equal("created"))
		Expect(r.Hash).To(Equal(sha256.Sum256([]byte("create"))))

		By("a replay's second receipt for the key fails its transaction, so the mutation isn't applied twice")
		_, again := receiptOf(receipts, "token:t1", k.RequestID, "create", "created")
		cancelledBy(move(ctx, key, state.First.Next(), again), 1, store.ActionPut)
		Expect(version(ctx, key)).To(Equal("2"))
	})

	It("leaves no receipt when the mutation's version condition fails", func(ctx SpecContext) {
		key := job(ctx)
		k, w := receiptOf(receipts, "token:t1", testkit.RunName("req"), "create", "created")
		cancelledBy(move(ctx, key, state.First.Next(), w), 0, store.ActionUpdate)
		_, ok, err := receipts.Lookup(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		Expect(version(ctx, key)).To(Equal("1"))
	})

	It("keeps one request ID's receipts apart under two principals", func(ctx SpecContext) {
		id := testkit.RunName("req")
		k1, w1 := receiptOf(receipts, "token:t1", id, "create", "first")
		k2, w2 := receiptOf(receipts, "token:t2", id, "create", "second")
		Expect(move(ctx, job(ctx), state.First, w1)).To(Succeed())
		Expect(move(ctx, job(ctx), state.First, w2)).To(Succeed())
		for k, want := range map[idempotency.Key]string{k1: "first", k2: "second"} {
			r, ok, err := receipts.Lookup(ctx, k)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue())
			Expect(string(r.Response)).To(Equal(want))
		}
	})
})
