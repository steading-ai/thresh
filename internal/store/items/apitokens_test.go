package items_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/idempotency/storetest"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// stackDB returns a client of the stack's DynamoDB.
func stackDB(ctx context.Context) *dynamodb.Client {
	GinkgoHelper()
	e := stack.Use(ctx)
	return dynamodb.NewFromConfig(aws.Config{
		Region:      devstack.Region,
		Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
	}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
}

var _ = Describe("Native API tokens in the table", Ordered, Label(testsupport.Integration, testsupport.Req(31)), func() {
	var (
		db    *dynamodb.Client
		name  string
		svc   *apitoken.Service
		table *store.Table
	)

	BeforeAll(func(ctx SpecContext) {
		db = stackDB(ctx)
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-tokens")
		name = def.Name
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, name)
		svc = &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
	})

	It("verifies an issued token as it was issued, until it is revoked", func(ctx SpecContext) {
		t, bearer, err := svc.Issue(ctx, apitoken.Token{
			Description: "ci", Scope: apitoken.Submit, Pipelines: []string{"web", "api"}, ExpiresAt: time.Now().Add(time.Hour),
		}, nil)
		Expect(err).NotTo(HaveOccurred())
		got, err := svc.Verify(ctx, bearer)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.ID).To(Equal(t.ID))
		Expect(got.Scope).To(Equal(apitoken.Submit))
		Expect(got.Pipelines).To(Equal([]string{"api", "web"}))
		Expect(got.ExpiresAt).To(Equal(t.ExpiresAt))
		Expect(svc.Store.Get(ctx, t.ID)).To(Equal(t))

		revoked, err := svc.Revoke(ctx, t.ID, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.Verify(ctx, bearer)
		Expect(err).To(MatchError(apitoken.ErrRevoked))
		Expect(svc.Store.Get(ctx, t.ID)).To(HaveField("RevokedAt", revoked.RevokedAt))
		Expect(svc.Store.Revoke(ctx, t.ID, time.Now(), nil)).To(MatchError(apitoken.ErrRevoked))
		_, err = svc.Store.Get(ctx, "nope")
		Expect(err).To(MatchError(apitoken.ErrNotFound))
	})

	It("refuses as unknown a credential of another kind with the same hash", func(ctx SpecContext) {
		job, err := creds.Opaque(creds.PrefixJob)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.Credentials{Table: table}.Create(ctx, creds.Record{Hash: creds.Hash(job), Kind: creds.KindJob, JobID: "j"})).To(Succeed())
		_, err = items.APITokens{Table: table}.ByHash(ctx, creds.Hash(job))
		Expect(err).To(MatchError(apitoken.ErrUnknown))
	})

	It("lists tokens newest first, a page at a time", func(ctx SpecContext) {
		var want []string
		for i := range 5 {
			t, _, err := svc.Issue(ctx, apitoken.Token{Description: fmt.Sprint(i), Scope: apitoken.Read}, nil)
			Expect(err).NotTo(HaveOccurred())
			want = append([]string{t.ID}, want...)
			time.Sleep(2 * time.Millisecond)
		}
		_, err := svc.Revoke(ctx, want[1], nil)
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			var got []string
			after := ""
			for {
				page, next, err := svc.List(ctx, false, after, 2)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(len(page)).To(BeNumerically("<=", 2))
				for _, t := range page {
					got = append(got, t.ID)
				}
				if next == "" {
					break
				}
				after = next
			}
			g.Expect(got).To(ContainElements(want[0], want[2], want[3], want[4]))
			g.Expect(got).NotTo(ContainElement(want[1]))
			g.Expect(strings.Join(got, ",")).To(ContainSubstring(strings.Join([]string{want[0], want[2], want[3], want[4]}, ",")))
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
	})

	It("bounds the index pages one listing reads, resuming after the last token it read", func(ctx SpecContext) {
		Eventually(func(g Gomega) {
			page, _, err := svc.List(ctx, false, "", 1)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(page).NotTo(BeEmpty())
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		for range 20 {
			t, _, err := svc.Issue(ctx, apitoken.Token{Description: "revoked", Scope: apitoken.Read}, nil)
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.Revoke(ctx, t.ID, nil)
			Expect(err).NotTo(HaveOccurred())
		}
		Eventually(func(g Gomega) {
			page, next, err := svc.List(ctx, false, "", 1)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(page).To(BeEmpty(), "eight pages of two revoked tokens each, and no more")
			g.Expect(next).NotTo(BeEmpty())
			for page, next, err = svc.List(ctx, false, next, 1); len(page) == 0 && next != ""; page, next, err = svc.List(ctx, false, next, 1) {
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(page).To(HaveLen(1), "resuming reaches the unrevoked tokens before them")
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
	})

	It("stores no token anywhere in the table, only its hash", Label(testsupport.Req(27)), func(ctx SpecContext) {
		var bearers []string
		for _, s := range []apitoken.Scope{apitoken.Read, apitoken.Submit, apitoken.Operate} {
			t, bearer, err := svc.Issue(ctx, apitoken.Token{Description: "scan", Scope: s}, nil)
			Expect(err).NotTo(HaveOccurred())
			bearers = append(bearers, bearer)
			if s == apitoken.Operate {
				_, err := svc.Revoke(ctx, t.ID, nil)
				Expect(err).NotTo(HaveOccurred())
			}
		}
		var dump strings.Builder
		in := &dynamodb.ScanInput{TableName: aws.String(name), ConsistentRead: aws.Bool(true)}
		for {
			page, err := db.Scan(ctx, in)
			Expect(err).NotTo(HaveOccurred())
			for _, it := range page.Items {
				fmt.Fprintf(&dump, "%#v\n", it)
				for _, v := range it {
					fmt.Fprintf(&dump, "%v\n", v)
				}
			}
			if len(page.LastEvaluatedKey) == 0 {
				break
			}
			in.ExclusiveStartKey = page.LastEvaluatedKey
		}
		for _, b := range bearers {
			Expect(dump.String()).NotTo(ContainSubstring(strings.TrimPrefix(b, apitoken.Prefix)))
			Expect(dump.String()).To(ContainSubstring(creds.Hash(b)))
		}
	})
})

// receiptSubject runs Workshop's idempotency store conformance suite on
// items.Receipts, in the stack's table, with each effect a counter item.
func receiptSubject(ctx context.Context) storetest.Subject {
	table := store.New(stackDB(ctx), defs.Thresh.Name)
	run := testkit.RunName("receipts")
	counter := func(effect string) store.Key { return store.Key{PK: "SPEC#" + run + "#" + effect, SK: "COUNTER"} }
	add := func(tx *store.Tx, receipt idempotency.Write) {
		if receipt != nil {
			tx.Put(receipt.(store.Item), expression.AttributeNotExists(expression.Name("pk")))
		}
	}
	return storetest.Subject{
		Store: items.Receipts{Table: table},
		Commit: func(ctx context.Context, receipt idempotency.Write, effect string) error {
			tx := new(store.Tx)
			add(tx, receipt)
			tx.Update(counter(effect), expression.Add(expression.Name("n"), expression.Value(1)), expression.ConditionBuilder{})
			return table.Write(ctx, tx)
		},
		CommitFailing: func(ctx context.Context, receipt idempotency.Write) error {
			tx := new(store.Tx)
			add(tx, receipt)
			tx.ConditionCheck(counter("never-written"), expression.AttributeExists(expression.Name("pk")))
			return table.Write(ctx, tx)
		},
		Count: func(ctx context.Context, effect string) (int, error) {
			it, err := table.Get(ctx, counter(effect), true)
			if errors.Is(err, store.ErrNotFound) {
				return 0, nil
			}
			if err != nil {
				return 0, err
			}
			n, ok := it["n"].(*types.AttributeValueMemberN)
			if !ok {
				return 0, fmt.Errorf("counter %s has no n", counter(effect))
			}
			var count int
			_, err = fmt.Sscan(n.Value, &count)
			return count, err
		},
	}
}

var _ = storetest.Describe("items.Receipts", Label(testsupport.Integration, testsupport.Req(8)), receiptSubject)
