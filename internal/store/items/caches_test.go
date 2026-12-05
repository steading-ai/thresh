package items_test

import (
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Cache entries in the table", Ordered, Label(testsupport.Integration, testsupport.Req(7), testsupport.Op("cache.entry.retrieve"), testsupport.Op("cache.entry.commit")), func() {
	var (
		table *store.Table
		svc   *cache.Service
		now   time.Time
	)
	// m and o are a mandatory and an optional key part.
	m := func(v string) cache.KeyPart { return cache.KeyPart{Value: v, Mandatory: true} }
	o := func(v string) cache.KeyPart { return cache.KeyPart{Value: v} }
	save := func(ctx SpecContext, jobID string, a cache.Address, c string) cache.Upload {
		GinkgoHelper()
		u, err := svc.Create(ctx, jobID, "~", cache.Create{Address: a, Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat(c, 64), FileSize: 9, Compression: "zip"}}})
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Commit(ctx, jobID, "~", u.ID)).To(Succeed())
		return u
	}

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-caches")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		now = time.Now().UTC().Truncate(time.Second)
		svc = &cache.Service{Store: items.Caches{Table: table}, Now: func() time.Time { return now }}
		for _, v := range []items.Keyed{
			items.Pipeline{ID: "ca-pa", Slug: "app", ClusterID: "ca-cl"},
			items.Pipeline{ID: "ca-pb", Slug: "other", ClusterID: "ca-cl"},
			items.Job{ID: "ca-a", BuildID: "B", StepID: "s", Attempt: 1, PipelineID: "ca-pa", State: state.JobRunning, Version: state.First},
			items.Job{ID: "ca-b", BuildID: "C", StepID: "s", Attempt: 1, PipelineID: "ca-pb", State: state.JobRunning, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
	})

	It("reads a job's pipeline and its cluster", func(ctx SpecContext) {
		j, err := items.Caches{Table: table}.Job(ctx, "ca-a")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(cache.Job{ID: "ca-a", PipelineID: "ca-pa", PipelineSlug: "app", ClusterID: "ca-cl"}))
		_, err = items.Caches{Table: table}.Job(ctx, "none")
		Expect(err).To(MatchError(cache.ErrNotFound))
	})

	It("commits once, answers a repeated commit, and lets the last commit win", Label(testsupport.Req(8)), func(ctx SpecContext) {
		a := cache.Address{Paths: []string{"node_modules"}, Key: []cache.KeyPart{m("deps"), o("x")}}
		first := save(ctx, "ca-a", a, "a")
		Expect(svc.Commit(ctx, "ca-a", "~", first.ID)).To(Succeed())
		second := save(ctx, "ca-a", a, "b")
		Expect(svc.Commit(ctx, "ca-a", "~", first.ID)).To(Succeed())
		e, err := svc.Peek(ctx, "ca-a", "~", a)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.UploadID).To(Equal(second.ID))
		Expect(e.Digest).To(Equal(strings.Repeat("b", 64)))
		Expect(e.Values()).To(Equal([]string{"deps", "x"}))
		Expect(e.Key[0].Mandatory).To(BeTrue())
		Expect(e.ExpiresAt).To(Equal(now.Add(cache.DefaultRetention)))
	})

	It("falls back over a range of the scope's entries, and keeps pipelines apart", Label(testsupport.Req(25)), func(ctx SpecContext) {
		save(ctx, "ca-a", cache.Address{Paths: []string{"vendor"}, Key: []cache.KeyPart{m("gems"), o("old")}}, "c")
		save(ctx, "ca-a", cache.Address{Paths: []string{"vendor"}, Key: []cache.KeyPart{m("gemsx"), o("old")}}, "d")
		save(ctx, "ca-a", cache.Address{Paths: []string{"vendor", "bin"}, Key: []cache.KeyPart{m("gems"), o("old")}}, "e")
		hit, _, err := svc.Retrieve(ctx, "ca-a", "~", cache.Address{Paths: []string{"vendor"}, Key: []cache.KeyPart{m("gems"), o("new")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(hit.Fallback).To(BeTrue())
		Expect(hit.Values()).To(Equal([]string{"gems", "old"}))
		Expect(hit.Digest).To(Equal(strings.Repeat("c", 64)))
		_, _, err = svc.Retrieve(ctx, "ca-b", "~", cache.Address{Paths: []string{"vendor"}, Key: []cache.KeyPart{m("gems"), o("new")}})
		Expect(err).To(MatchError(cache.ErrEntryNotFound))
	})

	It("expires and confirms under the upload ID guard", Label(testsupport.Op("cache.entry.expire"), testsupport.Op("cache.entry.confirm")), func(ctx SpecContext) {
		a := cache.Address{Paths: []string{"target"}, Key: []cache.KeyPart{m("cargo")}}
		u := save(ctx, "ca-a", a, "f")
		now = now.Add(time.Hour)
		Expect(svc.Confirm(ctx, "ca-a", "~", a, "other")).To(Succeed())
		e, err := svc.Peek(ctx, "ca-a", "~", a)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.ExpiresAt).To(Equal(now.Add(-time.Hour).Add(cache.DefaultRetention)))
		Expect(svc.Confirm(ctx, "ca-a", "~", a, u.ID)).To(Succeed())
		e, err = svc.Peek(ctx, "ca-a", "~", a)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.ExpiresAt).To(Equal(now.Add(cache.DefaultRetention)))
		Expect(svc.Expire(ctx, "ca-b", "~", a, "")).To(BeFalse())
		Expect(svc.Expire(ctx, "ca-a", "~", a, "other")).To(BeFalse())
		Expect(svc.Expire(ctx, "ca-a", "~", a, u.ID)).To(BeTrue())
		Expect(svc.Expire(ctx, "ca-a", "~", a, u.ID)).To(BeFalse())
	})
})
