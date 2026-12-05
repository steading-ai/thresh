package items_test

import (
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Annotations in the table", Ordered, Label(testsupport.Integration, testsupport.Req(7), testsupport.Op("annotations.create"), testsupport.Op("annotations.remove")), func() {
	var (
		table *store.Table
		s     items.Annotations
		svc   *annotation.Service
		a1    = annotation.Caller{JobID: "an-a1"}
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-annotations")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		s = items.Annotations{Table: table}
		svc = &annotation.Service{Store: s}
		it, err := items.Encode(items.Job{ID: "an-a1", BuildID: "an-A", StepID: "s", Attempt: 1, PipelineID: "p", QueueID: "q", State: state.JobRunning, Version: state.First, EnvID: "env-an-a1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		it, err = items.Encode(items.Environment{ID: "env-an-a1", JobID: "an-a1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
	})

	It("reads a job's build and an environment's job, and reports what isn't there as not found", func(ctx SpecContext) {
		j, err := s.Job(ctx, "an-a1")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(annotation.Job{ID: "an-a1", BuildID: "an-A"}))
		id, err := s.EnvJob(ctx, "env-an-a1")
		Expect(err).NotTo(HaveOccurred())
		Expect(id).To(Equal("an-a1"))
		_, err = s.Job(ctx, "nope")
		Expect(err).To(MatchError(annotation.ErrNotFound))
		_, err = s.Get(ctx, annotation.Key{BuildID: "an-A", Context: "nope"})
		Expect(err).To(MatchError(annotation.ErrNotFound))
	})

	It("stores a body of exactly 1 MiB across items, shrinks it, and removes every part", func(ctx SpecContext) {
		k := annotation.Key{BuildID: "an-A", Context: "big"}
		// Multi-byte characters put the parts' boundaries inside them.
		big := strings.Repeat("é", annotation.MaxBody/2)
		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: big, Context: "big", Style: annotation.StyleWarning})).To(Succeed())
		a, err := s.Get(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Body).To(Equal(big))
		Expect(a.Style).To(Equal(annotation.StyleWarning))
		for n := 1; n < 4; n++ {
			_, err := table.Get(ctx, items.AnnotationPartKey(k, n), true)
			Expect(err).NotTo(HaveOccurred(), "part %d", n)
		}

		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: "small", Context: "big"})).To(Succeed())
		a, err = s.Get(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Body).To(Equal("small"))
		for n := 1; n < 4; n++ {
			_, err := table.Get(ctx, items.AnnotationPartKey(k, n), true)
			Expect(err).To(MatchError(store.ErrNotFound), "part %d outlived the body that needed it", n)
		}

		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: big[:400<<10], Context: "big"})).To(Succeed())
		Expect(svc.Remove(ctx, a1, "an-a1", "big", annotation.ScopeBuild)).To(Succeed())
		_, err = s.Get(ctx, k)
		Expect(err).To(MatchError(annotation.ErrNotFound))
		_, err = table.Get(ctx, items.AnnotationPartKey(k, 1), true)
		Expect(err).To(MatchError(store.ErrNotFound))
	})

	It("keeps build and job scopes apart, and lists the build's annotations whole", func(ctx SpecContext) {
		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: "build", Context: "c#1"})).To(Succeed())
		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: "job", Context: "c#1", Scope: annotation.ScopeJob, Priority: 9})).To(Succeed())
		long := strings.Repeat("x", 300<<10)
		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: long, Context: "long", Priority: 1})).To(Succeed())
		as, err := svc.List(ctx, "an-A")
		Expect(err).NotTo(HaveOccurred())
		Expect(as).To(HaveLen(3))
		Expect(as[0].Body).To(Equal("job"))
		Expect(as[0].JobID).To(Equal("an-a1"))
		Expect(as[1].Body).To(Equal("build"))
		Expect(as[1].JobID).To(BeEmpty())
		Expect(as[2].Body).To(Equal(long))
		Expect(as[2].UpdatedAt).To(BeTemporally("~", time.Now(), time.Minute))
	})

	It("conditions each write on the version it read, so concurrent appends all land", func(ctx SpecContext) {
		Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: "<", Context: "race"})).To(Succeed())
		first, err := s.Get(ctx, annotation.Key{BuildID: "an-A", Context: "race"})
		Expect(err).NotTo(HaveOccurred())
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				defer GinkgoRecover()
				Expect(svc.Create(ctx, a1, "an-a1", annotation.Create{Body: "x", Context: "race", Append: true})).To(Succeed())
			})
		}
		wg.Wait()
		a, err := s.Get(ctx, annotation.Key{BuildID: "an-A", Context: "race"})
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Body).To(Equal("<xxxxxx"))
		Expect(a.Version).To(Equal(first.Version + 6))

		stale := a
		stale.Version--
		Expect(s.Put(ctx, a, stale)).To(MatchError(annotation.ErrConflict))
		Expect(s.Delete(ctx, stale)).To(MatchError(annotation.ErrConflict))
	})
})
