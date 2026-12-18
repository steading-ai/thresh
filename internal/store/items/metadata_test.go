package items_test

import (
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Build meta-data in the table", Ordered, Label(testsupport.Integration, testsupport.Req(7)), func() {
	var (
		table *store.Table
		s     items.MetaDataStore
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-metadata")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		s = items.MetaDataStore{Table: table}
		for _, j := range []items.Job{
			{ID: "m-a1", BuildID: "m-A", StepID: "s", Attempt: 1, PipelineID: "p", QueueID: "q", State: state.JobRunning, Version: state.First, EnvID: "env-m-a1"},
		} {
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		it, err := items.Encode(items.Environment{ID: "env-m-a1", JobID: "m-a1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
	})

	It("reads a job's build and an environment's job, and reports what isn't there as not found", Label(testsupport.Op("metadata.get")), func(ctx SpecContext) {
		j, err := s.Job(ctx, "m-a1")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(metadata.Job{ID: "m-a1", BuildID: "m-A", EnvID: "env-m-a1"}))
		id, err := s.EnvJob(ctx, "env-m-a1")
		Expect(err).NotTo(HaveOccurred())
		Expect(id).To(Equal("m-a1"))
		_, err = s.Job(ctx, "nope")
		Expect(err).To(MatchError(metadata.ErrNotFound))
		_, err = s.EnvJob(ctx, "nope")
		Expect(err).To(MatchError(metadata.ErrNotFound))
	})

	It("reads the build that triggered a build, for meta-data and artifacts alike", Label(testsupport.Op("metadata.get"), testsupport.Op("artifacts.search"), testsupport.Req(25)), func(ctx SpecContext) {
		for _, b := range []items.Build{
			{ID: "m-P", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First},
			{ID: "m-C", PipelineID: "p", Number: 2, State: state.BuildRunning, Version: state.First, TriggeredFromBuild: "m-P", TriggeredFromJob: "m-p1", TriggerDepth: 1},
		} {
			it, err := items.Encode(b)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		as := items.Artifacts{Table: table}
		for _, c := range []struct{ build, parent string }{{"m-C", "m-P"}, {"m-P", ""}} {
			Expect(s.ParentBuild(ctx, c.build)).To(Equal(c.parent))
			Expect(as.ParentBuild(ctx, c.build)).To(Equal(c.parent))
		}
		_, err := s.ParentBuild(ctx, "nope")
		Expect(err).To(MatchError(metadata.ErrNotFound))
		_, err = as.ParentBuild(ctx, "nope")
		Expect(err).To(MatchError(artifact.ErrNotFound))
	})

	It("sets, replaces and reads values, and lists only the build's keys", Label(testsupport.Op("metadata.set"), testsupport.Op("metadata.keys")), func(ctx SpecContext) {
		Expect(s.Set(ctx, "m-A", []metadata.Entry{{Key: "release", Value: "1"}})).To(Succeed())
		Expect(s.Set(ctx, "m-A", []metadata.Entry{{Key: "release", Value: "1.2.3\n"}, {Key: metadata.CommitKey, Value: "commit abc"}})).To(Succeed())
		Expect(s.Set(ctx, "m-other", []metadata.Entry{{Key: "elsewhere", Value: "x"}})).To(Succeed())
		v, err := s.Get(ctx, "m-A", "release")
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(Equal("1.2.3\n"))
		_, err = s.Get(ctx, "m-A", "missing")
		Expect(err).To(MatchError(metadata.ErrNotFound))
		keys, err := s.Keys(ctx, "m-A")
		Expect(err).NotTo(HaveOccurred())
		Expect(keys).To(Equal([]string{metadata.CommitKey, "release"}))
	})

	It("writes a batch of the largest size, with a key and a value at their limits, in one transaction", Label(testsupport.Op("metadata.set_batch")), func(ctx SpecContext) {
		es := make([]metadata.Entry, metadata.MaxBatch)
		for i := range es {
			es[i] = metadata.Entry{Key: fmt.Sprintf("k%03d", i), Value: "v"}
		}
		es[0].Value = strings.Repeat("v", metadata.MaxValue)
		es[1].Key = strings.Repeat("k", metadata.MaxKey)
		Expect(s.Set(ctx, "m-batch", es)).To(Succeed())
		keys, err := s.Keys(ctx, "m-batch")
		Expect(err).NotTo(HaveOccurred())
		Expect(keys).To(HaveLen(metadata.MaxBatch))
		v, err := s.Get(ctx, "m-batch", "k000")
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(HaveLen(metadata.MaxValue))
		v, err = s.Get(ctx, "m-batch", es[1].Key)
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(Equal("v"))
	})
})
