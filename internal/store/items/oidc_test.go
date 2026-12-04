package items_test

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("A job's OIDC claims in the table", Ordered, Label(testsupport.Integration, testsupport.Req(26), testsupport.Op("oidc.token")), func() {
	var s items.OIDC

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-oidc")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table := store.New(db, def.Name)
		s = items.OIDC{Table: table}
		for _, v := range []items.Keyed{
			items.Pipeline{ID: "o-p", Slug: "app", Repository: "r", ClusterID: "o-c", Version: state.First, OIDCAudiences: []string{"sts.amazonaws.com"}},
			items.Build{ID: "o-b", PipelineID: "o-p", Number: 42, Branch: "main", Commit: "abc", Version: state.First},
			items.Step{ID: "o-s", BuildID: "o-b", Definition: `{"kind":"command","key":"deploy"}`},
			items.Cluster{ID: "o-c", Name: "default", Version: state.First},
			items.Queue{ID: "o-q", ClusterID: "o-c", QueueKey: "linux", Version: state.First},
			items.Environment{ID: "o-e", JobID: "o-j", AgentID: "o-a"},
			items.Agent{ID: "o-a", EnvID: "o-e", MetaData: []string{"queue=linux", "os=linux", "bare"}, Version: state.First},
			items.Job{ID: "o-j", BuildID: "o-b", StepID: "o-s", Attempt: 1, PipelineID: "o-p", ClusterID: "o-c", QueueID: "o-q", EnvID: "o-e", State: state.JobRunning, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
	})

	It("reads what a token asserts from the job's records, and reports a missing job as not found", func(ctx SpecContext) {
		j, err := s.Job(ctx, "o-j")
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(oidc.Job{
			ID: "o-j", PipelineID: "o-p", PipelineSlug: "app",
			BuildID: "o-b", BuildNumber: 42, BuildBranch: "main", BuildCommit: "abc", BuildSource: items.BuildSource,
			StepKey: "deploy", AgentID: "o-a", ClusterID: "o-c", ClusterName: "default", QueueID: "o-q", QueueKey: "linux",
			AgentTags: map[string]string{"queue": "linux", "os": "linux"}, Audiences: []string{"sts.amazonaws.com"},
		}))
		_, err = s.Job(ctx, "nope")
		Expect(err).To(MatchError(oidc.ErrNotFound))
	})
})
