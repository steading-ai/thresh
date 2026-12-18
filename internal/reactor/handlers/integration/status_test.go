package integration_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/github"
	"github.com/steading-ai/thresh/internal/adapters/github/githubtest"
	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a webhook build's commit statuses, from the table's stream", Ordered,
	Label(testsupport.Integration, "status", testsupport.Req(20)), func() {
		var (
			db        *dynamodb.Client
			st        *dynamodbstreams.Client
			submitter *build.Submitter
			cancels   *cancel.Service
			gh        *githubtest.Server
		)

		BeforeAll(func(ctx SpecContext) {
			endpoints := stack.Use(ctx)
			cfg := aws.Config{
				Region:      devstack.Region,
				Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
		})

		// Each spec gets its own table, a pipeline of the repository the app
		// is installed on whose build waits at a block step, and the shim
		// feeding the DAG, cancel and status handlers, as cmd/reactor
		// registers them, with every batch delivered twice (R20).
		BeforeEach(func(ctx SpecContext) {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-status")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			table := store.New(db, def.Name)

			svc := &config.Service{Store: items.Config{Table: table}}
			c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "default", Default: true, Template: config.Template{
				Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
			}}, nil)
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "app", Repository: "git@github.com:ivy/app.git", DefaultBranch: "main", Steps: "steps:\n  - block: hold\n"}, nil)
			Expect(err).NotTo(HaveOccurred())

			key, err := rsa.GenerateKey(rand.Reader, 2048)
			Expect(err).NotTo(HaveOccurred())
			gh = githubtest.New("1234", &key.PublicKey, map[string]int64{"ivy/app": 42})
			DeferCleanup(gh.Close)

			submitter = &build.Submitter{Store: items.Submissions{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
			cancels = &cancel.Service{Store: items.Builds{Table: table}}
			evaluator := &build.Evaluator{Store: items.Builds{Table: table}}
			reg := &reactor.Registry{}
			handlers.DAG(reg, evaluator)
			handlers.Cancel(reg, cancels, evaluator)
			handlers.Status(reg, &status.Service{
				GitHub:    &github.App{ID: "1234", Key: key, BaseURL: gh.URL, HTTP: gh.Client()},
				Pipelines: items.Config{Table: table},
				Builds:    items.Builds{Table: table},
			})
			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = true
			shim := streams.New(cfg, aws.ToString(out.Table.LatestStreamArn), "pk", st, nil, &invoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
			runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { stop(); <-done })
		})

		// states are the distinct commit states posted, in order: each
		// record is delivered twice, and posting a state again repeats it.
		states := func() []string {
			var out []string
			for _, p := range gh.Statuses() {
				if len(out) == 0 || out[len(out)-1] != p.State {
					out = append(out, p.State)
				}
			}
			return out
		}

		It("posts pending at the build's commit when it's created, then error when it's canceled", func(ctx SpecContext) {
			b, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Commit: "c0ffee", Source: build.SourceWebhook})
			Expect(err).NotTo(HaveOccurred())
			Eventually(states).WithTimeout(60 * time.Second).Should(Equal([]string{status.Pending}))
			Expect(cancels.CancelBuild(ctx, b.BuildID, build.Cancel{Reason: "spec"}, nil)).To(Succeed())
			Eventually(states).WithTimeout(60 * time.Second).Should(Equal([]string{status.Pending, status.Error}))
			// Each transition posts once, and once more when its record is
			// redelivered.
			transitions := 0
			for i, p := range gh.Statuses() {
				if i == 0 || p.State != gh.Statuses()[i-1].State || p.Description != gh.Statuses()[i-1].Description {
					transitions++
				}
			}
			Expect(len(gh.Statuses())).To(BeNumerically("<=", 2*transitions))
			last := gh.Statuses()[len(gh.Statuses())-1]
			Expect(last).To(Equal(githubtest.Posted{Repo: "ivy/app", SHA: "c0ffee", State: status.Error, Description: "Canceled", Context: "thresh/app"}))
		})

		It("leaves a newer build's status when an older build of the same commit is canceled", func(ctx SpecContext) {
			push, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Commit: "c0ffee", Branch: "feature", Source: build.SourceWebhook})
			Expect(err).NotTo(HaveOccurred())
			Eventually(states).WithTimeout(60 * time.Second).Should(Equal([]string{status.Pending}))
			_, err = submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Commit: "c0ffee", Branch: "feature", Source: build.SourceWebhook, Env: map[string]string{build.EnvPullRequest: "212"}})
			Expect(err).NotTo(HaveOccurred())
			posted := func() int { return len(gh.Statuses()) }
			Eventually(posted).WithTimeout(60*time.Second).Should(BeNumerically(">", 2), "the pull request's build posts its own pending")
			Expect(cancels.CancelBuild(ctx, push.BuildID, build.Cancel{Reason: "build #2 of branch feature superseded it"}, nil)).To(Succeed())
			Consistently(states).WithTimeout(10*time.Second).Should(Equal([]string{status.Pending}), "the push build's Canceled is never posted")
		})

		It("posts nothing for a build submitted through the API", func(ctx SpecContext) {
			b, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Commit: "c0ffee"})
			Expect(err).NotTo(HaveOccurred())
			Expect(cancels.CancelBuild(ctx, b.BuildID, build.Cancel{Reason: "spec"}, nil)).To(Succeed())
			Consistently(gh.Statuses).WithTimeout(5 * time.Second).Should(BeEmpty())
		})
	})
