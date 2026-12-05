package integration_test

import (
	"context"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// The pipelines every spec's table holds, by slug, with their steps.
var triggerPipelines = map[string]string{
	// passes: its one trigger step is asynchronous, so it finishes once
	// leaf's build exists, and the build passes.
	"passes": "steps:\n  - trigger: leaf\n    async: true\n",
	// fails: its one trigger step names no pipeline.
	"fails": "steps:\n  - trigger: nope\n",
	// holds: its build waits at a block step until it is canceled.
	"holds": "steps:\n  - block: hold\n",
	// self triggers itself, synchronously.
	"self": "steps:\n  - trigger: self\n",
	"leaf": "steps:\n  - command: leaf\n",
}

// maxDepth is the deployment's trigger depth limit in these specs.
const triggerDepth = 3

var _ = Describe("trigger steps run from the table's stream", Ordered,
	Label(testsupport.Integration, "trigger", testsupport.Req(20), testsupport.Req(22), testsupport.Req(30), testsupport.Op("pipeline.upload"), testsupport.Op("build.cancel")), func() {
		var (
			db *dynamodb.Client
			st *dynamodbstreams.Client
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

		var (
			table     *store.Table
			submitter *build.Submitter
			triggers  *build.Triggerer
			cancels   *cancel.Service
		)

		// Each spec gets its own table, its pipelines, and the shim feeding
		// the DAG, cancel and trigger handlers, as cmd/reactor registers
		// them, with every batch delivered twice (R20).
		BeforeEach(func(ctx SpecContext) {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-trigger")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			table = store.New(db, def.Name)

			svc := &config.Service{Store: items.Config{Table: table}}
			c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "default", Default: true, Template: config.Template{
				Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
			}}, nil)
			Expect(err).NotTo(HaveOccurred())
			for slug, steps := range triggerPipelines {
				_, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: slug, Repository: "r", DefaultBranch: "main", Steps: steps}, nil)
				Expect(err).NotTo(HaveOccurred())
			}

			subs := items.Submissions{Table: table}
			submitter = &build.Submitter{Store: subs, NewID: func() string { return ids.ULID(time.Now()) }}
			triggers = &build.Triggerer{Store: items.Triggers{Submissions: subs}, Submitter: submitter, MaxDepth: triggerDepth}
			cancels = &cancel.Service{Store: items.Builds{Table: table}}
			evaluator := &build.Evaluator{Store: items.Builds{Table: table}}
			reg := &reactor.Registry{}
			handlers.DAG(reg, evaluator)
			handlers.Cancel(reg, cancels, evaluator)
			handlers.Trigger(reg, triggers, cancels)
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

		submit := func(ctx context.Context, slug, yaml string) string {
			GinkgoHelper()
			out, err := submitter.Submit(ctx, build.Submission{PipelineSlug: slug, Message: "parent message", YAML: yaml})
			Expect(err).NotTo(HaveOccurred())
			return out.BuildID
		}

		buildOf := func(ctx context.Context, id string) items.Build {
			GinkgoHelper()
			it, err := table.Get(ctx, items.BuildKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			b, err := items.Decode[items.Build](it)
			Expect(err).NotTo(HaveOccurred())
			return b
		}

		jobOf := func(ctx context.Context, id string) items.Job {
			GinkgoHelper()
			it, err := table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		// jobs returns build id's jobs by their step's key, or by their
		// node's kind for a step without one.
		jobs := func(ctx context.Context, id string) map[string]build.Job {
			GinkgoHelper()
			snap, err := items.Builds{Table: table}.Snapshot(ctx, id)
			Expect(err).NotTo(HaveOccurred())
			out := map[string]build.Job{}
			for n, js := range snap.Jobs {
				node := snap.Graph.Nodes[n]
				name := node.Key
				if name == "" {
					name = string(node.Kind)
				}
				for _, j := range js {
					out[name] = j
				}
			}
			return out
		}

		childOf := func(ctx context.Context, jobID string) string {
			GinkgoHelper()
			c, err := triggers.Child(ctx, jobID)
			Expect(err).NotTo(HaveOccurred())
			return c
		}

		buildState := func(ctx context.Context, id string) func() state.BuildState {
			return func() state.BuildState { return buildOf(ctx, id).State }
		}

		It("fails a synchronous step whose child fails, and skips its dependents", func(ctx SpecContext) {
			parent := submit(ctx, "fails", "steps:\n  - trigger: fails\n    key: t\n  - wait\n  - command: after\n    key: after\n")
			Eventually(buildState(ctx, parent)).WithTimeout(60 * time.Second).Should(Equal(state.BuildFailed))
			js := jobs(ctx, parent)
			Expect(js["t"].State).To(Equal(state.JobFinished))
			Expect(js["t"].ExitStatus).To(Equal("1"))
			Expect(js["after"].State).To(Equal(state.JobSkipped), "a dependency failed")

			child := childOf(ctx, js["t"].ID)
			Expect(child).NotTo(BeEmpty())
			Expect(buildOf(ctx, child).State).To(Equal(state.BuildFailed))
			grandchild := jobs(ctx, child)["trigger"]
			Expect(jobOf(ctx, grandchild.ID).TriggerError).To(ContainSubstring(`pipeline "nope" doesn't exist`), "a missing target fails the step when it runs")
		})

		It("passes a synchronous step whose child passes, and releases its dependents", func(ctx SpecContext) {
			parent := submit(ctx, "passes", "steps:\n  - trigger: passes\n    key: t\n  - wait\n  - command: after\n    key: after\n")
			Eventually(func() state.JobState { return jobs(ctx, parent)["after"].State }).WithTimeout(60 * time.Second).ShouldNot(BeElementOf(state.JobPending, state.JobWaiting))
			js := jobs(ctx, parent)
			Expect(js["t"].State).To(Equal(state.JobFinished))
			Expect(js["t"].ExitStatus).To(Equal("0"))
			Expect(js["after"].State).To(Equal(state.JobRunnable))

			child := buildOf(ctx, childOf(ctx, js["t"].ID))
			Expect(child.State).To(Equal(state.BuildPassed))
			Expect(child.Source).To(Equal(build.SourceTrigger))
			Expect(child.Message).To(Equal("parent message"))
			Expect(child.TriggeredFromJob).To(Equal(js["t"].ID))
			Expect(child.TriggerDepth).To(Equal(1))
			p := buildOf(ctx, parent)
			Expect(child.Env).To(Equal(map[string]string{
				"BUILDKITE_TRIGGERED_FROM_BUILD_ID":            parent,
				"BUILDKITE_TRIGGERED_FROM_BUILD_NUMBER":        "1",
				"BUILDKITE_TRIGGERED_FROM_BUILD_PIPELINE_SLUG": "passes",
			}))
			Expect(p.Number).To(Equal(uint64(1)))
		})

		It("passes an asynchronous step once its child exists, whatever the child does", func(ctx SpecContext) {
			parent := submit(ctx, "passes", "steps:\n  - trigger: fails\n    key: t\n    async: true\n  - wait\n  - command: after\n    key: after\n")
			Eventually(func() state.JobState { return jobs(ctx, parent)["after"].State }).WithTimeout(60 * time.Second).Should(Equal(state.JobRunnable))
			t := jobs(ctx, parent)["t"]
			Expect(t.ExitStatus).To(Equal("0"))
			child := childOf(ctx, t.ID)
			Eventually(buildState(ctx, child)).WithTimeout(60 * time.Second).Should(Equal(state.BuildFailed))
			Consistently(func() string { return jobs(ctx, parent)["t"].ExitStatus }).WithTimeout(3 * time.Second).Should(Equal("0"))
		})

		It("stops a pipeline that triggers itself at the depth limit, naming it", func(ctx SpecContext) {
			first := submit(ctx, "self", "")
			Eventually(buildState(ctx, first)).WithTimeout(90 * time.Second).Should(Equal(state.BuildFailed))
			chain := []string{first}
			for {
				t := jobs(ctx, chain[len(chain)-1])["trigger"]
				child := childOf(ctx, t.ID)
				if child == "" {
					Expect(jobOf(ctx, t.ID).TriggerError).To(ContainSubstring("the trigger depth limit of 3 builds"))
					break
				}
				Expect(buildOf(ctx, child).TriggerDepth).To(Equal(len(chain)))
				chain = append(chain, child)
			}
			Expect(chain).To(HaveLen(triggerDepth+1), "the submitted build and a child at each depth up to the limit")
			for _, id := range chain {
				Expect(buildOf(ctx, id).State).To(Equal(state.BuildFailed))
			}
		})

		It("cancels a synchronous step's child with its parent build, and creates exactly one child", func(ctx SpecContext) {
			parent := submit(ctx, "passes", "steps:\n  - trigger: holds\n    key: t\n")
			Eventually(func() state.JobState { return jobs(ctx, parent)["t"].State }).WithTimeout(60 * time.Second).Should(Equal(state.JobTriggered))
			child := childOf(ctx, jobs(ctx, parent)["t"].ID)
			Eventually(buildState(ctx, child)).WithTimeout(60 * time.Second).Should(Equal(state.BuildBlocked))
			p, err := table.Get(ctx, items.PipelineKey(buildOf(ctx, child).PipelineID), true)
			Expect(err).NotTo(HaveOccurred())
			pl, err := items.Decode[items.Pipeline](p)
			Expect(err).NotTo(HaveOccurred())
			Expect(pl.NextBuildNumber).To(Equal(uint64(2)), "one child, though every record was delivered twice")

			Expect(cancels.CancelBuild(ctx, parent, build.Cancel{Reason: "stop", Actor: "someone"}, nil)).To(Succeed())
			Eventually(buildState(ctx, parent)).WithTimeout(60 * time.Second).Should(Equal(state.BuildCanceled))
			Eventually(buildState(ctx, child)).WithTimeout(60 * time.Second).Should(Equal(state.BuildCanceled))
			Expect(buildOf(ctx, child).CancelReason).To(ContainSubstring("was canceled"))
		})
	})
