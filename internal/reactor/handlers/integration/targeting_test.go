package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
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
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a job no queue matches, placed from the table's stream", Ordered,
	Label(testsupport.Integration, testsupport.Req(14), testsupport.Req(20)), func() {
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
			uploadAs func(context.Context, string, targeting.Cluster)
			writeAs  func(context.Context, string, targeting.Cluster)
			listings *listingCount
		)

		var (
			table    *store.Table
			svc      *config.Service
			eval     *build.Evaluator
			main     config.Cluster
			defaultQ config.Queue
		)

		// The table, a cluster whose one queue is the default, with
		// os=linux, and the shim feeding the DAG and targeting handlers.
		BeforeEach(func(ctx SpecContext) {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-targeting")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			table = store.New(db, def.Name)

			svc = &config.Service{Store: items.Config{Table: table}}
			main, err = svc.CreateCluster(ctx, config.Cluster{Name: "main"}, nil)
			Expect(err).NotTo(HaveOccurred())
			defaultQ, err = svc.CreateQueue(ctx, queueOf(main.ID, "default", true, map[string]string{"os": "linux"}), nil)
			Expect(err).NotTo(HaveOccurred())

			eval = &build.Evaluator{Store: items.Builds{Table: table}}
			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			reg := &reactor.Registry{}
			handlers.DAG(reg, eval)
			listings = &listingCount{Store: items.Targeting{Table: table}}
			handlers.Targeting(reg, &targeting.Service{Store: listings})
			handlers.Concurrency(reg, &concurrency.Service{Store: items.Concurrency{Table: table}})
			inv := &invoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			shim := streams.New(cfg, aws.ToString(out.Table.LatestStreamArn), "pk", st, nil, inv, log)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })
		})

		// upload writes a running build of the one step of yaml, its graph,
		// and its job pending where targeting places it, as an upload
		// does, then evaluates the build once, as the upload's evaluation
		// would.
		upload := func(ctx context.Context, yaml string) {
			GinkgoHelper()
			cluster, err := items.Targeting{Table: table}.Cluster(ctx, main.ID)
			Expect(err).NotTo(HaveOccurred())
			uploadAs(ctx, yaml, cluster)
		}

		// uploadAs is upload with the job placed against cluster, as its
		// creator read it.
		uploadAs = func(ctx context.Context, yaml string, cluster targeting.Cluster) {
			GinkgoHelper()
			writeAs(ctx, yaml, cluster)
			Expect(eval.Evaluate(ctx, "b")).To(Succeed())
		}

		// writeAs is uploadAs without the evaluation, so the job stays
		// pending.
		writeAs = func(ctx context.Context, yaml string, cluster targeting.Cluster) {
			GinkgoHelper()
			p, err := pipeline.Parse(strings.NewReader(yaml))
			Expect(err).NotTo(HaveOccurred())
			g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
			Expect(err).NotTo(HaveOccurred())
			raw, err := json.Marshal(g)
			Expect(err).NotTo(HaveOccurred())
			node := items.GraphNode{Jobs: []items.GraphJob{{ID: "a"}}}
			if items.Grouped(p.Steps[0]) {
				node.ConcurrencyGroup = p.Steps[0].Concurrency.Group
			}
			gi := items.BuildGraph{BuildID: "b", Version: state.First, Graph: string(raw), Nodes: []items.GraphNode{node}}
			pipelineAgents, err := p.Agents()
			Expect(err).NotTo(HaveOccurred())
			placement := targeting.Place(cluster, p.Steps[0].Agents, pipelineAgents)
			j := items.Job{
				ID: "a", BuildID: "b", StepID: "a", Attempt: 1, PipelineID: "p",
				State: state.JobPending, Version: state.First, ScheduledAt: items.Time(time.Unix(0, 0)),
			}
			j.SetGroup(p.Steps[0])
			writes := append(items.PlacedJob(j, main.ID, placement), gi, items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First})
			for _, v := range writes {
				it, err := items.Encode(v)
				Expect(err).NotTo(HaveOccurred())
				Expect(table.Create(ctx, it)).To(Succeed())
			}
			Expect(itemstest.CountActivity(ctx, table, "b")).To(Succeed())
		}

		jobA := func(ctx context.Context) items.Job {
			GinkgoHelper()
			it, err := table.Get(ctx, items.JobKey("a"), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		marked := func(ctx context.Context) bool {
			GinkgoHelper()
			_, err := table.Get(ctx, items.UnplacedJobKey(main.ID, "a"), true)
			if err == nil {
				return true
			}
			Expect(err).To(MatchError(store.ErrNotFound))
			return false
		}

		DescribeTable("waits with its reason, never failing the build, and becomes runnable once a matching queue is created, without a poll",
			func(ctx SpecContext, yaml, reason string, fix func(context.Context) config.Queue) {
				upload(ctx, yaml)
				j := jobA(ctx)
				Expect(j.State).To(Equal(state.JobWaiting))
				Expect(j.WaitReason).To(ContainSubstring(reason))
				Expect(j.QueueID).To(BeEmpty())
				Expect(marked(ctx)).To(BeTrue())
				Consistently(func(g Gomega) {
					it, err := table.Get(ctx, items.BuildKey("b"), true)
					g.Expect(err).NotTo(HaveOccurred())
					b, err := items.Decode[items.Build](it)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(b.State).To(Equal(state.BuildRunning))
					g.Expect(jobA(ctx).State).To(Equal(state.JobWaiting))
				}).WithTimeout(time.Second).Should(Succeed(), "an unplaced job neither fails its build nor moves on its own")

				q := fix(ctx)
				Eventually(func(g Gomega) {
					j := jobA(ctx)
					g.Expect(j.State).To(Equal(state.JobRunnable))
					g.Expect(j.QueueID).To(Equal(q.ID))
					g.Expect(j.WaitReason).To(BeEmpty())
					g.Expect(j.RunnablePK).To(Equal(items.RunnablePartition(q.ID)))
				}).WithTimeout(30 * time.Second).Should(Succeed())
				Expect(marked(ctx)).To(BeFalse())
			},
			// With no queue rule a step targets the default queue, so the
			// operator gives that queue the tag.
			Entry("a tag the default queue lacks, until it is given the tag", `steps: [{key: a, command: "true", agents: {os: windows}}]`,
				"no queue matches the agents rules {os=windows}", func(ctx context.Context) config.Queue {
					defaultQ.Template.Tags = map[string]string{"os": "windows"}
					q, err := svc.UpdateQueue(ctx, defaultQ, nil)
					Expect(err).NotTo(HaveOccurred())
					return q
				}),
			Entry("a queue key the cluster lacks, from the pipeline's default rules, until the queue is created", "agents: {queue: mac}\nsteps: [{key: a, command: \"true\"}]",
				`has no queue "mac"`, func(ctx context.Context) config.Queue {
					q, err := svc.CreateQueue(ctx, queueOf(main.ID, "mac", false, nil), nil)
					Expect(err).NotTo(HaveOccurred())
					return q
				}),
		)

		It("places a job written unplaced after a queue that matches it was created and handled, with no other queue change", func(ctx SpecContext) {
			before, err := items.Targeting{Table: table}.Cluster(ctx, main.ID)
			Expect(err).NotTo(HaveOccurred())
			Eventually(listings.n.Load).WithTimeout(30*time.Second).Should(BeNumerically("==", 1), "the default queue's change listed the unplaced jobs")
			q, err := svc.CreateQueue(ctx, queueOf(main.ID, "mac", false, nil), nil)
			Expect(err).NotTo(HaveOccurred())
			Eventually(listings.n.Load).WithTimeout(30*time.Second).Should(BeNumerically("==", 2), "the new queue's change listed the unplaced jobs, before the job is written")

			uploadAs(ctx, "agents: {queue: mac}\nsteps: [{key: a, command: \"true\"}]", before)
			Expect(jobA(ctx).WaitReason).To(ContainSubstring(`has no queue "mac"`), "its creator read the cluster before the queue was written")
			Eventually(func(g Gomega) {
				j := jobA(ctx)
				g.Expect(j.State).To(Equal(state.JobRunnable))
				g.Expect(j.QueueID).To(Equal(q.ID))
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Expect(marked(ctx)).To(BeFalse())
		})

		// A queue's delete refuses while it has runnable jobs, but a
		// pending job on it becomes runnable after the delete: the
		// reservation finds the queue gone and returns the job to
		// waiting, unplaced, so targeting places it again (thresh#117).
		DescribeTable("returns a job that became runnable on a deleted queue to waiting, with no environment, and places it on a queue its rules match",
			Label(testsupport.Req(11)),
			func(ctx SpecContext, replacementFirst bool) {
				cluster, err := items.Targeting{Table: table}.Cluster(ctx, main.ID)
				Expect(err).NotTo(HaveOccurred())
				writeAs(ctx, `steps: [{key: a, command: "true"}]`, cluster)
				Expect(jobA(ctx).QueueID).To(Equal(defaultQ.ID))
				Expect(svc.DeleteQueue(ctx, defaultQ.ID, nil)).To(Succeed())
				var spare config.Queue
				create := func() {
					spare, err = svc.CreateQueue(ctx, queueOf(main.ID, "spare", true, nil), nil)
					Expect(err).NotTo(HaveOccurred())
				}
				if replacementFirst {
					create()
					Eventually(listings.n.Load).WithTimeout(30*time.Second).Should(BeNumerically(">=", 2), "the spare queue's change was handled before the job is unplaced")
				}

				Expect(eval.Evaluate(ctx, "b")).To(Succeed())
				Expect(jobA(ctx).State).To(Equal(state.JobRunnable), "evaluation doesn't read the queue")
				p := &provision.Provisioner{Store: items.Provisioning{Table: table}, NewID: func() string { return "env-gone" }}
				err = p.ReserveRound(ctx, items.ProvisionJob(jobA(ctx)), 1)
				Expect(err).To(MatchError(provision.ErrQueueGone))
				Expect(err).To(MatchError(provision.ErrStale), "a scheduling pass passes over it, reserving nothing")

				_, err = table.Get(ctx, items.EnvironmentKey("env-gone"), true)
				Expect(err).To(MatchError(store.ErrNotFound), "no environment was requested")
				_, err = table.Get(ctx, items.QueueCapacityKey(defaultQ.ID), true)
				Expect(err).To(MatchError(store.ErrNotFound), "no reservation recreated the deleted queue's counter")
				it, err := table.Get(ctx, items.ShareKey(defaultQ.ID, "p"), true)
				Expect(err).NotTo(HaveOccurred())
				sh, err := items.Decode[items.Share](it)
				Expect(err).NotTo(HaveOccurred())
				Expect(sh.Runnable).To(BeZero(), "the job left the deleted queue's runnable count")

				if !replacementFirst {
					j := jobA(ctx)
					Expect(j.State).To(Equal(state.JobWaiting))
					Expect(j.QueueID).To(BeEmpty())
					Expect(j.RunnablePK).To(BeEmpty())
					Expect(j.WaitReason).To(Equal(fmt.Sprintf("queue %s no longer exists", defaultQ.ID)))
					Expect(marked(ctx)).To(BeTrue())
					Consistently(func(g Gomega) {
						g.Expect(jobA(ctx).State).To(Equal(state.JobWaiting))
					}).WithTimeout(time.Second).Should(Succeed(), "no queue matches it yet")
					create()
				}
				Eventually(func(g Gomega) {
					j := jobA(ctx)
					g.Expect(j.State).To(Equal(state.JobRunnable))
					g.Expect(j.QueueID).To(Equal(spare.ID))
					g.Expect(j.WaitReason).To(BeEmpty())
				}).WithTimeout(30 * time.Second).Should(Succeed())
				Expect(marked(ctx)).To(BeFalse())
			},
			Entry("waiting until a queue matches it", false),
			Entry("placed at once on a queue that already matches it", true),
		)

		It("gives back the concurrency slot of a job unplaced as its queue is gone, and admits it again once it is placed", Label(testsupport.Req(11), testsupport.Req(15)), func(ctx SpecContext) {
			holders := func() []string {
				GinkgoHelper()
				it, err := table.Get(ctx, items.ConcurrencyGroupKey("g"), true)
				if errors.Is(err, store.ErrNotFound) {
					return nil
				}
				Expect(err).NotTo(HaveOccurred())
				g, err := items.Decode[items.ConcurrencyGroup](it)
				Expect(err).NotTo(HaveOccurred())
				return g.Holders
			}
			cluster, err := items.Targeting{Table: table}.Cluster(ctx, main.ID)
			Expect(err).NotTo(HaveOccurred())
			writeAs(ctx, `steps: [{key: a, command: "true", concurrency: 1, concurrency_group: g}]`, cluster)
			Expect(svc.DeleteQueue(ctx, defaultQ.ID, nil)).To(Succeed())
			Expect(eval.Evaluate(ctx, "b")).To(Succeed())
			Eventually(func() state.JobState { return jobA(ctx).State }).WithTimeout(30*time.Second).Should(Equal(state.JobRunnable), "it took the group's one slot")
			Expect(holders()).To(Equal([]string{"a"}))

			p := &provision.Provisioner{Store: items.Provisioning{Table: table}, NewID: func() string { return "env-gone" }}
			Expect(p.ReserveRound(ctx, items.ProvisionJob(jobA(ctx)), 1)).To(MatchError(provision.ErrQueueGone))
			j := jobA(ctx)
			Expect(j.State).To(Equal(state.JobWaiting))
			Expect(j.LimitedPK).To(Equal(items.LimitedPartition("g")), "it is queued in its group again")
			Expect(holders()).To(BeEmpty(), "it gave its slot back")

			spare, err := svc.CreateQueue(ctx, queueOf(main.ID, "spare", true, nil), nil)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				j := jobA(ctx)
				g.Expect(j.State).To(Equal(state.JobRunnable))
				g.Expect(j.QueueID).To(Equal(spare.ID))
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Expect(holders()).To(Equal([]string{"a"}))
		})

		It("leaves a job waiting when a queue that doesn't match it changes", func(ctx SpecContext) {
			upload(ctx, `steps: [{key: a, command: "true", agents: {os: windows}}]`)
			q, err := svc.CreateQueue(ctx, queueOf(main.ID, "mac", false, map[string]string{"os": "macos"}), nil)
			Expect(err).NotTo(HaveOccurred())
			q.Limit = 3
			_, err = svc.UpdateQueue(ctx, q, nil)
			Expect(err).NotTo(HaveOccurred())
			Consistently(func(g Gomega) {
				g.Expect(jobA(ctx).State).To(Equal(state.JobWaiting))
			}).WithTimeout(2 * time.Second).Should(Succeed())
			Expect(marked(ctx)).To(BeTrue())
		})
	})

// listingCount is a targeting.Store that counts the listings of unplaced
// jobs, which only a queue's change makes.
type listingCount struct {
	targeting.Store
	n atomic.Int64
}

func (l *listingCount) Unplaced(ctx context.Context, clusterID string) ([]targeting.Unplaced, error) {
	defer l.n.Add(1)
	return l.Store.Unplaced(ctx, clusterID)
}

// queueOf is a queue of cluster with tags.
func queueOf(cluster, key string, isDefault bool, tags map[string]string) config.Queue {
	return config.Queue{
		ClusterID: cluster, Key: key, Default: isDefault,
		Template: config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}, Tags: tags},
	}
}
