package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// pastLimited are the active states of a job that holds its group's slot.
var pastLimited = map[state.JobState]bool{
	state.JobRunnable: true, state.JobProvisioning: true, state.JobAcquired: true, state.JobRunning: true,
	state.JobCanceling: true, state.JobTimingOut: true,
}

var _ = Describe("concurrency groups admitted from the table's stream", Ordered,
	Label(testsupport.Integration, "concurrency", testsupport.Req(15), testsupport.Req(12)), func() {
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

		type fixture struct {
			table   *store.Table
			backend *backend
		}

		// newFixture makes a table whose global limit is limit, with queue
		// q, and runs the concurrency, scheduling and provisioning handlers
		// on its stream against a fake backend.
		newFixture := func(ctx context.Context, limit int) *fixture {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-concurrency")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			f := &fixture{table: store.New(db, def.Name)}
			Expect(items.EnsureGlobalCapacity(ctx, f.table, limit)).To(Succeed())
			createQueue(ctx, f.table, "q")

			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			prov := items.Provisioning{Table: f.table}
			p := &provision.Provisioner{
				Store: prov, Credentials: params{}, Tokens: params{},
				NewID: newID, Endpoint: "http://edge/v3", Lifetime: time.Hour,
			}
			f.backend = &backend{provisions: map[string]int{}, failOnce: map[string]bool{}, failLaunch: map[string]bool{}, terminated: map[string]int{}}
			f.backend.Backend = fake.New(exec.SinkFunc(func(ev exec.Event) {
				if err := p.Observe(context.Background(), ev); err != nil {
					log.Error("observe", "event", ev, "err", err)
				}
			}), fake.Options{Limits: exec.Limits{Rate: 1000, Burst: 100}})
			DeferCleanup(f.backend.Close)
			p.Backend = f.backend
			passes := &inline{h: &scheduler.Handler{
				Scheduler: &scheduler.Scheduler{Store: items.Scheduling{Table: f.table}, Reserver: &provision.Provisioner{Store: prov, NewID: newID}},
				Waiting:   prov, Timers: &armedTimers{}, Log: log,
			}}
			passes.h.Enqueuer = passes
			reg := &reactor.Registry{}
			handlers.Provision(reg, p)
			handlers.Scheduling(reg, passes, prov)
			handlers.Concurrency(reg, &concurrency.Service{Store: items.Concurrency{Table: f.table}})

			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			shim := streams.New(cfg, aws.ToString(out.Table.LatestStreamArn), "pk", st, nil,
				&invoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })
			return f
		}

		// pendingAt writes job id of pipeline in group deploy, of limit,
		// pending in queue q and scheduled at the minute given, as a
		// build's creation does.
		pendingAt := func(ctx context.Context, f *fixture, id, pipeline string, minute, limit int) {
			GinkgoHelper()
			j := items.Job{
				ID: id, BuildID: "b-" + id, StepID: "s", Attempt: 1, PipelineID: pipeline, QueueID: "q",
				State: state.JobPending, Version: state.First, UploadOrder: 1,
				ScheduledAt: items.Time(time.Date(2026, 12, 4, 9, minute, 0, 0, time.UTC)),
			}
			j.ConcurrencyGroup, j.ConcurrencyLimit = "deploy", limit
			j.SetQueued()
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			Expect(f.table.Create(ctx, it)).To(Succeed())
		}
		pending := func(ctx context.Context, f *fixture, id, pipeline string, minute int) {
			GinkgoHelper()
			pendingAt(ctx, f, id, pipeline, minute, 1)
		}
		job := func(ctx context.Context, f *fixture, id string) items.Job {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}
		stateOf := func(ctx context.Context, f *fixture, id string) func() state.JobState {
			return func() state.JobState { return job(ctx, f, id).State }
		}
		// move sets job id's state, as the evaluator, the edge or a
		// deadline does.
		move := func(ctx context.Context, f *fixture, id string, to state.JobState) {
			GinkgoHelper()
			j := job(ctx, f, id)
			_, err := f.table.Transition(ctx, items.JobKey(id), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(to))
			})
			Expect(err).NotTo(HaveOccurred())
		}
		// runnable writes an ungrouped runnable job, counted in its share.
		runnable := func(ctx context.Context, f *fixture, id string) {
			GinkgoHelper()
			j := items.Job{
				ID: id, BuildID: "b-" + id, StepID: "s", Attempt: 1, PipelineID: "other", QueueID: "q",
				State: state.JobRunnable, Version: state.First, UploadOrder: 1, ScheduledAt: items.Time(time.Unix(0, 0)),
			}
			j.SetRunnable(time.Now())
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			var tx store.Tx
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
			tx.Update(items.ShareKey("q", j.PipelineID), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
			Expect(f.table.Write(ctx, &tx)).To(Succeed())
		}
		// provisioned reports whether job id was ever given an environment.
		provisioned := func(ctx context.Context, f *fixture, id string) bool {
			return job(ctx, f, id).EnvID != ""
		}
		// watch polls the jobs' states until the spec ends and returns the
		// most it saw past limited at once.
		watch := func(ctx context.Context, f *fixture, ids ...string) func() int {
			var mu sync.Mutex
			most := 0
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				for {
					n := 0
					for _, id := range ids {
						it, err := f.table.Get(ctx, items.JobKey(id), true)
						if err != nil {
							continue
						}
						if j, err := items.Decode[items.Job](it); err == nil && pastLimited[j.State] {
							n++
						}
					}
					mu.Lock()
					most = max(most, n)
					mu.Unlock()
					select {
					case <-stop:
						return
					case <-time.After(10 * time.Millisecond):
					}
				}
			}()
			DeferCleanup(func() { close(stop); <-done })
			return func() int { mu.Lock(); defer mu.Unlock(); return most }
		}

		It("runs one deploy at a time across two pipelines, the later limited until the earlier ends", func(ctx SpecContext) {
			f := newFixture(ctx, 10)
			pending(ctx, f, "p1-deploy", "p1", 1)
			pending(ctx, f, "p2-deploy", "p2", 2)
			most := watch(ctx, f, "p1-deploy", "p2-deploy")
			move(ctx, f, "p1-deploy", state.JobLimiting)
			move(ctx, f, "p2-deploy", state.JobLimiting)

			Eventually(stateOf(ctx, f, "p1-deploy")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			Eventually(stateOf(ctx, f, "p2-deploy")).WithTimeout(30 * time.Second).Should(Equal(state.JobLimited))
			Consistently(stateOf(ctx, f, "p2-deploy")).WithTimeout(2 * time.Second).Should(Equal(state.JobLimited))

			move(ctx, f, "p1-deploy", state.JobFinished)
			Eventually(stateOf(ctx, f, "p2-deploy")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			move(ctx, f, "p2-deploy", state.JobFinished)
			Eventually(func(g Gomega) {
				gr, err := items.Concurrency{Table: f.table}.Group(ctx, "deploy")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(gr.Holders).To(BeEmpty())
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Expect(most()).To(Equal(1), "members past limited at once")
		})

		It("admits no more than the limit while many jobs become ready at once, and admits the rest as slots free", func(ctx SpecContext) {
			f := newFixture(ctx, 20)
			const n, limit = 10, 2
			var ids []string
			for i := range n {
				id := fmt.Sprintf("j%02d", i)
				ids = append(ids, id)
				pendingAt(ctx, f, id, fmt.Sprintf("p%d", i%3), i, limit)
			}
			most := watch(ctx, f, ids...)
			var wg sync.WaitGroup
			for _, id := range ids {
				wg.Go(func() {
					defer GinkgoRecover()
					move(ctx, f, id, state.JobLimiting)
				})
			}
			wg.Wait()

			// Each round, the two holders end and the next two oldest are
			// admitted, until every job has run.
			for round := range n / limit {
				var admitted []string
				Eventually(func(g Gomega) {
					admitted = nil
					for _, id := range ids {
						switch job(ctx, f, id).State {
						case state.JobProvisioning:
							admitted = append(admitted, id)
						case state.JobLimiting:
							g.Expect(id).To(BeEmpty(), "a job is left limiting")
						}
					}
					g.Expect(admitted).To(Equal(ids[round*limit : (round+1)*limit]))
				}).WithTimeout(30 * time.Second).Should(Succeed())
				for _, id := range admitted {
					move(ctx, f, id, state.JobFinished)
				}
			}
			Expect(most()).To(Equal(limit), "members past limited at once")
		})

		It("leaves a job its group admitted waiting for capacity, and provisions it when capacity frees", func(ctx SpecContext) {
			f := newFixture(ctx, 1)
			runnable(ctx, f, "x")
			Eventually(stateOf(ctx, f, "x")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))

			pending(ctx, f, "a", "p1", 1)
			move(ctx, f, "a", state.JobLimiting)
			Eventually(stateOf(ctx, f, "a")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			Consistently(stateOf(ctx, f, "a")).WithTimeout(2 * time.Second).Should(Equal(state.JobRunnable))

			move(ctx, f, "x", state.JobFinished)
			Eventually(stateOf(ctx, f, "a")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
		})

		It("never provisions a job its group denies, though capacity is free", func(ctx SpecContext) {
			f := newFixture(ctx, 10)
			pending(ctx, f, "holder", "p1", 1)
			pending(ctx, f, "denied", "p2", 2)
			move(ctx, f, "holder", state.JobLimiting)
			Eventually(stateOf(ctx, f, "holder")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))

			move(ctx, f, "denied", state.JobLimiting)
			Eventually(stateOf(ctx, f, "denied")).WithTimeout(30 * time.Second).Should(Equal(state.JobLimited))
			Consistently(func() bool { return provisioned(ctx, f, "denied") }).WithTimeout(2 * time.Second).Should(BeFalse())
			Expect(stateOf(ctx, f, "denied")()).To(Equal(state.JobLimited))
		})

		It("admits a retry, which keeps its job's place, before a later build's job", func(ctx SpecContext) {
			f := newFixture(ctx, 10)
			pending(ctx, f, "a", "p1", 1)
			pending(ctx, f, "b", "p2", 2)
			move(ctx, f, "a", state.JobLimiting)
			Eventually(stateOf(ctx, f, "a")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			move(ctx, f, "b", state.JobLimiting)
			Eventually(stateOf(ctx, f, "b")).WithTimeout(30 * time.Second).Should(Equal(state.JobLimited))

			// a's retry is created with a's scheduled_at (minute 1), as
			// the build's retry does, before a's failure is released.
			pending(ctx, f, "a-retry", "p1", 1)
			Eventually(func(g Gomega) {
				gr, err := items.Concurrency{Table: f.table}.Group(ctx, "deploy")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(gr.Members).To(HaveLen(2))
			}).WithTimeout(10 * time.Second).Should(Succeed())
			move(ctx, f, "a", state.JobFinished)
			Eventually(func(g Gomega) {
				gr, err := items.Concurrency{Table: f.table}.Group(ctx, "deploy")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(gr.Holders).To(BeEmpty())
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Consistently(stateOf(ctx, f, "b")).WithTimeout(2 * time.Second).Should(Equal(state.JobLimited))

			move(ctx, f, "a-retry", state.JobLimiting)
			Eventually(stateOf(ctx, f, "a-retry")).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			Expect(stateOf(ctx, f, "b")()).To(Equal(state.JobLimited))
		})
	})
