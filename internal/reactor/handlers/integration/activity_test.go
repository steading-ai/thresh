package integration_test

import (
	"context"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	sched "github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("the reconciler's schedule kept by the activity shards", Ordered,
	Label(testsupport.Integration, testsupport.Req(17), testsupport.Req(23)), func() {
		var (
			db        *dynamodb.Client
			st        *dynamodbstreams.Client
			schedules *scheduler.Client
		)

		BeforeAll(func(ctx SpecContext) {
			e := stack.Use(ctx)
			creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
			cfg := aws.Config{Region: devstack.Region, Credentials: creds}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			schedules = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})
		})

		// fixture is a per-spec table, a pipeline to build, and the reactor
		// with the activity handler, whose checks the scheduler function's
		// handler runs at once, each under the queue's lock, as the FIFO
		// group serializes them, keeping a schedule named for the fixture.
		type fixture struct {
			table    *store.Table
			reg      *reactor.Registry
			schedule string
			// final records the final pass each disarming check arms.
			final *armedTimers
		}

		newFixture := func(ctx context.Context) *fixture {
			GinkgoHelper()
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-activity")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			f := &fixture{table: store.New(db, def.Name), reg: &reactor.Registry{}}
			it, err := items.Encode(items.Pipeline{ID: "p", Slug: "p", Repository: "r", Version: state.First, NextBuildNumber: 1})
			Expect(err).NotTo(HaveOccurred())
			Expect(f.table.Create(ctx, it)).To(Succeed())

			sa := timeradapters.Scheduler{API: schedules, Queue: "arn:aws:sqs:us-east-1:000000000000:thresh-timers", Role: "arn:aws:iam::000000000000:role/thresh-timers"}
			prefix := testkit.RunName("activity") + "-"
			f.schedule = prefix + timers.ReconcilerSchedule
			DeferCleanup(func(ctx context.Context) { _ = sa.Delete(ctx, f.schedule) })
			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			f.final = &armedTimers{}
			checks := &inline{h: &sched.Handler{
				Log:       log,
				Activity:  func(ctx context.Context) (int, error) { return items.Activity(ctx, f.table) },
				Schedules: prefixed{sa, prefix}, ReconcileEvery: time.Minute, Timers: f.final,
			}}
			handlers.Activity(f.reg, checks)
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			shim := streams.New(cfg, aws.ToString(desc.Table.LatestStreamArn), "pk", st, nil, lambdaInvoker{r: &reactor.Reactor{Codec: codec{}, Registry: f.reg, Log: log}}, log)
			runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { stop(); <-done })
			return f
		}

		exists := func(ctx context.Context, f *fixture) func() bool {
			return func() bool {
				_, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(f.schedule)})
				return err == nil
			}
		}

		// submit creates a scheduled build of one step through the store,
		// as a submission does, and returns its ID.
		submit := func(ctx context.Context, f *fixture) string {
			GinkgoHelper()
			g, err := dag.New([]dag.Step{{Kind: dag.Command, Key: "a"}}, nil)
			Expect(err).NotTo(HaveOccurred())
			created, _ := state.Build.Create()
			scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
			Expect(err).NotTo(HaveOccurred())
			id := newID()
			_, err = items.Submissions{Table: f.table}.Create(ctx, build.NewBuild{ID: id, PipelineID: "p", CreatedAt: time.Now(), State: scheduled, Graph: g}, nil)
			Expect(err).NotTo(HaveOccurred())
			return id
		}

		// end writes the build's end, failed, as its evaluation does.
		end := func(ctx context.Context, f *fixture, id string) {
			GinkgoHelper()
			s, err := items.Builds{Table: f.table}.Snapshot(ctx, id)
			Expect(err).NotTo(HaveOccurred())
			Expect(items.Builds{Table: f.table}.Write(ctx, build.Plan{
				BuildID: id, Build: state.Versioned[state.BuildState]{State: s.State, Version: s.Version}, GraphVersion: s.GraphVersion,
				State: state.BuildFailed,
			})).To(Succeed())
		}

		It("keeps the schedule while a build that no environment runs hasn't ended, and deletes it once the build ends", func(ctx SpecContext) {
			f := newFixture(ctx)
			Expect(exists(ctx, f)()).To(BeFalse())
			id := submit(ctx, f)
			Eventually(exists(ctx, f)).WithTimeout(30 * time.Second).Should(BeTrue())
			Expect(items.Activity(ctx, f.table)).To(Equal(1))

			end(ctx, f, id)
			Expect(items.Activity(ctx, f.table)).To(BeZero())
			Eventually(exists(ctx, f)).WithTimeout(30 * time.Second).Should(BeFalse())
			// The check deletes the schedule before it arms the final pass.
			Eventually(func() []timers.Fired { fired, _ := f.final.armed(); return fired }).WithTimeout(10*time.Second).
				Should(ContainElement(timers.Fired{Kind: timers.Reconcile, Entity: timers.FinalPass}), "one final pass follows the schedule")
		})

		It("leaves the schedule as the shards are when an older shard record is replayed after a newer one", func(ctx SpecContext) {
			f := newFixture(ctx)
			id := submit(ctx, f)
			Eventually(exists(ctx, f)).WithTimeout(30 * time.Second).Should(BeTrue())
			end(ctx, f, id)
			Eventually(exists(ctx, f)).WithTimeout(30 * time.Second).Should(BeFalse())

			// A replay dispatches a record to the registry, as stream
			// recovery re-runs the reactor's handlers on one (ADR 0003,
			// "Stream recovery"). The scheduler's check runs inline, in the
			// order the records arrive, where the scheduling queue's
			// _activity group would run them one at a time.
			shard := items.ActivityKey(id)
			replay := func(seq string, old, cur int) {
				GinkgoHelper()
				Expect(f.reg.Dispatch(ctx, reactor.Change{
					Entity: reactor.EntityActivity, Key: reactor.Key{PK: shard.PK, SK: shard.SK}, Sequence: seq, Old: old, New: cur,
				})).To(Succeed())
			}
			By("replaying the creation's record, which counted the build, after its end")
			replay("1", 0, 1)
			Consistently(exists(ctx, f)).WithTimeout(3 * time.Second).Should(BeFalse())

			By("replaying the end's record, which counted none, while another build runs")
			submit(ctx, f)
			Eventually(exists(ctx, f)).WithTimeout(30 * time.Second).Should(BeTrue())
			replay("2", 1, 0)
			Consistently(exists(ctx, f)).WithTimeout(3 * time.Second).Should(BeTrue())
		})
	})
