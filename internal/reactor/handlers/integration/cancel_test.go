package integration_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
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

// agentTokens issues an access token for any environment.
type agentTokens struct{}

func (agentTokens) IssueAgent(context.Context, string) (string, error) { return "agent-token", nil }

var _ = Describe("canceling builds and jobs through the table's stream", Ordered,
	Label(testsupport.Integration, testsupport.Req(22), testsupport.Req(1), testsupport.Req(20)), func() {
		const grace = 2 * time.Second

		var (
			db        *dynamodb.Client
			st        *dynamodbstreams.Client
			queues    *sqs.Client
			schedules *scheduler.Client
		)

		BeforeAll(func(ctx SpecContext) {
			e := stack.Use(ctx)
			creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
			cfg := aws.Config{Region: devstack.Region, Credentials: creds}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
			schedules = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})
		})

		// fixture is a per-spec table whose writers arm termination grace
		// 2 s ahead, the reactor with the provisioner's, the scheduler's,
		// the DAG's, the cancel and the deadline handlers over a fake
		// backend, and the timers function's Dispatcher fed from a timers
		// queue of the fixture's own.
		type fixture struct {
			table   *store.Table
			backend *backend
			cancel  *cancel.Service
			jobs    *job.Service
			agents  *agent.Service
		}

		newFixture := func(ctx context.Context, limit int, redeliver bool) *fixture {
			GinkgoHelper()
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-cancel")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			f := &fixture{table: store.New(db, def.Name)}
			f.table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.TerminationGraceTimer: grace}})
			Expect(items.EnsureGlobalCapacity(ctx, f.table, limit)).To(Succeed())
			createQueue(ctx, f.table, "q")

			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			p := &provision.Provisioner{
				Store: items.Provisioning{Table: f.table}, Credentials: params{}, Tokens: params{},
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

			q, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(testkit.RunName("timers-cancel"))})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) { _, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl}) })
			attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
			Expect(err).NotTo(HaveOccurred())
			router := &timers.Router{
				Scheduler: timeradapters.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers"},
				Delay:     timeradapters.Delay{API: queues, QueueURL: aws.ToString(q.QueueUrl)},
			}

			prov := items.Provisioning{Table: f.table}
			passes := &inline{h: &sched.Handler{
				Scheduler: &sched.Scheduler{Store: items.Scheduling{Table: f.table}, Reserver: &provision.Provisioner{Store: prov, NewID: newID}},
				Waiting:   prov, Log: log,
			}}
			passes.h.Enqueuer = passes
			evaluator := &build.Evaluator{Store: items.Builds{Table: f.table}}
			f.cancel = &cancel.Service{Store: items.Builds{Table: f.table}}
			f.jobs = &job.Service{Store: items.Jobs{Table: f.table}}
			f.agents = &agent.Service{Store: items.Agents{Table: f.table}, Tokens: agentTokens{}}

			reg := &reactor.Registry{}
			handlers.Deadlines(reg, router)
			handlers.Provision(reg, p)
			handlers.Scheduling(reg, passes, prov)
			handlers.DAG(reg, evaluator)
			handlers.Cancel(reg, f.cancel, evaluator)
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = redeliver
			shim := streams.New(cfg, aws.ToString(desc.Table.LatestStreamArn), "pk", st, nil, lambdaInvoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
			runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()

			// The timers function, with the consequence cmd/timers registers.
			d := &timers.Dispatcher{Log: log}
			d.Register(timers.Kind(state.TerminationGraceTimer), timers.Handler{
				Epoch: items.Deadlines{Table: f.table}.Epoch(state.TerminationGraceTimer),
				Fire:  func(ctx context.Context, fired timers.Fired) error { return f.jobs.TerminationGrace(ctx, fired.Entity) },
			})
			fired := make(chan struct{})
			go func() {
				defer close(fired)
				for runCtx.Err() == nil {
					out, err := queues.ReceiveMessage(runCtx, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: 10})
					if err != nil {
						continue
					}
					ev := events.SQSEvent{}
					for _, m := range out.Messages {
						ev.Records = append(ev.Records, events.SQSMessage{MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body)})
					}
					resp, err := d.HandleSQS(runCtx, ev)
					if err != nil {
						log.Error("timers", "err", err)
						continue
					}
					for _, m := range out.Messages {
						if !slices.ContainsFunc(resp.BatchItemFailures, func(fl events.SQSBatchItemFailure) bool { return fl.ItemIdentifier == aws.ToString(m.MessageId) }) {
							_, _ = queues.DeleteMessage(runCtx, &sqs.DeleteMessageInput{QueueUrl: q.QueueUrl, ReceiptHandle: m.ReceiptHandle})
						}
					}
				}
			}()
			DeferCleanup(func() { stop(); <-done; <-fired })
			return f
		}

		// create writes build b of yaml, running, its graph, and one job
		// per step, named after the step's key, in the state jobs gives it
		// or waiting; a runnable job is counted in its pipeline's share of
		// queue q as a transition into runnable counts it.
		create := func(ctx context.Context, f *fixture, yaml string, jobs map[string]state.JobState) {
			GinkgoHelper()
			p, err := pipeline.Parse(strings.NewReader(yaml))
			Expect(err).NotTo(HaveOccurred())
			Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
			g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
			Expect(err).NotTo(HaveOccurred())
			raw, err := json.Marshal(g)
			Expect(err).NotTo(HaveOccurred())
			gi := items.BuildGraph{BuildID: "b", Version: state.First, Graph: string(raw), Nodes: make([]items.GraphNode, len(g.Nodes))}
			for i, n := range g.Nodes {
				if !n.Kind.HasJobs() {
					continue
				}
				gi.Nodes[i] = items.GraphNode{Jobs: []items.GraphJob{{ID: n.Key}}}
				s, ok := jobs[n.Key]
				if !ok {
					s = state.JobWaiting
				}
				j := items.Job{
					ID: n.Key, BuildID: "b", StepID: n.Key, Attempt: 1, PipelineID: "p", QueueID: "q",
					State: s, Version: state.First, ScheduledAt: items.Time(time.Unix(0, 0)), UploadOrder: uint64(i),
				}
				var tx store.Tx
				if s == state.JobRunnable {
					j.SetRunnable(time.Now())
					tx.Update(items.ShareKey("q", "p"), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
				}
				it, err := items.Encode(j)
				Expect(err).NotTo(HaveOccurred())
				tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
				Expect(f.table.Write(ctx, &tx)).To(Succeed())
			}
			for _, v := range []items.Keyed{gi, items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First}} {
				it, err := items.Encode(v)
				Expect(err).NotTo(HaveOccurred())
				Expect(f.table.Create(ctx, it)).To(Succeed())
			}
		}

		jobOf := func(ctx context.Context, f *fixture, id string) items.Job {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}
		jobState := func(ctx context.Context, f *fixture, id string) func() state.JobState {
			return func() state.JobState { return jobOf(ctx, f, id).State }
		}
		envState := func(ctx context.Context, f *fixture, id string) func() state.EnvState {
			return func() state.EnvState {
				it, err := f.table.Get(ctx, items.EnvironmentKey(id), true)
				Expect(err).NotTo(HaveOccurred())
				e, err := items.Decode[items.Environment](it)
				Expect(err).NotTo(HaveOccurred())
				return e.State
			}
		}
		buildState := func(ctx context.Context, f *fixture) func() state.BuildState {
			return func() state.BuildState {
				it, err := f.table.Get(ctx, items.BuildKey("b"), true)
				Expect(err).NotTo(HaveOccurred())
				b, err := items.Decode[items.Build](it)
				Expect(err).NotTo(HaveOccurred())
				return b.State
			}
		}

		// reserved waits until the scheduler has given job id an
		// environment the backend launched, and returns the environment.
		reserved := func(ctx context.Context, f *fixture, id string) string {
			GinkgoHelper()
			Eventually(jobState(ctx, f, id)).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			envID := jobOf(ctx, f, id).EnvID
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(BeElementOf(state.EnvProvisioning, state.EnvBooting))
			return envID
		}

		// run takes job id through its environment's agent's registration,
		// the job's acquire and its start, as the edge does, and returns
		// its environment.
		run := func(ctx context.Context, f *fixture, id string) string {
			GinkgoHelper()
			envID := reserved(ctx, f, id)
			_, err := f.agents.Register(ctx, envID, id, agent.Agent{Name: "agent-" + id})
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Jobs{Table: f.table}.Job(ctx, id)
			Expect(err).NotTo(HaveOccurred())
			Expect(items.Jobs{Table: f.table}.Acquire(ctx, j, job.Fields{AcquiredAt: time.Now()})).To(Succeed())
			Expect(f.jobs.Start(ctx, envID, id, time.Now().UTC().Format(time.RFC3339))).To(Succeed())
			Expect(jobState(ctx, f, id)()).To(Equal(state.JobRunning))
			return envID
		}

		by := build.Cancel{Reason: "superseded", Actor: "spec"}

		It("stops a running job through job.state, ends it canceled on the agent's finish and terminates its environment", Label(testsupport.Op("job.state"), testsupport.Op("job.finish")), func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			create(ctx, f, "steps:\n  - key: a\n    command: x\n", map[string]state.JobState{"a": state.JobRunnable})
			envID := run(ctx, f, "a")

			Expect(f.cancel.CancelJob(ctx, "a", by)).To(Succeed())
			Expect(f.jobs.State(ctx, envID, "a")).To(Equal(state.JobCanceling))
			Expect(f.jobs.Finish(ctx, envID, "a", job.Finish{ExitStatus: "-1", Signal: "SIGTERM", SignalReason: "cancel", FinishedAt: time.Now().UTC().Format(time.RFC3339)})).To(Succeed())

			Expect(jobState(ctx, f, "a")()).To(Equal(state.JobCanceled))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Expect(jobOf(ctx, f, "a").Canceled).To(Equal(items.Canceled{CancelReason: "superseded", CanceledBy: "spec"}))
			Expect(jobOf(ctx, f, "a").Finish.SignalReason).To(Equal("cancel"), "the agent's finish, not the grace's")
		}, SpecTimeout(2*time.Minute))

		It("ends a running job whose agent never finishes canceled with exit -1 after its grace, and terminates its environment", Label(testsupport.Op("job.state")), func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			create(ctx, f, "steps:\n  - key: a\n    command: x\n", map[string]state.JobState{"a": state.JobRunnable})
			envID := run(ctx, f, "a")

			Expect(f.cancel.CancelJob(ctx, "a", by)).To(Succeed())
			Consistently(jobState(ctx, f, "a")).WithTimeout(grace / 2).Should(Equal(state.JobCanceling))
			Eventually(jobState(ctx, f, "a")).WithTimeout(30 * time.Second).Should(Equal(state.JobCanceled))
			Expect(jobOf(ctx, f, "a").Finish.ExitStatus).To(Equal("-1"))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))

			By("refusing the agent's finish once the grace has ended the job")
			err := f.jobs.Finish(ctx, envID, "a", job.Finish{ExitStatus: "0", SignalReason: "cancel"})
			Expect(err).To(Or(MatchError(job.ErrRefused), MatchError(job.ErrNotOwner)))
		}, SpecTimeout(2*time.Minute))

		It("cancels a provisioning job at once and refuses its agent's registration afterwards", Label(testsupport.Op("agent.register")), func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			create(ctx, f, "steps:\n  - key: a\n    command: x\n", map[string]state.JobState{"a": state.JobRunnable})
			envID := reserved(ctx, f, "a")

			Expect(f.cancel.CancelJob(ctx, "a", by)).To(Succeed())
			Expect(jobState(ctx, f, "a")()).To(Equal(state.JobCanceled))
			_, err := f.agents.Register(ctx, envID, "a", agent.Agent{Name: "late"})
			Expect(err).To(MatchError(agent.ErrNotEligible), "which the edge answers with the 422 eligibility message")
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
		}, SpecTimeout(2*time.Minute))

		It("ends a job acquired but not started canceled once its agent's start is refused, and terminates its environment", Label(testsupport.Op("job.start")), func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			create(ctx, f, "steps:\n  - key: a\n    command: x\n", map[string]state.JobState{"a": state.JobRunnable})
			envID := reserved(ctx, f, "a")
			_, err := f.agents.Register(ctx, envID, "a", agent.Agent{Name: "agent-a"})
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Jobs{Table: f.table}.Job(ctx, "a")
			Expect(err).NotTo(HaveOccurred())
			Expect(items.Jobs{Table: f.table}.Acquire(ctx, j, job.Fields{AcquiredAt: time.Now()})).To(Succeed())

			Expect(f.cancel.CancelJob(ctx, "a", by)).To(Succeed())
			Expect(f.jobs.State(ctx, envID, "a")).To(Equal(state.JobCanceling), "the agent holds it, so it is told to stop")
			Expect(f.jobs.Start(ctx, envID, "a", time.Now().UTC().Format(time.RFC3339))).To(MatchError(job.ErrRefused))
			Expect(jobState(ctx, f, "a")()).To(Equal(state.JobCanceled))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
		}, SpecTimeout(2*time.Minute))

		It("cancels a finished job as a no-op success", func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			create(ctx, f, "steps:\n  - key: a\n    command: x\n", map[string]state.JobState{"a": state.JobFinished})
			before := jobOf(ctx, f, "a")
			Expect(f.cancel.CancelJob(ctx, "a", by)).To(Succeed())
			Expect(jobOf(ctx, f, "a")).To(Equal(before))
		}, SpecTimeout(time.Minute))

		It("cancels a 10-job build in mixed states to every job ended and the build canceled, once, with every event delivered twice", Label(testsupport.Op("job.state"), testsupport.Op("job.finish")), func(ctx SpecContext) {
			f := newFixture(ctx, 4, true)
			// Six commands that can run, under a global limit of four; a
			// block step and two steps waiting behind it; a finished step.
			yaml := `steps:
  - {key: c1, command: x}
  - {key: c2, command: x}
  - {key: c3, command: x}
  - {key: c4, command: x}
  - {key: c5, command: x}
  - {key: c6, command: x}
  - {key: done, command: x}
  - {key: gate, block: Release, depends_on: done}
  - {key: after1, command: x, depends_on: gate}
  - {key: after2, command: x, depends_on: gate}
`
			runnable := map[string]state.JobState{"done": state.JobFinished, "gate": state.JobBlocked}
			for _, k := range []string{"c1", "c2", "c3", "c4", "c5", "c6"} {
				runnable[k] = state.JobRunnable
			}
			create(ctx, f, yaml, runnable)
			var provisioning []string
			Eventually(func() []string {
				provisioning = nil
				for _, k := range []string{"c1", "c2", "c3", "c4", "c5", "c6"} {
					if jobState(ctx, f, k)() == state.JobProvisioning {
						provisioning = append(provisioning, k)
					}
				}
				return provisioning
			}).WithTimeout(30 * time.Second).Should(HaveLen(4))
			finishes, abandons := provisioning[0], provisioning[1]
			finishEnv, abandonEnv := run(ctx, f, finishes), run(ctx, f, abandons)

			Expect(f.cancel.CancelBuild(ctx, "b", by)).To(Succeed())
			Eventually(jobState(ctx, f, finishes)).WithTimeout(30 * time.Second).Should(Equal(state.JobCanceling))
			Expect(f.jobs.Finish(ctx, finishEnv, finishes, job.Finish{ExitStatus: "-1", SignalReason: "cancel"})).To(Succeed())

			all := []string{"c1", "c2", "c3", "c4", "c5", "c6", "done", "gate", "after1", "after2"}
			Eventually(buildState(ctx, f)).WithTimeout(60 * time.Second).Should(Equal(state.BuildCanceled))
			for _, k := range all {
				Expect(state.Job.Terminal(jobState(ctx, f, k)())).To(BeTrue(), k)
			}
			Expect(jobState(ctx, f, "done")()).To(Equal(state.JobFinished))
			Expect(jobOf(ctx, f, abandons).Finish.ExitStatus).To(Equal("-1"))
			for _, k := range all {
				if k != "done" {
					Expect(jobOf(ctx, f, k).Canceled).To(Equal(items.Canceled{CancelReason: "superseded", CanceledBy: "spec"}), k)
				}
			}
			for _, envID := range []string{finishEnv, abandonEnv} {
				Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			}

			By("changing nothing more once the redelivered events have settled")
			snapshot := func() map[string]state.Version {
				out := map[string]state.Version{}
				for _, k := range all {
					out[k] = jobOf(ctx, f, k).Version
				}
				it, err := f.table.Get(ctx, items.BuildKey("b"), true)
				Expect(err).NotTo(HaveOccurred())
				b, err := items.Decode[items.Build](it)
				Expect(err).NotTo(HaveOccurred())
				out["build b"] = b.Version
				return out
			}
			settled := snapshot()
			Consistently(snapshot).WithTimeout(5 * time.Second).Should(Equal(settled))
			Expect(buildState(ctx, f)()).To(Equal(state.BuildCanceled))
			provisions, _ := f.backend.counts()
			Expect(provisions).To(HaveLen(4), "no job the cancel ended took a slot another's end released")
			Expect(provisions).To(HaveEach(Equal(1)))
			g, err := items.GlobalCapacity(ctx, f.table)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func() int {
				g, err = items.GlobalCapacity(ctx, f.table)
				Expect(err).NotTo(HaveOccurred())
				return g.InUse
			}).WithTimeout(30 * time.Second).Should(BeZero())
		}, SpecTimeout(3*time.Minute))
	})
