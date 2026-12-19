package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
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
	"github.com/steading-ai/thresh/internal/domain/recovery"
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
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

// revocations publishes nothing, as params, and counts the tokens revoked:
// a job's by `<envID>/<jobID>`, an agent's by environment.
type revocations struct {
	params
	mu    sync.Mutex
	jobs  map[string]int
	agent map[string]int
}

func (r *revocations) RevokeJobToken(_ context.Context, envID, jobID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs[envID+"/"+jobID]++
	return nil
}

func (r *revocations) RevokeAgentToken(_ context.Context, envID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.agent[envID]++
	return nil
}

func (r *revocations) count(m map[string]int, key string) func() int {
	return func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return m[key]
	}
}

// prefixed names each schedule after the fixture, since the stack's one
// Scheduler is shared by every spec that runs at the same time.
type prefixed struct {
	timers.Schedules
	prefix string
}

func (p prefixed) EnsureRate(ctx context.Context, name string, every time.Duration, input string) error {
	return p.Schedules.EnsureRate(ctx, p.prefix+name, every, input)
}

func (p prefixed) Delete(ctx context.Context, name string) error {
	return p.Schedules.Delete(ctx, p.prefix+name)
}

var _ = Describe("recovering abandoned jobs and lost environments through the table's stream and the timers", Ordered,
	Label(testsupport.Integration, testsupport.Req(21), testsupport.Req(1), testsupport.Req(2), testsupport.Req(20)), func() {
		// The recovery deadlines, short enough for a spec to wait out.
		const (
			acquireWindow = 3 * time.Second
			heartbeatLoss = 3 * time.Second
			notStarted    = 2 * time.Second
			grace         = 2 * time.Second
			teardownGrace = 3 * time.Second
			tolerance     = time.Second
		)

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

		// fixture is a per-spec table whose writers arm the recovery
		// deadlines; the reactor with the provisioner's, the scheduler's,
		// the DAG's, the deadline, the recovery and the reconciler's
		// handlers over a fake backend; and the timers function's
		// Dispatcher, with the consequences and the reconciler cmd/timers
		// wires, fed from a timers queue of the fixture's own unless the
		// spec drops every timer.
		type fixture struct {
			table      *store.Table
			backend    *backend
			tokens     *revocations
			jobs       *job.Service
			agents     *agent.Service
			dispatcher *timers.Dispatcher
			schedule   string
		}

		// envLifetime and buildLifetime arm those deadlines too, when not
		// zero.
		type options struct {
			redeliver, dropTimers      bool
			envLifetime, buildLifetime time.Duration
		}

		newFixture := func(ctx context.Context, o options) *fixture {
			GinkgoHelper()
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-recovery")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			f := &fixture{table: store.New(db, def.Name)}
			after := map[state.TimerKind]time.Duration{
				state.AcquireWindowTimer: acquireWindow, state.HeartbeatLossTimer: heartbeatLoss,
				state.AcceptedNotStartedTimer: notStarted, state.TerminationGraceTimer: grace,
				state.TeardownGraceTimer: teardownGrace,
			}
			if o.envLifetime > 0 {
				after[state.EnvLifetimeTimer] = o.envLifetime
			}
			if o.buildLifetime > 0 {
				after[state.BuildLifetimeTimer] = o.buildLifetime
			}
			f.table.SetDeadlines(store.Deadlines{After: after})
			Expect(items.EnsureGlobalCapacity(ctx, f.table, 5)).To(Succeed())
			createQueue(ctx, f.table, "q")

			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			f.tokens = &revocations{jobs: map[string]int{}, agent: map[string]int{}}
			p := &provision.Provisioner{
				Store: items.Provisioning{Table: f.table}, Credentials: f.tokens, Tokens: f.tokens,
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

			q, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(testkit.RunName("timers-recovery"))})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) { _, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl}) })
			attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
			Expect(err).NotTo(HaveOccurred())
			sa := timeradapters.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers"}
			router := &timers.Router{Scheduler: sa, Delay: timeradapters.Delay{API: queues, QueueURL: aws.ToString(q.QueueUrl)}}
			prefix := testkit.RunName("recovery") + "-"
			f.schedule = prefix + timers.ReconcilerSchedule
			DeferCleanup(func(ctx context.Context) { _ = sa.Delete(ctx, f.schedule) })

			prov := items.Provisioning{Table: f.table}
			passes := &inline{h: &sched.Handler{
				Scheduler: &sched.Scheduler{Store: items.Scheduling{Table: f.table}, Reserver: &provision.Provisioner{Store: prov, NewID: newID}},
				Waiting:   prov, Log: log,
				Activity:  func(ctx context.Context) (int, error) { return items.Activity(ctx, f.table) },
				Schedules: prefixed{sa, prefix}, ReconcileEvery: time.Minute, Timers: &armedTimers{},
			}}
			passes.h.Enqueuer = passes
			f.jobs = &job.Service{Store: items.Jobs{Table: f.table}}
			f.agents = &agent.Service{Store: items.Agents{Table: f.table}, Tokens: agentTokens{}}
			rec := &recovery.Service{Jobs: f.jobs, Envs: p, Store: prov}

			reg := &reactor.Registry{}
			handlers.Deadlines(reg, router)
			handlers.Provision(reg, p)
			handlers.Scheduling(reg, passes, prov)
			evaluator := &build.Evaluator{Store: items.Builds{Table: f.table}}
			canceler := &cancel.Service{Store: items.Builds{Table: f.table}}
			handlers.DAG(reg, evaluator)
			handlers.Cancel(reg, canceler, evaluator)
			handlers.Recovery(reg, rec, p)
			handlers.Activity(reg, passes)
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = o.redeliver
			shim := streams.New(cfg, aws.ToString(desc.Table.LatestStreamArn), "pk", st, nil, lambdaInvoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
			runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()

			// The timers function, as cmd/timers wires it, without the
			// provisioner's backend: teardown grace's Terminate is the
			// reactor's.
			d := &timers.Dispatcher{Log: log}
			envs := &provision.Provisioner{Store: prov}
			fromTimers := &recovery.Service{Jobs: f.jobs, Envs: envs, Store: prov}
			consequences := map[state.TimerKind]func(context.Context, string) error{
				state.TerminationGraceTimer:   f.jobs.TerminationGrace,
				state.AcceptedNotStartedTimer: fromTimers.AcceptedNotStarted,
				state.HeartbeatLossTimer:      fromTimers.HeartbeatLoss,
				state.AcquireWindowTimer:      fromTimers.AcquireWindow,
				state.TeardownGraceTimer:      fromTimers.TeardownGrace,
				state.EnvLifetimeTimer: func(ctx context.Context, id string) error {
					return envs.Expire(ctx, id, state.EnvLifetime)
				},
				state.BuildLifetimeTimer: canceler.Expire,
			}
			kinds := map[state.TimerKind]bool{}
			for k, c := range consequences {
				d.Register(timers.Kind(k), timers.Handler{
					Epoch: items.Deadlines{Table: f.table}.Epoch(k),
					Fire:  func(ctx context.Context, fired timers.Fired) error { return c(ctx, fired.Entity) },
				})
				kinds[k] = true
			}
			d.Reconciler = &timers.Reconciler{
				Steps: []timers.Step{&recovery.Sweep{
					Store: items.Sweeps{Table: f.table},
					Fire: func(ctx context.Context, due recovery.Due) error {
						return d.Dispatch(ctx, timers.Fired{Kind: timers.Kind(due.Kind), Entity: due.Entity, Epoch: due.Epoch})
					},
					Kinds: kinds, Tolerance: tolerance,
				}},
				Cursors: timers.MemoryCursors{}, PageSize: 100, Budget: 10 * time.Second,
			}
			f.dispatcher = d
			fired := make(chan struct{})
			go func() {
				defer close(fired)
				for runCtx.Err() == nil {
					out, err := queues.ReceiveMessage(runCtx, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: 10})
					if err != nil {
						continue
					}
					if o.dropTimers {
						for _, m := range out.Messages {
							_, _ = queues.DeleteMessage(runCtx, &sqs.DeleteMessageInput{QueueUrl: q.QueueUrl, ReceiptHandle: m.ReceiptHandle})
						}
						continue
					}
					ev := events.SQSEvent{}
					for _, m := range out.Messages {
						ev.Records = append(ev.Records, events.SQSMessage{MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body)})
					}
					if o.redeliver {
						if _, err := d.HandleSQS(runCtx, ev); err != nil {
							log.Error("timers", "err", err)
						}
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

		// create writes build b of one step, a, running, with its graph
		// and its job runnable in queue q, counted in its pipeline's share.
		create := func(ctx context.Context, f *fixture, yaml string) {
			GinkgoHelper()
			p, err := pipeline.Parse(strings.NewReader(yaml))
			Expect(err).NotTo(HaveOccurred())
			Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
			g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
			Expect(err).NotTo(HaveOccurred())
			raw, err := json.Marshal(g)
			Expect(err).NotTo(HaveOccurred())
			node := items.GraphNode{Jobs: []items.GraphJob{{ID: "a"}}}
			if r := p.Steps[0].Retry; r != nil {
				rules, err := json.Marshal(r)
				Expect(err).NotTo(HaveOccurred())
				node.Retry = string(rules)
			}
			gi := items.BuildGraph{BuildID: "b", Version: state.First, Graph: string(raw), Nodes: []items.GraphNode{node}}
			j := items.Job{
				ID: "a", BuildID: "b", StepID: "a", Attempt: 1, PipelineID: "p", ClusterID: "q", QueueID: "q",
				State: state.JobRunnable, Version: state.First, ScheduledAt: items.Time(time.Unix(0, 0)),
			}
			j.SetRunnable(time.Now())
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			var tx store.Tx
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
			tx.Update(items.ShareKey("q", "p"), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
			Expect(f.table.Write(ctx, &tx)).To(Succeed())
			for _, v := range []items.Keyed{gi, items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First}} {
				it, err := items.Encode(v)
				Expect(err).NotTo(HaveOccurred())
				if _, ok := v.(items.Build); ok {
					// Armed as a submission arms it, when configured.
					f.table.CreateDeadlines(it, state.EntityBuild, state.Build.CreateTimers())
				}
				Expect(f.table.Create(ctx, it)).To(Succeed())
			}
			Expect(itemstest.CountActivity(ctx, f.table, "b")).To(Succeed())
		}
		const plain = "steps:\n  - key: a\n    command: x\n"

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
		envOf := func(ctx context.Context, f *fixture, id string) items.Environment {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.EnvironmentKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			e, err := items.Decode[items.Environment](it)
			Expect(err).NotTo(HaveOccurred())
			return e
		}
		envState := func(ctx context.Context, f *fixture, id string) func() state.EnvState {
			return func() state.EnvState { return envOf(ctx, f, id).State }
		}
		inUse := func(ctx context.Context, f *fixture) func() int {
			return func() int {
				g, err := items.GlobalCapacity(ctx, f.table)
				Expect(err).NotTo(HaveOccurred())
				return g.InUse
			}
		}
		// attempts lists the IDs of step a's jobs, in attempt order: the
		// graph names the latest, and each retry the attempt it retries.
		attempts := func(ctx context.Context, f *fixture) func() []string {
			return func() []string {
				it, err := f.table.Get(ctx, items.BuildGraphKey("b"), true)
				Expect(err).NotTo(HaveOccurred())
				g, err := items.Decode[items.BuildGraph](it)
				Expect(err).NotTo(HaveOccurred())
				var ids []string
				for id := g.Nodes[0].Jobs[0].ID; id != ""; id = jobOf(ctx, f, id).RetryOf {
					ids = append(ids, id)
				}
				slices.Reverse(ids)
				return ids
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
		// acquired registers job id's environment's agent and acquires the
		// job, as the edge does, and returns the environment.
		acquired := func(ctx context.Context, f *fixture, id string) string {
			GinkgoHelper()
			envID := reserved(ctx, f, id)
			_, err := f.agents.Register(ctx, envID, id, agent.Agent{Name: "agent-" + id})
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Jobs{Table: f.table}.Job(ctx, id)
			Expect(err).NotTo(HaveOccurred())
			Expect(items.Jobs{Table: f.table}.Acquire(ctx, j, job.Fields{AcquiredAt: time.Now()})).To(Succeed())
			return envID
		}
		// run also starts it.
		run := func(ctx context.Context, f *fixture, id string) string {
			GinkgoHelper()
			envID := acquired(ctx, f, id)
			Expect(f.jobs.Start(ctx, envID, id, time.Now().UTC().Format(time.RFC3339))).To(Succeed())
			Expect(jobState(ctx, f, id)()).To(Equal(state.JobRunning))
			return envID
		}

		// resolved asserts the outcome every case shares: job id is lost
		// with exit status -1, its environment is terminated and its slot
		// released, and its tokens are revoked.
		resolved := func(ctx context.Context, f *fixture, id, envID string) {
			GinkgoHelper()
			Eventually(jobState(ctx, f, id)).WithTimeout(30 * time.Second).Should(Equal(state.JobLost))
			Expect(jobOf(ctx, f, id).Finish).To(HaveField("ExitStatus", job.LostExitStatus))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Eventually(inUse(ctx, f)).WithTimeout(30 * time.Second).Should(BeZero())
			Eventually(f.tokens.count(f.tokens.jobs, envID+"/"+id)).WithTimeout(30*time.Second).Should(BeNumerically(">=", 1), "the job's token")
			Eventually(f.tokens.count(f.tokens.agent, envID)).WithTimeout(30*time.Second).Should(BeNumerically(">=", 1), "the agent's token")
		}

		It("loses a job its agent accepted and never started", func(ctx SpecContext) {
			f := newFixture(ctx, options{})
			create(ctx, f, plain)
			envID := acquired(ctx, f, "a")
			resolved(ctx, f, "a", envID)
		})

		It("keeps a heartbeating agent's job running, and loses it once the heartbeats stop", func(ctx SpecContext) {
			f := newFixture(ctx, options{})
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			deadline := time.Now().Add(2 * heartbeatLoss)
			for time.Now().Before(deadline) {
				_, err := f.agents.Heartbeat(ctx, envID)
				Expect(err).NotTo(HaveOccurred())
				Expect(jobState(ctx, f, "a")()).To(Equal(state.JobRunning), "each heartbeat renews the deadline")
				time.Sleep(heartbeatLoss / 6)
			}
			resolved(ctx, f, "a", envID)
		})

		DescribeTable("loses a running job whose environment ends without a finish",
			func(ctx SpecContext, end func(b *fake.Backend, envID string) error) {
				f := newFixture(ctx, options{})
				create(ctx, f, plain)
				envID := run(ctx, f, "a")
				Expect(end(f.backend.Backend, envID)).To(Succeed())
				resolved(ctx, f, "a", envID)
			},
			Entry("its agent exited", func(b *fake.Backend, envID string) error { return b.Exit(envID, 137) }),
			Entry("the backend lost it", func(b *fake.Backend, envID string) error { return b.Lose(envID, "host vanished") }),
		)

		It("gives up a job whose environments never register, lost at the third, and terminates each", func(ctx SpecContext) {
			f := newFixture(ctx, options{})
			create(ctx, f, plain)
			var envs []string
			for len(envs) < provision.GiveUpAfter {
				Eventually(func() string { return jobOf(ctx, f, "a").EnvID }).WithTimeout(30 * time.Second).ShouldNot(BeElementOf(append([]string{""}, envs...)))
				envs = append(envs, jobOf(ctx, f, "a").EnvID)
				if len(envs) < provision.GiveUpAfter {
					Eventually(jobState(ctx, f, "a")).WithTimeout(30*time.Second).Should(BeElementOf(state.JobRunnable, state.JobProvisioning), "requeued without spending a retry")
				}
			}
			Eventually(jobState(ctx, f, "a")).WithTimeout(30 * time.Second).Should(Equal(state.JobLost))
			Expect(jobOf(ctx, f, "a").Finish).To(Equal(&items.JobFinish{ExitStatus: job.LostExitStatus, SignalReason: provision.GiveUpSignalReason}))
			for _, envID := range envs {
				Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
				Eventually(f.tokens.count(f.tokens.agent, envID)).WithTimeout(30 * time.Second).Should(BeNumerically(">=", 1))
			}
			Eventually(inUse(ctx, f)).WithTimeout(30 * time.Second).Should(BeZero())
			Consistently(func() string { return jobOf(ctx, f, "a").EnvID }).WithTimeout(acquireWindow).Should(Equal(envs[len(envs)-1]), "no fourth environment")
		})

		for _, redeliver := range []bool{false, true} {
			It(fmt.Sprintf("retries a lost job once in a new environment by an {exit_status: -1, limit: 1} rule, the first lost by its heartbeat deadline and the retry by its exit (redelivered: %t)", redeliver), func(ctx SpecContext) {
				f := newFixture(ctx, options{redeliver: redeliver})
				create(ctx, f, plain+"    retry:\n      automatic:\n        - exit_status: -1\n          limit: 1\n")
				first := run(ctx, f, "a")
				resolved(ctx, f, "a", first)
				Eventually(attempts(ctx, f)).WithTimeout(30 * time.Second).Should(HaveLen(2))
				retry := attempts(ctx, f)()[1]
				Expect(jobOf(ctx, f, retry).RetryOf).To(Equal("a"))
				lost := jobOf(ctx, f, "a")
				Consistently(func() items.Job { return jobOf(ctx, f, "a") }).WithTimeout(2*heartbeatLoss).Should(Equal(lost), "one lost transition, however often its deadline and records arrive")

				second := run(ctx, f, retry)
				Expect(second).NotTo(Equal(first), "a new environment")
				Expect(f.backend.Exit(second, 137)).To(Succeed())
				resolved(ctx, f, retry, second)
				Consistently(attempts(ctx, f)).WithTimeout(3*time.Second).Should(HaveLen(2), "the rule's limit is spent")
			})
		}

		// heartbeating keeps job id's agent heartbeating until done reports
		// true, so no heartbeat loss ends the job first.
		heartbeating := func(ctx context.Context, f *fixture, envID string, done func() bool) {
			GinkgoHelper()
			deadline := time.Now().Add(time.Minute)
			for !done() {
				Expect(time.Now().Before(deadline)).To(BeTrue(), "still waiting after a minute")
				_, err := f.agents.Heartbeat(ctx, envID)
				Expect(err).NotTo(HaveOccurred())
				time.Sleep(heartbeatLoss / 6)
			}
		}

		It("drains an environment past its lifetime, terminates it and loses its running job", Label(testsupport.Req(23)), func(ctx SpecContext) {
			f := newFixture(ctx, options{envLifetime: 4 * time.Second})
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			heartbeating(ctx, f, envID, func() bool { return envState(ctx, f, envID)() != state.EnvBound })
			Expect(envState(ctx, f, envID)()).To(BeElementOf(state.EnvDraining, state.EnvTerminated), "drained by its lifetime")
			resolved(ctx, f, "a", envID)
		})

		It("cancels a build past its lifetime, its running job canceled at its termination grace, as a cancel does", Label(testsupport.Req(22), testsupport.Req(23)), func(ctx SpecContext) {
			f := newFixture(ctx, options{buildLifetime: 4 * time.Second})
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			buildOf := func() items.Build {
				it, err := f.table.Get(ctx, items.BuildKey("b"), true)
				Expect(err).NotTo(HaveOccurred())
				b, err := items.Decode[items.Build](it)
				Expect(err).NotTo(HaveOccurred())
				return b
			}
			heartbeating(ctx, f, envID, func() bool { return jobOf(ctx, f, "a").State != state.JobRunning })
			Expect(buildOf().State).To(BeElementOf(state.BuildCanceling, state.BuildCanceled))
			Eventually(jobState(ctx, f, "a")).WithTimeout(30*time.Second).Should(Equal(state.JobCanceled), "its agent never finishes it")
			Expect(jobOf(ctx, f, "a").Finish).To(HaveField("ExitStatus", job.LostExitStatus))
			Eventually(func() state.BuildState { return buildOf().State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildCanceled))
			Expect(buildOf().CancelReason).To(Equal("the build's lifetime passed"))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
		})

		It("resolves a job whose heartbeat timer never arrived within one reconciler pass", func(ctx SpecContext) {
			f := newFixture(ctx, options{dropTimers: true})
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			time.Sleep(heartbeatLoss + tolerance + time.Second)
			Expect(jobState(ctx, f, "a")()).To(Equal(state.JobRunning), "its timer was dropped")
			Expect(f.dispatcher.Dispatch(ctx, timers.Fired{Kind: timers.Reconcile})).To(Succeed())
			Expect(jobState(ctx, f, "a")()).To(Equal(state.JobLost), "resolved within the pass")
			resolved(ctx, f, "a", envID)
		})

		It("ends a draining environment whose terminated report was lost at its teardown grace, releasing its slot", func(ctx SpecContext) {
			f := newFixture(ctx, options{})
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			f.backend.Script(envID, fake.Script{DropTerminated: true})
			Expect(f.jobs.Finish(ctx, envID, "a", job.Finish{ExitStatus: "0", FinishedAt: time.Now().UTC().Format(time.RFC3339)})).To(Succeed())
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvDraining))
			Eventually(f.backend.Live).WithTimeout(30*time.Second).ShouldNot(ContainElement(envID), "terminated, unreported")
			Expect(inUse(ctx, f)()).To(Equal(1))
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Eventually(inUse(ctx, f)).WithTimeout(30 * time.Second).Should(BeZero())
			Expect(jobOf(ctx, f, "a").State).To(Equal(state.JobFinished))
		})

		It("keeps the reconciler's schedule while an environment is live, and deletes it once none is", Label(testsupport.Req(17), testsupport.Req(23)), func(ctx SpecContext) {
			f := newFixture(ctx, options{})
			exists := func() bool {
				_, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(f.schedule)})
				return err == nil
			}
			Expect(exists()).To(BeFalse())
			create(ctx, f, plain)
			envID := run(ctx, f, "a")
			Eventually(exists).WithTimeout(30 * time.Second).Should(BeTrue())
			Expect(f.jobs.Finish(ctx, envID, "a", job.Finish{ExitStatus: "0", FinishedAt: time.Now().UTC().Format(time.RFC3339)})).To(Succeed())
			Eventually(envState(ctx, f, envID)).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Eventually(exists).WithTimeout(30 * time.Second).Should(BeFalse())
		})
	})
