// Package integration_test runs the provisioner's handlers against the
// stack: jobs written to the table reach the reactor through its stream and
// the streams shim, and environments come from the fake backend.
package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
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
	"github.com/steading-ai/thresh/internal/timers"
)

// codec gives the reactor the store's stream decoding, as cmd/reactor does.
type codec struct{}

func (codec) Decode(key reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	entity, v, err := items.DecodeStream(key.PK, key.SK, image)
	if err != nil {
		return reactor.Entity(entity), nil, err
	}
	view, err := items.View(v)
	return reactor.Entity(entity), view, err
}

// invoker hands each batch to the reactor in process, as the shim invokes
// the Lambda, and records in_use at every write of the global counter,
// including writes that change only its waiting queues.
type invoker struct {
	r     *reactor.Reactor
	mu    sync.Mutex
	inUse []int
	// backoffs counts the writes that changed a queue counter's
	// backoff_until.
	backoffs int
}

func (i *invoker) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var ev events.DynamoDBEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	i.mu.Lock()
	for _, rec := range ev.Records {
		if strings.HasPrefix(rec.Change.Keys["pk"].String(), "CAPACITY#QUEUE#") &&
			rec.Change.NewImage["backoff_until"].String() != rec.Change.OldImage["backoff_until"].String() {
			i.backoffs++
		}
		if rec.Change.Keys["pk"].String() != items.GlobalCapacityKey.PK {
			continue
		}
		if v, ok := rec.Change.NewImage["in_use"]; ok {
			n, err := strconv.Atoi(v.Number())
			if err != nil {
				i.mu.Unlock()
				return nil, err
			}
			i.inUse = append(i.inUse, n)
		}
	}
	i.mu.Unlock()
	resp, err := i.r.Handle(ctx, ev)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}

// backoffWrites returns how many writes changed a queue's backoff_until.
func (i *invoker) backoffWrites() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.backoffs
}

// observed returns the values in_use has taken, in stream order.
func (i *invoker) observed() []int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]int(nil), i.inUse...)
}

// backend wraps the fake, counting Provision and Terminate calls, refusing
// the first Provision of the jobs in failOnce, making the environments of
// the jobs in failLaunch fail after it accepts them, and holding Terminate
// while held is open.
type backend struct {
	*fake.Backend
	mu         sync.Mutex
	provisions map[string]int
	failOnce   map[string]bool
	failLaunch map[string]bool
	// refuse is how many more of a job's Provisions are refused for now,
	// the nth refusal with RetryAfter n times retryAfter, as a backend
	// backs off further each time.
	refuse     map[string]int
	refused    map[string]int
	retryAfter time.Duration
	terminated map[string]int
	held       chan struct{}
}

func (b *backend) Provision(ctx context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	b.mu.Lock()
	b.provisions[spec.ID]++
	fail := b.failOnce[spec.JobID]
	delete(b.failOnce, spec.JobID)
	if b.refuse[spec.JobID] > 0 {
		b.refuse[spec.JobID]--
		b.refused[spec.JobID]++
		wait := time.Duration(b.refused[spec.JobID]) * b.retryAfter
		b.mu.Unlock()
		return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: wait, Reason: "rate limited"}
	}
	if b.failLaunch[spec.JobID] {
		delete(b.failLaunch, spec.JobID)
		b.Script(spec.ID, fake.Script{FailReason: "no capacity in zone"})
	}
	b.mu.Unlock()
	if fail {
		return exec.Handle{}, &exec.CapacityError{Reason: "vCPU quota exhausted"}
	}
	return b.Backend.Provision(ctx, spec)
}

func (b *backend) Terminate(ctx context.Context, id string) error {
	b.mu.Lock()
	b.terminated[id]++
	held := b.held
	b.mu.Unlock()
	if held != nil {
		<-held
	}
	return b.Backend.Terminate(ctx, id)
}

func (b *backend) counts() (provisions, terminates map[string]int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	provisions, terminates = map[string]int{}, map[string]int{}
	for k, v := range b.provisions {
		provisions[k] = v
	}
	for k, v := range b.terminated {
		terminates[k] = v
	}
	return provisions, terminates
}

// params publishes nothing: the fake backend reads no credential.
type params struct{}

func (params) Bootstrap(_ context.Context, envID, _ string) (string, error) {
	return "/thresh/env/" + envID + "/acquisition-token", nil
}

func (params) Withdraw(context.Context, string) error { return nil }

func (params) RevokeJobToken(context.Context, string, string) error { return nil }

func (params) RevokeAgentToken(context.Context, string) error { return nil }

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// inline runs each pass it is sent at once, in process, through the
// scheduler function's handler, as the scheduling queue delivers it to
// the function: one pass at a time for each queue. A pass to be retried
// fails the enqueue, so the stream record that triggered it is
// delivered again.
type inline struct {
	h  *scheduler.Handler
	mu sync.Map // queue → *sync.Mutex
}

// armedTimers records the timers a pass arms, which a spec fires itself.
type armedTimers struct {
	mu    sync.Mutex
	fired []timers.Fired
	at    []time.Time
}

func (a *armedTimers) Arm(_ context.Context, kind timers.Kind, entity string, epoch int64, at time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fired = append(a.fired, timers.Fired{Kind: kind, Entity: entity, Epoch: epoch})
	a.at = append(a.at, at)
	return nil
}

func (a *armedTimers) Disarm(context.Context, timers.Kind, string) error { return nil }

// armed returns the timers armed so far and when each is due.
func (a *armedTimers) armed() ([]timers.Fired, []time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.fired), slices.Clone(a.at)
}

func (in *inline) Enqueue(ctx context.Context, queue, dedup string) error {
	m, _ := in.mu.LoadOrStore(queue, &sync.Mutex{})
	m.(*sync.Mutex).Lock()
	defer m.(*sync.Mutex).Unlock()
	resp, err := in.h.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{{MessageId: dedup, Body: scheduler.Encode(queue)}}})
	if err != nil {
		return err
	}
	if len(resp.BatchItemFailures) > 0 {
		return fmt.Errorf("the pass for queue %s is to be retried", queue)
	}
	return nil
}

var _ = Describe("the provisioner fed by the table's stream", Ordered,
	Label(testsupport.Integration, testsupport.Req(1), testsupport.Req(11), testsupport.Req(12), testsupport.Req(14), testsupport.Req(20)), func() {
		var (
			db        *dynamodb.Client
			st        *dynamodbstreams.Client
			endpoints devstack.Endpoints
			awsCfg    aws.Config
		)

		BeforeAll(func(ctx SpecContext) {
			endpoints = stack.Use(ctx)
			cfg := aws.Config{
				Region:      devstack.Region,
				Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			awsCfg = cfg
		})

		// fixture is a per-spec copy of the table, with the global counter
		// at its limit, the provisioner's handlers and a wrapped fake.
		type fixture struct {
			table   *store.Table
			backend *backend
			invoker *invoker
			// timers records what passes arm, and fire hands a timer's
			// firing to the timers function's dispatcher.
			timers *armedTimers
			fire   *timers.Dispatcher
			// clock, when a configure function sets it, is the time
			// passes and reservations read.
			clock func() time.Time
		}

		// newFixture makes the table and starts the shim, redelivering
		// every batch when redeliver is set.
		newFixture := func(ctx context.Context, limit int, redeliver bool, configure ...func(*fixture, *provision.Provisioner)) *fixture {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-provision")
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

			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			p := &provision.Provisioner{
				Store: items.Provisioning{Table: f.table}, Credentials: params{}, Tokens: params{},
				NewID: newID, Endpoint: "http://edge/v3", Lifetime: time.Hour,
			}
			f.backend = &backend{provisions: map[string]int{}, failOnce: map[string]bool{}, failLaunch: map[string]bool{}, terminated: map[string]int{}, refuse: map[string]int{}, refused: map[string]int{}}
			f.backend.Backend = fake.New(exec.SinkFunc(func(ev exec.Event) {
				if err := p.Observe(context.Background(), ev); err != nil {
					log.Error("observe", "event", ev, "err", err)
				}
			}), fake.Options{Limits: exec.Limits{Rate: 1000, Burst: 100}})
			DeferCleanup(f.backend.Close)
			p.Backend = f.backend
			for _, c := range configure {
				c(f, p)
			}

			prov := items.Provisioning{Table: f.table, Now: f.clock}
			reserver := &provision.Provisioner{Store: prov, NewID: newID, Now: f.clock}
			f.timers = &armedTimers{}
			passes := &inline{h: &scheduler.Handler{
				Scheduler: &scheduler.Scheduler{Store: items.Scheduling{Table: f.table}, Reserver: reserver, Now: f.clock},
				Waiting:   prov, Timers: f.timers, Log: log,
			}}
			// With no Burst cap, no pass enqueues another while it holds
			// its queue.
			passes.h.Enqueuer = passes
			f.fire = &timers.Dispatcher{Log: log}
			f.fire.Register(scheduler.BackoffTimer, scheduler.Backoff(items.Scheduling{Table: f.table}, passes))
			f.fire.Register(scheduler.MonthTimer, scheduler.MonthStart(prov, passes))
			// A launch retry, as cmd/timers wires it: firing writes, and the
			// reactor launches.
			f.fire.Register(timers.Kind(state.LaunchRetryTimer), timers.Handler{
				Epoch: items.Deadlines{Table: f.table}.Epoch(state.LaunchRetryTimer),
				Fire: func(ctx context.Context, fd timers.Fired) error {
					return reserver.RetryLaunch(ctx, fd.Entity, fd.Epoch)
				},
			})
			reg := &reactor.Registry{}
			handlers.Provision(reg, p)
			handlers.Scheduling(reg, passes, prov)
			f.invoker = &invoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}

			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = redeliver
			// The counter's records too, which the reactor's filter drops and
			// no handler reads, so the invoker sees every write of it.
			cfg.FilterSortKeys = append(slices.Clone(cfg.FilterSortKeys), items.GlobalCapacityKey.SK)
			shim := streams.New(cfg, aws.ToString(out.Table.LatestStreamArn), "pk", st, nil, f.invoker, log)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })
			return f
		}

		// submitIn creates n runnable jobs in queue, j01 to jn, in that
		// order, after offset others, each counted in its pipeline's share
		// of the queue as a job's transition into runnable counts it.
		submitIn := func(ctx context.Context, f *fixture, queue string, offset, n int) {
			createQueue(ctx, f.table, queue)
			for i := offset + 1; i <= offset+n; i++ {
				j := items.Job{
					ID: fmt.Sprintf("j%02d", i), BuildID: "b", StepID: "s", Attempt: 1, PipelineID: "p", QueueID: queue,
					State: state.JobRunnable, Version: state.First, UploadOrder: uint64(i),
					ScheduledAt: items.Time(time.Unix(0, 0)),
				}
				j.SetRunnable(time.Now())
				it, err := items.Encode(j)
				Expect(err).NotTo(HaveOccurred())
				var tx store.Tx
				tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
				tx.Update(items.ShareKey(queue, j.PipelineID), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
				Expect(f.table.Write(ctx, &tx)).To(Succeed())
			}
		}

		// submit creates n runnable jobs, j01 to jn, in queue q.
		submit := func(ctx context.Context, f *fixture, n int) { submitIn(ctx, f, "q", 0, n) }

		job := func(ctx context.Context, f *fixture, id string) items.Job {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		env := func(ctx context.Context, f *fixture, id string) items.Environment {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.EnvironmentKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			e, err := items.Decode[items.Environment](it)
			Expect(err).NotTo(HaveOccurred())
			return e
		}

		// states counts the jobs j01 to jn by state.
		states := func(ctx context.Context, f *fixture, n int) map[state.JobState]int {
			out := map[state.JobState]int{}
			for i := 1; i <= n; i++ {
				out[job(ctx, f, fmt.Sprintf("j%02d", i)).State]++
			}
			return out
		}

		inUse := func(ctx context.Context, f *fixture) int {
			g, err := items.GlobalCapacity(ctx, f.table)
			Expect(err).NotTo(HaveOccurred())
			return g.InUse
		}

		// finish moves job id to finished, as the edge does on an accepted
		// finish.
		finish := func(ctx context.Context, f *fixture, id string) {
			GinkgoHelper()
			j := job(ctx, f, id)
			_, err := f.table.Transition(ctx, items.JobKey(id), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished))
			})
			Expect(err).NotTo(HaveOccurred())
		}

		// reserved lists the jobs j01 to jn that hold an environment.
		reserved := func(ctx context.Context, f *fixture, n int) []string {
			var out []string
			for i := 1; i <= n; i++ {
				if id := fmt.Sprintf("j%02d", i); job(ctx, f, id).EnvID != "" {
					out = append(out, id)
				}
			}
			return out
		}

		It("launches nothing for a job of a canceling build, and ends its environment once the job is canceled", Label(testsupport.Req(11)), func(ctx SpecContext) {
			f := newFixture(ctx, 2, true)
			it, err := items.Encode(items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildCanceling, Version: state.First})
			Expect(err).NotTo(HaveOccurred())
			Expect(f.table.Create(ctx, it)).To(Succeed())
			submit(ctx, f, 1)
			Eventually(func() []string { return reserved(ctx, f, 1) }).WithTimeout(30*time.Second).Should(Equal([]string{"j01"}), "a pass reserves it before the build's CancelJobs effect reaches it")
			envID := job(ctx, f, "j01").EnvID
			Consistently(func() map[string]int { p, _ := f.backend.counts(); return p }).WithTimeout(3*time.Second).Should(BeEmpty(), "no instance is launched for it")
			Expect(env(ctx, f, envID).State).To(Equal(state.EnvRequested))

			j := job(ctx, f, "j01")
			_, err = f.table.Transition(ctx, items.JobKey("j01"), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobCanceled))
			})
			Expect(err).NotTo(HaveOccurred())
			Eventually(func() state.EnvState { return env(ctx, f, envID).State }).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Eventually(func() int { return inUse(ctx, f) }).WithTimeout(30 * time.Second).Should(BeZero())
			provisions, terminates := f.backend.counts()
			Expect(provisions).To(BeEmpty())
			Expect(terminates).To(BeEmpty(), "the backend never had it")
		})

		It("never lets the counter pass the global limit, and fills a slot only once its environment terminates", func(ctx SpecContext) {
			f := newFixture(ctx, 5, false)
			submit(ctx, f, 20)

			Eventually(func() map[state.JobState]int { return states(ctx, f, 20) }).WithTimeout(30 * time.Second).
				Should(Equal(map[state.JobState]int{state.JobProvisioning: 5, state.JobRunnable: 15}))
			Consistently(func() int { return inUse(ctx, f) }).WithTimeout(2 * time.Second).Should(Equal(5))

			first := reserved(ctx, f, 20)
			finish(ctx, f, first[0])
			envID := job(ctx, f, first[0]).EnvID
			Eventually(func() state.EnvState { return env(ctx, f, envID).State }).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
			Eventually(func() map[state.JobState]int { return states(ctx, f, 20) }).WithTimeout(30 * time.Second).
				Should(Equal(map[state.JobState]int{state.JobFinished: 1, state.JobProvisioning: 5, state.JobRunnable: 14}))
			Consistently(func() []string { return reserved(ctx, f, 20) }).WithTimeout(3 * time.Second).Should(HaveLen(6))

			Expect(f.invoker.observed()).To(HaveEach(BeNumerically("<=", 5)), "every write of the counter")
			Expect(f.invoker.observed()).To(ContainElement(4), "the slot is released before it is taken again")
		})

		It("provisions each environment once and ends at the same counter when every batch is delivered twice", func(ctx SpecContext) {
			f := newFixture(ctx, 3, true)
			submit(ctx, f, 5)
			Eventually(func() int { return len(reserved(ctx, f, 5)) }).WithTimeout(30 * time.Second).Should(Equal(3))
			// A job finishes in its environment, so only once that is
			// launched: Launch provisions nothing for a job already ended.
			Eventually(func() map[string]int { p, _ := f.backend.counts(); return p }).WithTimeout(30 * time.Second).Should(HaveLen(3))

			finish(ctx, f, reserved(ctx, f, 5)[0])
			Eventually(func() int { return len(reserved(ctx, f, 5)) }).WithTimeout(30 * time.Second).Should(Equal(4))
			Consistently(func() int { return inUse(ctx, f) }).WithTimeout(3 * time.Second).Should(Equal(3))

			// Each environment is provisioned from its reservation's
			// stream record, after the reservation is visible.
			Eventually(func() map[string]int { p, _ := f.backend.counts(); return p }).WithTimeout(30 * time.Second).Should(HaveLen(4))
			provisions, _ := f.backend.counts()
			Expect(provisions).To(HaveEach(Equal(1)))
			var live int
			for id := range provisions {
				if !state.Env.Terminal(env(ctx, f, id).State) {
					live++
				}
			}
			Expect(inUse(ctx, f)).To(Equal(live), "the counter holds exactly the environments that haven't ended")
		})

		It("fills a slot one queue released with a job another queue was turned away for", func(ctx SpecContext) {
			f := newFixture(ctx, 1, false)
			submitIn(ctx, f, "a", 0, 1)
			Eventually(func() state.JobState { return job(ctx, f, "j01").State }).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			submitIn(ctx, f, "b", 1, 2)
			Consistently(func() int { return len(reserved(ctx, f, 3)) }).WithTimeout(2 * time.Second).Should(Equal(1))

			finish(ctx, f, "j01")
			Eventually(func() state.JobState { return job(ctx, f, "j02").State }).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			Consistently(func() state.JobState { return job(ctx, f, "j03").State }).WithTimeout(2 * time.Second).Should(Equal(state.JobRunnable))
		})

		It("reserves a job the global limit turned away once an operator raises the limit", Label(testsupport.Req(17)), func(ctx SpecContext) {
			f := newFixture(ctx, 1, false)
			submit(ctx, f, 2)
			Eventually(func() int { return len(reserved(ctx, f, 2)) }).WithTimeout(30 * time.Second).Should(Equal(1))
			Consistently(func() int { return len(reserved(ctx, f, 2)) }).WithTimeout(2*time.Second).Should(Equal(1), "the limit turns the second job away")

			Expect(items.Config{Table: f.table}.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 2}, nil)).To(Succeed())
			Eventually(func() int { return len(reserved(ctx, f, 2)) }).WithTimeout(30*time.Second).Should(Equal(2),
				"no environment ended: only the raised limit schedules the waiting queue")
		})

		It("keeps an environment its backend refuses requested, pausing its queue, launches it again each time its launch retry fires, and reserves the queue's runnable job when the backoff's timer fires, once however often each firing is delivered", Label(testsupport.Req(19), testsupport.Req(20)), func(ctx SpecContext) {
			f := newFixture(ctx, 5, false, func(_ *fixture, p *provision.Provisioner) {
				p.Jitter = func(time.Duration) time.Duration { return 0 }
			})
			f.backend.retryAfter = 5 * time.Second
			f.backend.refuse["j01"] = 3
			start := time.Now()
			submit(ctx, f, 1)
			envOf := func() items.Environment { return env(ctx, f, job(ctx, f, "j01").EnvID) }
			provisioned := func() int {
				provisions, _ := f.backend.counts()
				return provisions[job(ctx, f, "j01").EnvID]
			}
			for refusal := 1; refusal <= 3; refusal++ {
				// A pass reserves the job's environment only after submit.
				Eventually(func() int {
					if job(ctx, f, "j01").EnvID == "" {
						return 0
					}
					return envOf().LaunchRefusals
				}).WithTimeout(30 * time.Second).Should(Equal(refusal))
				e := envOf()
				Expect(e.State).To(Equal(state.EnvRequested), "a refused environment keeps its slot")
				Expect(e.LaunchRetryDue).NotTo(BeEmpty())
				Expect(provisioned()).To(Equal(refusal), "nothing but its launch retry launches it again")
				retry := timers.Fired{Kind: timers.Kind(state.LaunchRetryTimer), Entity: e.ID, Epoch: e.LaunchRetryEpoch}
				Expect(f.fire.Dispatch(ctx, retry)).To(Succeed())
				Expect(f.fire.Dispatch(ctx, retry)).To(Succeed())
			}
			Eventually(func() state.EnvState { return envOf().State }).WithTimeout(30 * time.Second).ShouldNot(Equal(state.EnvRequested))
			Expect(provisioned()).To(Equal(4), "three refusals, each launched again once however often its retry fired, then an acceptance")
			Expect(f.invoker.backoffWrites()).To(Equal(1), "the later refusals found the first backoff in force")

			submitIn(ctx, f, "q", 1, 1)
			Eventually(func() []timers.Fired { fired, _ := f.timers.armed(); return fired }).WithTimeout(30 * time.Second).
				ShouldNot(BeEmpty())
			fired, at := f.timers.armed()
			Expect(fired[0]).To(Equal(timers.Fired{Kind: scheduler.BackoffTimer, Entity: "q", Epoch: at[0].Unix()}))
			Expect(at[0]).To(BeTemporally("<", start.Add(7*time.Second)), "the first refusal's backoff, not a later one's")
			Consistently(func() state.JobState { return job(ctx, f, "j02").State }).WithTimeout(time.Until(at[0])+500*time.Millisecond).
				Should(Equal(state.JobRunnable), "nothing but the timer schedules the queue again")

			Expect(f.fire.Dispatch(ctx, fired[0])).To(Succeed())
			Expect(f.fire.Dispatch(ctx, fired[0])).To(Succeed())
			Expect(job(ctx, f, "j02").State).To(Equal(state.JobProvisioning))
			Expect(inUse(ctx, f)).To(Equal(2), "one reservation for j02 however often the timer fires")
		})

		It("reserves a job the month's spending limit turned away once the next month begins", Label(testsupport.Req(14), testsupport.Req(18)), func(ctx SpecContext) {
			var shift atomic.Int64
			clock := func() time.Time { return time.Now().Add(time.Duration(shift.Load())) }
			f := newFixture(ctx, 5, false, func(f *fixture, _ *provision.Provisioner) { f.clock = clock })

			By("a ledger already at the limit this month")
			const limit = 1_000_000
			Expect(items.Config{Table: f.table, Now: clock}.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 5, SpendingMicros: new(int64(limit))}, nil)).To(Succeed())
			month := spending.Month(clock())
			Expect(f.table.Write(ctx, new(store.Tx).Update(items.SpendingLedgerKey(month),
				expression.Set(expression.Name("estimate"), expression.Value(limit)), expression.AttributeExists(expression.Name("pk"))))).To(Succeed())

			submit(ctx, f, 1)
			next, start := scheduler.NextMonth(clock())
			fired := timers.Fired{Kind: scheduler.MonthTimer, Entity: next, Epoch: start.Unix()}
			Eventually(func() []timers.Fired { armed, _ := f.timers.armed(); return armed }).WithTimeout(30 * time.Second).Should(ContainElement(fired))
			Consistently(func() state.JobState { return job(ctx, f, "j01").State }).WithTimeout(2*time.Second).
				Should(Equal(state.JobRunnable), "the spending limit refuses it, and no environment is running to end")

			By("the clock reaching the next month, whose timer fires twice")
			shift.Store(int64(time.Until(start) + time.Second))
			Expect(f.fire.Dispatch(ctx, fired)).To(Succeed())
			Expect(f.fire.Dispatch(ctx, fired)).To(Succeed())
			Expect(job(ctx, f, "j01").State).To(Equal(state.JobProvisioning))
			Expect(inUse(ctx, f)).To(Equal(1), "one reservation however often the timer fires")
			Expect(env(ctx, f, job(ctx, f, "j01").EnvID).SpendMonth).To(Equal(next), "counted in the new month's ledger")
		})

		It("terminates an environment that failed after the backend accepted it, and runs its job again", func(ctx SpecContext) {
			f := newFixture(ctx, 1, false)
			f.backend.failLaunch["j01"] = true
			submit(ctx, f, 1)

			Eventually(func() int { provisions, _ := f.backend.counts(); return len(provisions) }).WithTimeout(30 * time.Second).Should(Equal(2))
			provisions, _ := f.backend.counts()
			var failed int
			for id := range provisions {
				if env(ctx, f, id).State == state.EnvFailed {
					failed++
					Eventually(func() int { _, t := f.backend.counts(); return t[id] }).WithTimeout(30*time.Second).Should(BeNumerically(">=", 1), "Terminate reclaims the failed environment")
				}
			}
			Expect(failed).To(Equal(1))
			Eventually(func() int { return inUse(ctx, f) }).WithTimeout(30 * time.Second).Should(Equal(1))
		})

		It("fails an environment the backend refuses, releases its slot and returns its job to runnable", func(ctx SpecContext) {
			f := newFixture(ctx, 1, false)
			f.backend.failOnce["j01"] = true
			submit(ctx, f, 1)

			// The job is runnable again at once, and reserved a second
			// environment, which the backend accepts.
			Eventually(func() int { provisions, _ := f.backend.counts(); return len(provisions) }).WithTimeout(30 * time.Second).Should(Equal(2))
			provisions, _ := f.backend.counts()
			var failed int
			for id := range provisions {
				if env(ctx, f, id).State == state.EnvFailed {
					failed++
				}
			}
			Expect(failed).To(Equal(1))
			Expect(slices.Compact(f.invoker.observed())).To(Equal([]int{0, 1, 0, 1}), "reserved, released, reserved again")
			Eventually(func() state.JobState { return job(ctx, f, "j01").State }).Should(Equal(state.JobProvisioning))
		})

		It("terminates a finished job's environment and releases its slot only once the backend reports it terminated", func(ctx SpecContext) {
			f := newFixture(ctx, 1, false)
			held := make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			// Registered after the fixture's, so it runs first: a held
			// Terminate would otherwise keep the shim from stopping.
			DeferCleanup(release)
			f.backend.held = held
			submit(ctx, f, 1)
			Eventually(func() state.JobState { return job(ctx, f, "j01").State }).WithTimeout(30 * time.Second).Should(Equal(state.JobProvisioning))
			envID := job(ctx, f, "j01").EnvID
			// The job's environment exists at the backend: one drained
			// before that has nothing to terminate.
			Eventually(func() state.EnvState { return env(ctx, f, envID).State }).WithTimeout(30 * time.Second).ShouldNot(Equal(state.EnvRequested))

			finish(ctx, f, "j01")
			Eventually(func() int { _, t := f.backend.counts(); return t[envID] }).WithTimeout(30 * time.Second).Should(Equal(1))
			Expect(env(ctx, f, envID).State).To(Equal(state.EnvDraining))
			Consistently(func() int { return inUse(ctx, f) }).WithTimeout(2*time.Second).Should(Equal(1), "draining holds the slot")

			release()
			Eventually(func() int { return inUse(ctx, f) }).WithTimeout(30 * time.Second).Should(BeZero())
			Expect(env(ctx, f, envID).State).To(Equal(state.EnvTerminated))
		})

		// registers moves environment envID to bound, as the edge does when
		// its agent registers; the backend's events may move it first, so
		// it reads again until the write lands.
		registers := func(ctx context.Context, f *fixture, envID string) {
			GinkgoHelper()
			Eventually(func() error {
				e := env(ctx, f, envID)
				if e.State != state.EnvProvisioning && e.State != state.EnvBooting {
					return fmt.Errorf("environment is %s", e.State)
				}
				_, err := f.table.Transition(ctx, items.EnvironmentKey(envID), e.Version, func(m *store.Mutation) {
					m.Update = expression.Set(expression.Name("state"), expression.Value(state.EnvBound))
				})
				return err
			}).WithTimeout(30 * time.Second).Should(Succeed())
		}

		for _, redeliver := range []bool{false, true} {
			It(fmt.Sprintf("publishes an environment's token to SSM, deletes it once its agent registers, and revokes its tokens once it is gone (redelivered: %t)", redeliver), func(ctx SpecContext) {
				var (
					svc    *creds.Service
					client *ssm.Client
				)
				f := newFixture(ctx, 1, redeliver, func(f *fixture, p *provision.Provisioner) {
					local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
					Expect(err).NotTo(HaveOccurred())
					svc = &creds.Service{Records: items.Credentials{Table: f.table}, Keys: local, SigningKey: local.ID()}
					client = ssm.NewFromConfig(awsCfg, func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
					p.Credentials = &acquisition.Publisher{SSM: client, Tokens: svc, TTL: 10 * time.Minute}
					p.Tokens = svc
				})
				submit(ctx, f, 1)
				Eventually(func() string { return job(ctx, f, "j01").EnvID }).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
				envID := job(ctx, f, "j01").EnvID
				name := acquisition.Name(envID)
				var token string
				Eventually(func() error {
					out, err := client.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name), WithDecryption: aws.Bool(true)})
					if err == nil {
						token = aws.ToString(out.Parameter.Value)
					}
					return err
				}).WithTimeout(30 * time.Second).Should(Succeed())
				claims, err := svc.VerifyAcquisition(ctx, token)
				Expect(err).NotTo(HaveOccurred())
				Expect(claims.Env).To(Equal(envID))

				parameterGone := func() bool {
					_, err := client.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name)})
					var missing *ssmtypes.ParameterNotFound
					return errors.As(err, &missing)
				}
				registers(ctx, f, envID)
				Eventually(parameterGone).WithTimeout(30 * time.Second).Should(BeTrue())
				_, err = svc.VerifyAcquisition(ctx, token)
				Expect(err).NotTo(HaveOccurred(), "registration deletes the parameter; acquire spends the token")

				finish(ctx, f, "j01")
				Eventually(func() state.EnvState { return env(ctx, f, envID).State }).WithTimeout(30 * time.Second).Should(Equal(state.EnvTerminated))
				Eventually(func() error { _, err := svc.VerifyAcquisition(ctx, token); return err }).WithTimeout(30 * time.Second).Should(HaveOccurred())
				Expect(parameterGone()).To(BeTrue())
			})
		}
	})
