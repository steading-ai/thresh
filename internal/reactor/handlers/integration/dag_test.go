package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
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

// recording wraps a build.Store, recording each plan it writes and each
// write a race refused, and holding every Write until gate closes when
// gate isn't nil.
type recording struct {
	build.Store
	gate    chan struct{}
	mu      sync.Mutex
	reads   int
	arrived int
	written []build.Plan
	stale   int
}

func (r *recording) Snapshot(ctx context.Context, buildID string) (build.Snapshot, error) {
	r.mu.Lock()
	r.reads++
	r.mu.Unlock()
	return r.Store.Snapshot(ctx, buildID)
}

// evaluations returns how many times a build was read.
func (r *recording) evaluations() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads
}

// waiting returns how many Writes have been called.
func (r *recording) waiting() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.arrived
}

func (r *recording) Write(ctx context.Context, p build.Plan) error {
	r.mu.Lock()
	r.arrived++
	r.mu.Unlock()
	if r.gate != nil {
		<-r.gate
	}
	err := r.Store.Write(ctx, p)
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case err == nil:
		r.written = append(r.written, p)
	case errors.Is(err, build.ErrStale):
		r.stale++
	}
	return err
}

func (r *recording) writes() []build.Plan {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]build.Plan(nil), r.written...)
}

var _ = Describe("the step graph re-evaluated from the table's stream", Ordered,
	Label(testsupport.Integration, testsupport.Req(17), testsupport.Req(20), testsupport.Req(30), testsupport.Op("job.finish")), func() {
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
			table *store.Table
			rec   *recording
		}

		// newTable makes a per-spec copy of the table.
		newTable := func(ctx context.Context) (*store.Table, string) {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-dag")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			return store.New(db, def.Name), aws.ToString(out.Table.LatestStreamArn)
		}

		// newFixture makes the table and starts the shim feeding the DAG
		// handler, redelivering every batch when redeliver is set.
		newFixture := func(ctx context.Context, redeliver bool) *fixture {
			table, arn := newTable(ctx)
			f := &fixture{table: table, rec: &recording{Store: items.Builds{Table: table}}}
			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			reg := &reactor.Registry{}
			handlers.DAG(reg, &build.Evaluator{Store: f.rec})
			inv := &invoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = redeliver
			shim := streams.New(cfg, arn, "pk", st, nil, inv, log)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })
			return f
		}

		// createWith writes a build of yaml in buildState, its graph and one
		// job per step with jobs, named after the step's key, in the state
		// jobs gives it or waiting. nodes sets a step's concurrency group,
		// its retry attribute and its job's soft_fail.
		createWith := func(ctx context.Context, t *store.Table, yaml string, buildState state.BuildState, jobs map[string]state.JobState, nodes map[string]items.GraphNode) {
			GinkgoHelper()
			p, err := pipeline.Parse(strings.NewReader(yaml))
			Expect(err).NotTo(HaveOccurred())
			Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
			g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
			Expect(err).NotTo(HaveOccurred())
			raw, err := json.Marshal(g)
			Expect(err).NotTo(HaveOccurred())
			gi := items.BuildGraph{BuildID: "b", Version: state.First, Graph: string(raw), Nodes: make([]items.GraphNode, len(g.Nodes))}
			// Each job is placed on queue q, the default of its cluster,
			// against which a retry of it is placed too.
			createQueue(ctx, t, "q")
			for i, n := range g.Nodes {
				if !n.Kind.HasJobs() {
					continue
				}
				gi.Nodes[i] = items.GraphNode{Jobs: []items.GraphJob{{ID: n.Key}}}
				if o, ok := nodes[n.Key]; ok {
					gi.Nodes[i].ConcurrencyGroup, gi.Nodes[i].Retry = o.ConcurrencyGroup, o.Retry
					if len(o.Jobs) > 0 {
						gi.Nodes[i].Jobs[0].SoftFail = o.Jobs[0].SoftFail
					}
				}
				s, ok := jobs[n.Key]
				if !ok {
					s = state.JobWaiting
				}
				j := items.Job{
					ID: n.Key, BuildID: "b", StepID: n.Key, Attempt: 1, PipelineID: "p", ClusterID: "q", QueueID: "q",
					State: s, Version: state.First, ScheduledAt: items.Time(time.Unix(0, 0)),
				}
				if s == state.JobRunnable {
					j.SetRunnable(time.Now())
				}
				it, err := items.Encode(j)
				Expect(err).NotTo(HaveOccurred())
				Expect(t.Create(ctx, it)).To(Succeed())
			}
			for _, v := range []items.Keyed{gi, items.Build{ID: "b", PipelineID: "p", Number: 1, State: buildState, Version: state.First}} {
				it, err := items.Encode(v)
				Expect(err).NotTo(HaveOccurred())
				Expect(t.Create(ctx, it)).To(Succeed())
			}
			if !state.Build.Terminal(buildState) {
				Expect(itemstest.CountActivity(ctx, t, "b")).To(Succeed())
			}
		}

		// create writes a running build of yaml.
		create := func(ctx context.Context, t *store.Table, yaml string, jobs map[string]state.JobState) {
			GinkgoHelper()
			createWith(ctx, t, yaml, state.BuildRunning, jobs, nil)
		}

		job := func(ctx context.Context, t *store.Table, id string) items.Job {
			GinkgoHelper()
			it, err := t.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		buildOf := func(ctx context.Context, t *store.Table) items.Build {
			GinkgoHelper()
			it, err := t.Get(ctx, items.BuildKey("b"), true)
			Expect(err).NotTo(HaveOccurred())
			b, err := items.Decode[items.Build](it)
			Expect(err).NotTo(HaveOccurred())
			return b
		}

		// finish moves running job id to finished with exit, as the edge
		// does on an accepted finish.
		finish := func(ctx context.Context, t *store.Table, id, exit string) {
			GinkgoHelper()
			j := job(ctx, t, id)
			_, err := t.Transition(ctx, items.JobKey(id), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished)).
					Set(expression.Name("finish"), expression.Value(items.JobFinish{ExitStatus: exit}))
			})
			Expect(err).NotTo(HaveOccurred())
		}

		// start moves runnable job id to running, as provisioning and the
		// edge would.
		start := func(ctx context.Context, t *store.Table, id string) {
			GinkgoHelper()
			j := job(ctx, t, id)
			_, err := t.Transition(ctx, items.JobKey(id), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobRunning))
			})
			Expect(err).NotTo(HaveOccurred())
		}

		stateOf := func(ctx context.Context, t *store.Table, id string) func() state.JobState {
			return func() state.JobState { return job(ctx, t, id).State }
		}

		// final is every job's and the build's state and version.
		type final map[string][2]string
		snapshot := func(ctx context.Context, t *store.Table, ids ...string) final {
			out := final{}
			for _, id := range ids {
				j := job(ctx, t, id)
				out[id] = [2]string{string(j.State), fmt.Sprint(j.Version)}
			}
			b := buildOf(ctx, t)
			out["build"] = [2]string{string(b.State), fmt.Sprint(b.Version)}
			return out
		}

		const chain = `
steps:
  - {key: a, command: "true"}
  - wait
  - {key: b, command: "true"}
  - wait
  - {key: c, command: "true"}
`

		// runChain finishes a and then b, each once the rules release it,
		// and returns the final states once the build has passed.
		runChain := func(ctx context.Context, f *fixture) final {
			create(ctx, f.table, chain, map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, f.table, "a", "0")
			Eventually(stateOf(ctx, f.table, "b")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			start(ctx, f.table, "b")
			finish(ctx, f.table, "b", "0")
			Eventually(stateOf(ctx, f.table, "c")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			start(ctx, f.table, "c")
			finish(ctx, f.table, "c", "0")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildPassed))
			Consistently(func() final { return snapshot(ctx, f.table, "a", "b", "c") }).WithTimeout(2 * time.Second).
				Should(Equal(snapshot(ctx, f.table, "a", "b", "c")))
			return snapshot(ctx, f.table, "a", "b", "c")
		}

		// graph reads the build's graph item.
		graph := func(ctx context.Context, t *store.Table) items.BuildGraph {
			GinkgoHelper()
			it, err := t.Get(ctx, items.BuildGraphKey("b"), true)
			Expect(err).NotTo(HaveOccurred())
			g, err := items.Decode[items.BuildGraph](it)
			Expect(err).NotTo(HaveOccurred())
			return g
		}
		latest := func(ctx context.Context, t *store.Table) func() string {
			return func() string { return graph(ctx, t).Nodes[0].Jobs[0].ID }
		}

		It("starts a scheduled build when its first job starts running, and passes it once the job does", Label(testsupport.Op("job.start")), func(ctx SpecContext) {
			f := newFixture(ctx, true)
			createWith(ctx, f.table, "steps:\n  - {key: a, command: x}\n", state.BuildScheduled, map[string]state.JobState{"a": state.JobRunnable}, nil)
			buildState := func() state.BuildState { return buildOf(ctx, f.table).State }
			Consistently(buildState).WithTimeout(2 * time.Second).Should(Equal(state.BuildScheduled))
			start(ctx, f.table, "a")
			Eventually(buildState).WithTimeout(30 * time.Second).Should(Equal(state.BuildRunning))
			running := buildOf(ctx, f.table)
			Expect(running.StartedAt).NotTo(BeEmpty(), "started_at is recorded as the build starts")
			Expect(running.FinishedAt).To(BeEmpty())
			finish(ctx, f.table, "a", "0")
			Eventually(buildState).WithTimeout(30 * time.Second).Should(Equal(state.BuildPassed))
			passed := buildOf(ctx, f.table)
			Expect(passed.StartedAt).To(Equal(running.StartedAt))
			Expect(passed.FinishedAt >= passed.StartedAt).To(BeTrue(), "finished_at %s follows started_at %s", passed.FinishedAt, passed.StartedAt)

			o, err := (items.Observe{Table: f.table}).Build(ctx, "b")
			Expect(err).NotTo(HaveOccurred())
			Expect(items.Time(o.StartedAt)).To(Equal(passed.StartedAt))
			Expect(items.Time(o.FinishedAt)).To(Equal(passed.FinishedAt))
		})

		It("retries a job its step's rule retries as one new attempt, with every record delivered twice, and the build goes on with it", Label(testsupport.Req(21), testsupport.Req(1)), func(ctx SpecContext) {
			f := newFixture(ctx, true)
			yaml := "steps:\n  - key: a\n    command: x\n    retry:\n      automatic:\n        - exit_status: 255\n          limit: 1\n  - wait\n  - key: b\n    command: y\n"
			p, err := pipeline.Parse(strings.NewReader(yaml))
			Expect(err).NotTo(HaveOccurred())
			rules, err := json.Marshal(p.Steps[0].Retry)
			Expect(err).NotTo(HaveOccurred())
			createWith(ctx, f.table, yaml, state.BuildRunning, map[string]state.JobState{"a": state.JobRunning},
				map[string]items.GraphNode{"a": {Retry: string(rules)}})
			finish(ctx, f.table, "a", "255")

			Eventually(latest(ctx, f.table)).WithTimeout(30 * time.Second).ShouldNot(Equal("a"))
			id := latest(ctx, f.table)()
			Eventually(stateOf(ctx, f.table, id)).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			Consistently(func() state.Version { return graph(ctx, f.table).Version }).WithTimeout(2*time.Second).Should(Equal(state.First.Next()), "one retry")
			j := job(ctx, f.table, id)
			Expect(j.Attempt).To(Equal(uint64(2)))
			Expect(j.RetryOf).To(Equal("a"))
			Expect(j.AutoRetries).To(Equal([]int{1}))
			Expect(job(ctx, f.table, "a").RetriedBy).To(Equal(id))
			Expect(job(ctx, f.table, "a").State).To(Equal(state.JobFinished), "the old attempt keeps its outcome")
			Expect(buildOf(ctx, f.table).State).To(Equal(state.BuildRunning))

			By("going on past the wait once the new attempt passes")
			start(ctx, f.table, id)
			finish(ctx, f.table, id, "0")
			Eventually(stateOf(ctx, f.table, "b")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
		})

		It("retries a failed job by hand while the build is failing, recording why and by whom, and the build goes on to pass", Label(testsupport.Req(1)), func(ctx SpecContext) {
			f := newFixture(ctx, false)
			create(ctx, f.table, "steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n", map[string]state.JobState{"a": state.JobRunning, "b": state.JobRunning})
			finish(ctx, f.table, "a", "1")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildFailing))

			r := &build.Retrier{Store: items.Builds{Table: f.table}}
			id, err := r.Retry(ctx, "a", "flaky network", "ivy", nil)
			Expect(err).NotTo(HaveOccurred())
			Eventually(stateOf(ctx, f.table, id)).WithTimeout(30*time.Second).Should(Equal(state.JobRunnable), "the retry's insert releases it")
			j := job(ctx, f.table, id)
			Expect([]string{j.RetryOf, j.RetryReason, j.RetryActor}).To(Equal([]string{"a", "flaky network", "ivy"}))
			Expect(j.AutoRetries).To(BeEmpty(), "a retry by hand counts against no rule")
			Expect(buildOf(ctx, f.table).State).To(Equal(state.BuildRunning), "the retry replaced the build's only failure")

			_, err = r.Retry(ctx, "a", "", "ivy", nil)
			Expect(err).To(MatchError(build.ErrSuperseded))

			By("passing once the retry and the other job pass")
			start(ctx, f.table, id)
			finish(ctx, f.table, id, "0")
			finish(ctx, f.table, "b", "0")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildPassed))
		})

		It("reopens a failed build and the jobs its failure skipped when its failed job is retried by hand, arming its lifetime from its creation, and the build passes once they do", Label(testsupport.Req(1)), func(ctx SpecContext) {
			f := newFixture(ctx, false)
			create(ctx, f.table, "steps:\n  - key: a\n    command: x\n  - key: b\n    command: y\n  - key: c\n    command: z\n    depends_on: a\n", map[string]state.JobState{"a": state.JobRunning, "b": state.JobRunning})
			finish(ctx, f.table, "b", "0")
			finish(ctx, f.table, "a", "1")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildFailed))
			Expect(job(ctx, f.table, "c")).To(HaveField("State", state.JobSkipped))
			failed := buildOf(ctx, f.table)
			Expect(failed.StartedAt).NotTo(BeEmpty())
			Expect(failed.FinishedAt).NotTo(BeEmpty())
			lifetime := state.BuildLifetimeTimer
			ended, err := f.table.Get(ctx, items.BuildKey("b"), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(ended).NotTo(HaveKey(lifetime.DueAttribute()), "the build's end disarmed its lifetime")

			created := time.Now().Add(-10 * time.Minute).UTC().Truncate(time.Millisecond)
			_, err = f.table.Update(ctx, items.BuildKey("b"), expression.Set(expression.Name("created_at"), expression.Value(items.Time(created))), expression.ConditionBuilder{})
			Expect(err).NotTo(HaveOccurred())
			f.table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{lifetime: time.Hour}})
			r := &build.Retrier{Store: items.Builds{Table: f.table}, Lifetime: time.Hour}
			id, err := r.Retry(ctx, "a", "flaky network", "ivy", nil)
			Expect(err).NotTo(HaveOccurred())
			reopened, err := f.table.Get(ctx, items.BuildKey("b"), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(reopened).To(HaveKeyWithValue(lifetime.DueAttribute(), &types.AttributeValueMemberS{Value: store.Due(created.Add(time.Hour))}))
			Expect(buildOf(ctx, f.table)).To(And(HaveField("State", state.BuildRunning), HaveField("StartedAt", failed.StartedAt), HaveField("FinishedAt", "")),
				"the retry reopens the build, keeping when it started and removing when it finished")
			Expect(job(ctx, f.table, "c")).To(And(HaveField("State", state.JobPending), HaveField("EndedAt", "")), "the retry reopens the job the failure skipped")
			Eventually(stateOf(ctx, f.table, id)).WithTimeout(30*time.Second).Should(Equal(state.JobRunnable), "the retry's insert releases it")
			Expect(buildOf(ctx, f.table).State).To(Equal(state.BuildRunning))

			By("running the reopened job once the retry passes, and passing once it does")
			start(ctx, f.table, id)
			finish(ctx, f.table, id, "0")
			Eventually(stateOf(ctx, f.table, "c")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			start(ctx, f.table, "c")
			finish(ctx, f.table, "c", "0")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildPassed))
			passed := buildOf(ctx, f.table)
			Expect(passed.StartedAt).To(Equal(failed.StartedAt))
			Expect(passed.FinishedAt > failed.FinishedAt).To(BeTrue(), "finished again at %s, after %s; items.Time is fixed-width", passed.FinishedAt, failed.FinishedAt)

			By("refusing a retry once the build's lifetime has passed")
			r.Lifetime = 5 * time.Minute
			_, err = r.Retry(ctx, id, "", "ivy", nil)
			Expect(err).To(MatchError(build.ErrLifetimeReached))
		})

		It("releases the step after a wait once the step before it passes, and keeps the build running", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			create(ctx, f.table, `
steps:
  - {key: a, command: "true"}
  - wait
  - {key: b, command: "true"}
`, map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, f.table, "a", "0")
			Eventually(stateOf(ctx, f.table, "b")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			Expect(job(ctx, f.table, "b").RunnablePK).To(Equal(items.RunnablePartition("q")), "in its queue's runnable partition")
			Consistently(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(2 * time.Second).Should(Equal(state.BuildRunning))
		})

		It("ends at the same job and build states and versions when every record is delivered twice", func(ctx SpecContext) {
			single, double := newFixture(ctx, false), newFixture(ctx, true)
			once := runChain(ctx, single)
			twice := runChain(ctx, double)
			Expect(twice).To(Equal(once))
			Expect(double.rec.writes()).To(HaveLen(len(single.rec.writes())))
			Expect(double.rec.evaluations()).To(BeNumerically(">", single.rec.evaluations()), "the redelivered records were evaluated again, and wrote nothing")
		})

		It("releases the steps after an unblocked block step and runs the build again", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			createWith(ctx, f.table, `
steps:
  - {key: gate, block: "Release?"}
  - {key: after, command: "true"}
`, state.BuildBlocked, map[string]state.JobState{"gate": state.JobBlocked}, nil)
			j := job(ctx, f.table, "gate")
			_, err := f.table.Transition(ctx, items.JobKey("gate"), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobUnblocked))
			})
			Expect(err).NotTo(HaveOccurred())
			Eventually(stateOf(ctx, f.table, "after")).WithTimeout(30 * time.Second).Should(Equal(state.JobRunnable))
			Expect(buildOf(ctx, f.table).State).To(Equal(state.BuildRunning))
		})

		It("limits a released step with a concurrency group, after a dependency soft fails as its own soft_fail allows", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			createWith(ctx, f.table, `
steps:
  - {key: a, command: "exit 3"}
  - wait
  - {key: deploy, command: "true"}
`, state.BuildRunning, map[string]state.JobState{"a": state.JobRunning}, map[string]items.GraphNode{
				"a":      {Jobs: []items.GraphJob{{SoftFail: `{"exit_statuses":[{"codes":[3]}]}`}}},
				"deploy": {ConcurrencyGroup: "prod"},
			})
			finish(ctx, f.table, "a", "3")
			Eventually(stateOf(ctx, f.table, "deploy")).WithTimeout(30 * time.Second).Should(Equal(state.JobLimiting))
			Expect(buildOf(ctx, f.table).State).To(Equal(state.BuildRunning))
		})

		It("writes a plan larger than one transaction in several, the build's state in the last", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			const n = 150
			var yaml strings.Builder
			yaml.WriteString("steps:\n  - {key: a, command: \"true\"}\n  - wait\n")
			for i := range n {
				fmt.Fprintf(&yaml, "  - {key: s%03d, command: \"true\"}\n", i)
			}
			create(ctx, f.table, yaml.String(), map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, f.table, "a", "0")
			Eventually(func() int { return len(f.rec.writes()) }).WithTimeout(60 * time.Second).Should(Equal(1))
			for i := range n {
				Expect(job(ctx, f.table, fmt.Sprintf("s%03d", i)).State).To(Equal(state.JobRunnable))
			}
			b := buildOf(ctx, f.table)
			Expect(b.State).To(Equal(state.BuildRunning))
			Expect(b.Version).To(Equal(state.First.Next().Next()), "one build update per transaction")
		})

		It("lets exactly one of two concurrent evaluations of a build write, and ends as one would", func(ctx SpecContext) {
			yaml := `
steps:
  - {key: a, command: "true"}
  - wait
  - {key: b, command: "true"}
  - {key: c, command: "true"}
`
			alone, _ := newTable(ctx)
			create(ctx, alone, yaml, map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, alone, "a", "0")
			Expect((&build.Evaluator{Store: items.Builds{Table: alone}}).Evaluate(ctx, "b")).To(Succeed())

			raced, _ := newTable(ctx)
			create(ctx, raced, yaml, map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, raced, "a", "0")
			rec := &recording{Store: items.Builds{Table: raced}, gate: make(chan struct{})}
			e := &build.Evaluator{Store: rec}
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i := range errs {
				wg.Go(func() { errs[i] = e.Evaluate(ctx, "b") })
			}
			// Both have read and planned at the same versions before
			// either writes.
			Eventually(rec.waiting).WithTimeout(30 * time.Second).Should(Equal(2))
			close(rec.gate)
			wg.Wait()
			Expect(errs).To(HaveEach(Succeed()))
			Expect(rec.writes()).To(HaveLen(1))
			Expect(rec.stale).To(Equal(1))
			Expect(snapshot(ctx, raced, "a", "b", "c")).To(Equal(snapshot(ctx, alone, "a", "b", "c")))
		})

		It("refuses a plan read from a graph that has since changed", func(ctx SpecContext) {
			t, _ := newTable(ctx)
			create(ctx, t, chain, map[string]state.JobState{"a": state.JobRunning})
			finish(ctx, t, "a", "0")
			rec := &recording{Store: items.Builds{Table: t}, gate: make(chan struct{})}
			done := make(chan error, 1)
			go func() { done <- (&build.Evaluator{Store: rec, Attempts: 1}).Evaluate(ctx, "b") }()
			Eventually(rec.waiting).WithTimeout(30 * time.Second).Should(Equal(1))
			// A retry names a new latest attempt between the read and the
			// write.
			_, err := t.Update(ctx, items.BuildGraphKey("b"), expression.Set(expression.Name("version"), expression.Value(state.First.Next())), expression.ConditionBuilder{})
			Expect(err).NotTo(HaveOccurred())
			close(rec.gate)
			Expect(errors.Is(<-done, build.ErrStale)).To(BeTrue())
			Expect(job(ctx, t, "b").State).To(Equal(state.JobWaiting))
			Expect(buildOf(ctx, t).Version).To(Equal(state.First))
		})

		It("stops every step downstream of a failure and cancels cancel_on_build_failing jobs in one transaction", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			create(ctx, f.table, `
steps:
  - {key: a, command: "false"}
  - {key: slow, command: "sleep 60", cancel_on_build_failing: true}
  - {key: queued, command: "sleep 60", cancel_on_build_failing: true}
  - {key: b, command: "true", depends_on: a}
  - {key: c, command: "true", depends_on: b}
`, map[string]state.JobState{"a": state.JobRunning, "slow": state.JobRunning, "queued": state.JobRunnable, "c": state.JobPending})
			finish(ctx, f.table, "a", "1")
			Eventually(func() state.BuildState { return buildOf(ctx, f.table).State }).WithTimeout(30 * time.Second).Should(Equal(state.BuildFailing))
			Expect(job(ctx, f.table, "b").State).To(Equal(state.JobSkipped))
			Expect(job(ctx, f.table, "c").State).To(Equal(state.JobSkipped))
			Expect(job(ctx, f.table, "slow").State).To(Equal(state.JobCanceling))
			queued := job(ctx, f.table, "queued")
			Expect(queued.State).To(Equal(state.JobCanceled))
			Expect([]string{queued.RunnablePK, queued.RunnablePPK, queued.RunnableSK, queued.RunnableAt}).To(HaveEach(BeEmpty()), "a canceled job leaves the provisioner's queue")

			writes := f.rec.writes()
			Expect(writes).NotTo(BeEmpty())
			moved := map[string]state.JobState{}
			for _, c := range writes[0].Jobs {
				moved[c.ID] = c.To
			}
			Expect(moved).To(Equal(map[string]state.JobState{"b": state.JobSkipped, "c": state.JobSkipped, "slow": state.JobCanceling, "queued": state.JobCanceled}))
			Expect(writes[0].State).To(Equal(state.BuildFailing))
			Consistently(func() int { return len(f.rec.writes()) }).WithTimeout(2 * time.Second).Should(Equal(1))
			// One write moved each item once.
			for _, id := range []string{"b", "c", "slow", "queued"} {
				Expect(job(ctx, f.table, id).Version).To(Equal(state.First.Next()), id)
			}
			Expect(buildOf(ctx, f.table).Version).To(Equal(state.First.Next()))
		})
	})
