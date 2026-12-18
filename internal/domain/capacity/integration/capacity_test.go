package integration_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	domain "github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("capacity reserved and released in the table", Label(testsupport.Integration, "capacity", testsupport.Req(11), testsupport.Req(12)), func() {
	var (
		table *store.Table
		prov  items.Provisioning
		audit items.Capacity
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-capacity")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)
		prov = items.Provisioning{Table: table}
		audit = items.Capacity{Table: table}
		// The build every job belongs to, which makes them runnable.
		created, _ := state.Build.Create()
		scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		for _, v := range []items.Keyed{
			items.Build{ID: "b", PipelineID: "p", Number: 1, State: scheduled.State, Version: scheduled.Version},
			items.BuildGraph{BuildID: "b", Version: state.First, Graph: "{}"},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
	})

	// limits sets the global limit, and a queue and a pipeline with theirs,
	// as the operator's configuration does.
	limits := func(ctx context.Context, global, queue, pipeline int) (queueID, pipelineID string) {
		GinkgoHelper()
		svc := &config.Service{Store: items.Config{Table: table}}
		_, err := svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: global}, nil)
		Expect(err).NotTo(HaveOccurred())
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Limit: config.Limit(queue), Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		p, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main", Limit: config.Limit(pipeline)}, nil)
		Expect(err).NotTo(HaveOccurred())
		return q.ID, p.ID
	}

	// cancel writes build b's plan that cancels one job, as evaluation
	// does.
	cancel := func(ctx context.Context, c build.JobChange) {
		GinkgoHelper()
		bi, err := table.Get(ctx, items.BuildKey("b"), true)
		Expect(err).NotTo(HaveOccurred())
		bl, err := items.Decode[items.Build](bi)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.Builds{Table: table}.Write(ctx, build.Plan{
			BuildID: "b", Build: state.Versioned[state.BuildState]{State: bl.State, Version: bl.Version}, GraphVersion: state.First, State: bl.State,
			Jobs: []build.JobChange{c},
		})).To(Succeed())
	}

	// share reads pipeline's share of queue.
	share := func(ctx context.Context, queue, pipeline string) shareItem {
		GinkgoHelper()
		it, err := table.Get(ctx, items.ShareKey(queue, pipeline), true)
		Expect(err).NotTo(HaveOccurred())
		s, err := items.Decode[shareItem](it)
		Expect(err).NotTo(HaveOccurred())
		return s
	}

	// runnable writes a pending job in queueID and pipelineID and makes it
	// runnable as its build's evaluation does, which counts it in its
	// pipeline's share of the queue.
	runnable := func(ctx context.Context, id, queueID, pipelineID string) domain.Job {
		GinkgoHelper()
		j := items.Job{ID: id, BuildID: "b", StepID: id, Attempt: 1, PipelineID: pipelineID, QueueID: queueID, State: state.JobPending, Version: state.First}
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		bi, err := table.Get(ctx, items.BuildKey("b"), true)
		Expect(err).NotTo(HaveOccurred())
		b, err := items.Decode[items.Build](bi)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.Builds{Table: table}.Write(ctx, build.Plan{
			BuildID: "b", Build: state.Versioned[state.BuildState]{State: b.State, Version: b.Version}, GraphVersion: state.First, State: b.State,
			Jobs: []build.JobChange{{
				ID: id, Job: build.Job{ID: id, QueueID: queueID, PipelineID: pipelineID},
				From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobRunnable, BecameReady: true,
			}},
		})).To(Succeed())
		j.State, j.Version = state.JobRunnable, state.First.Next()
		return items.ProvisionJob(j)
	}

	envFor := func(j domain.Job) domain.Env {
		return domain.Env{
			ID: "env-" + j.ID, JobID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.EnvRequested, Version: state.First,
			Holds: capacity.Holds(j.QueueID, j.PipelineID), Spend: spending.Reserve(time.Now(), 0, spending.Expectation{}),
		}
	}

	drift := func(ctx context.Context) []capacity.Drift {
		GinkgoHelper()
		d, err := capacity.Audit(ctx, audit)
		Expect(err).NotTo(HaveOccurred())
		return d
	}

	// race reserves for 64 jobs at once: a quarter in queue q and pipeline
	// p, a quarter in each alone, and a quarter in neither. It returns the
	// environments reserved and how often each scope's limit refused.
	race := func(ctx context.Context, q, p string) ([]domain.Env, map[capacity.Scope]int) {
		GinkgoHelper()
		var jobs []domain.Job
		for i := range 64 {
			queueID, pipelineID := "other-queue", "other-pipeline"
			if i%4 < 2 {
				queueID = q
			}
			if i%2 == 0 {
				pipelineID = p
			}
			jobs = append(jobs, runnable(ctx, fmt.Sprintf("j%02d", i), queueID, pipelineID))
		}

		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			reached = map[capacity.Scope]int{}
			won     []domain.Env
		)
		for _, j := range jobs {
			wg.Go(func() {
				defer GinkgoRecover()
				env := envFor(j)
				err := prov.Reserve(ctx, j, env, 0)
				var limit *capacity.LimitReached
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					won = append(won, env)
				case errors.As(err, &limit):
					Expect(err).To(MatchError(domain.ErrLimit))
					reached[limit.Key.Scope]++
				default:
					Expect(err).NotTo(HaveOccurred())
				}
			})
		}
		wg.Wait()
		return won, reached
	}

	// releaseAll ends every environment in envs.
	releaseAll := func(ctx context.Context, envs []domain.Env) {
		GinkgoHelper()
		for _, env := range envs {
			Expect(prov.Transition(ctx, env, state.EnvProvisioning, "")).To(Succeed())
			env.State, env.Version = state.EnvProvisioning, env.Version.Next()
			Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		}
	}

	It("never lets 64 concurrent reservations take a counter past its limit, and audits to no drift once all are released", func(ctx SpecContext) {
		q, p := limits(ctx, 10, 6, 4)
		won, reached := race(ctx, q, p)

		snap, err := audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(won).To(HaveLen(10), "the global limit is the tightest overall")
		Expect(snap.Environments[capacity.Key{Scope: capacity.ScopeGlobal}]).To(Equal(10))
		Expect(snap.Environments[capacity.Key{Scope: capacity.ScopeQueue, ID: q}]).To(BeNumerically("<=", 6))
		Expect(snap.Environments[capacity.Key{Scope: capacity.ScopePipeline, ID: p}]).To(BeNumerically("<=", 4))
		Expect(reached).To(HaveKey(capacity.ScopeGlobal))
		Expect(drift(ctx)).To(BeEmpty())

		releaseAll(ctx, won)
		Expect(drift(ctx)).To(BeEmpty())
		snap, err = audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(BeEmpty(), "every counter is back to zero")
	})

	It("fills the queue and pipeline limits exactly under 64 concurrent reservations when the global limit doesn't bind", func(ctx SpecContext) {
		q, p := limits(ctx, 64, 6, 4)
		won, reached := race(ctx, q, p)

		// 32 jobs want queue q and 32 want pipeline p, so both limits are
		// reached whatever order the reservations land in.
		snap, err := audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments[capacity.Key{Scope: capacity.ScopeQueue, ID: q}]).To(Equal(6))
		Expect(snap.Environments[capacity.Key{Scope: capacity.ScopePipeline, ID: p}]).To(Equal(4))
		Expect(reached).To(HaveKey(capacity.ScopeQueue))
		Expect(reached).To(HaveKey(capacity.ScopePipeline))
		Expect(reached).NotTo(HaveKey(capacity.ScopeGlobal))
		Expect(drift(ctx)).To(BeEmpty())

		releaseAll(ctx, won)
		Expect(drift(ctx)).To(BeEmpty())
		snap, err = audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(BeEmpty())
	})

	It("lets exactly 2 of 5 simultaneous passes reserve under a global limit of 2", func(ctx SpecContext) {
		limits(ctx, 2, 0, 0)
		var wg sync.WaitGroup
		errs := make([]error, 5)
		for i := range errs {
			j := runnable(ctx, fmt.Sprintf("j%d", i), "", "")
			wg.Go(func() { errs[i] = prov.Reserve(ctx, j, envFor(j), 0) })
		}
		wg.Wait()
		ok, global := 0, 0
		for _, err := range errs {
			var limit *capacity.LimitReached
			switch {
			case err == nil:
				ok++
			case errors.As(err, &limit) && limit.Key.Scope == capacity.ScopeGlobal:
				global++
			}
		}
		Expect([]int{ok, global}).To(Equal([]int{2, 3}))
	})

	It("leaves a job a limit refuses runnable at its version, with no environment", func(ctx SpecContext) {
		q, _ := limits(ctx, 10, 1, 0)
		first := runnable(ctx, "j1", q, "")
		Expect(prov.Reserve(ctx, first, envFor(first), 0)).To(Succeed())

		j := runnable(ctx, "j2", q, "")
		err := prov.Reserve(ctx, j, envFor(j), 0)
		var limit *capacity.LimitReached
		Expect(errors.As(err, &limit)).To(BeTrue())
		Expect(limit.Key).To(Equal(capacity.Key{Scope: capacity.ScopeQueue, ID: q}))
		after, err := prov.Job(ctx, j.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(after.State).To(Equal(state.JobRunnable))
		Expect(after.Version).To(Equal(j.Version))
		_, err = prov.Env(ctx, envFor(j).ID)
		Expect(err).To(MatchError(domain.ErrNotFound))
	})

	It("counts a draining environment until it ends, and a queued job at neither counter", func(ctx SpecContext) {
		q, p := limits(ctx, 10, 0, 0)
		j := runnable(ctx, "j1", q, p)
		runnable(ctx, "queued", q, p)
		env := envFor(j)
		Expect(prov.Reserve(ctx, j, env, 0)).To(Succeed())
		for _, to := range []state.EnvState{state.EnvProvisioning, state.EnvBooting, state.EnvBound, state.EnvDraining} {
			Expect(prov.Transition(ctx, env, to, "")).To(Succeed())
			env.State, env.Version = to, env.Version.Next()
		}

		want := map[capacity.Key]int{{Scope: capacity.ScopeGlobal}: 1, {Scope: capacity.ScopeQueue, ID: q}: 1, {Scope: capacity.ScopePipeline, ID: p}: 1}
		snap, err := audit.Recount(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(Equal(want), "the queued job adds nothing, and draining still counts")
		Expect(snap.Executing).To(BeEmpty())
		Expect(drift(ctx)).To(BeEmpty())
	})

	It("audits every share item to no drift through reservations, a requeue, an expiry, a cancel and a release, and reports one a direct write corrupted", Label(testsupport.Req(16)), func(ctx SpecContext) {
		q, p := limits(ctx, 10, 10, 10)
		a, b, d := runnable(ctx, "a", q, p), runnable(ctx, "b", q, p), runnable(ctx, "d", q, "")
		c := runnable(ctx, "c", q, p)
		Expect(drift(ctx)).To(BeEmpty(), "three runnable jobs in the share, one with no pipeline in none")

		envs := map[string]domain.Env{}
		for _, j := range []domain.Job{a, b, d} {
			env := envFor(j)
			Expect(prov.Reserve(ctx, j, env, 0)).To(Succeed())
			env.State, env.Version = state.EnvProvisioning, env.Version.Next()
			Expect(prov.Transition(ctx, envFor(j), state.EnvProvisioning, "")).To(Succeed())
			envs[j.ID] = env
		}
		Expect(drift(ctx)).To(BeEmpty(), "two environments and one runnable job in the share")

		Expect(prov.End(ctx, envs["a"], state.EnvTerminated)).To(Succeed())
		Expect(drift(ctx)).To(BeEmpty(), "a requeue: the job is runnable in the share again, and its environment gone from it")

		requeued, err := items.Jobs{Table: table}.Job(ctx, "a")
		Expect(err).NotTo(HaveOccurred())
		Expect(requeued.State).To(Equal(state.JobRunnable))
		before := share(ctx, q, p)
		Expect(items.Jobs{Table: table}.Transition(ctx, requeued, state.JobExpired, job.Fields{})).To(Succeed())
		Expect(share(ctx, q, p).Runnable).To(Equal(before.Runnable-1), "a runnable job's expiry leaves its share")
		Expect(drift(ctx)).To(BeEmpty(), "an expiry of a runnable job")

		before = share(ctx, q, p)
		cancel(ctx, build.JobChange{
			ID: "c", Job: build.Job{ID: "c", QueueID: q, PipelineID: p},
			From: state.Versioned[state.JobState]{State: state.JobRunnable, Version: c.Version}, To: state.JobCanceled,
		})
		Expect(share(ctx, q, p).Runnable).To(Equal(before.Runnable-1), "a runnable job's cancel leaves its share")
		Expect(drift(ctx)).To(BeEmpty(), "a cancel of a runnable job")

		cancel(ctx, build.JobChange{ID: "b", From: state.Versioned[state.JobState]{State: state.JobProvisioning, Version: b.Version.Next()}, To: state.JobCanceled})
		Expect(prov.End(ctx, envs["b"], state.EnvTerminated)).To(Succeed())
		Expect(drift(ctx)).To(BeEmpty(), "a release: the canceled job's environment gone from the share")

		it, err := items.Encode(shareItem{queue: q, pipeline: "ghost", Envs: 2, Runnable: 5})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		Expect(drift(ctx)).To(ConsistOf(
			capacity.Drift{Counter: "environments", Key: capacity.ShareKey(q, "ghost"), Stored: 2, Expected: 0},
			capacity.Drift{Counter: "runnable", Key: capacity.ShareKey(q, "ghost"), Stored: 5, Expected: 0},
		))
	})

	It("reports no drift a reservation between its reads causes, and still reports a counter corrupted while another moved", Label(testsupport.Req(11)), func(ctx SpecContext) {
		q, p := limits(ctx, 10, 10, 10)
		j, k := runnable(ctx, "between-a", q, p), runnable(ctx, "between-b", q, "")
		Expect(drift(ctx)).To(BeEmpty())

		between := &interleaved{Capacity: audit, after: func() {
			Expect(prov.Reserve(ctx, j, envFor(j), 0)).To(Succeed())
		}}
		d, err := capacity.Audit(ctx, between)
		Expect(err).NotTo(HaveOccurred())
		Expect(between.ran).To(BeTrue(), "the reservation ran between the audit's reads")
		Expect(d).To(BeEmpty(), "every counter it moved moved during the audit")

		// A reservation before the recount and its release after leave
		// every counter it holds as it was, though the recount saw it.
		env := envFor(k)
		between = &interleaved{Capacity: audit, after: func() {
			Expect(prov.Reserve(ctx, k, env, 0)).To(Succeed())
		}, afterRecount: func() {
			Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		}}
		before, err := audit.Stored(ctx)
		Expect(err).NotTo(HaveOccurred())
		d, err = capacity.Audit(ctx, between)
		Expect(err).NotTo(HaveOccurred())
		Expect(between.recounted).To(BeTrue())
		now, err := audit.Stored(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(now.Environments).To(Equal(before.Environments), "the counters read as they were")
		Expect(d).To(BeEmpty(), "the counters' writes moved, though their counts didn't")
		l := runnable(ctx, "between-c", q, "")

		// A corrupted counter no write moves during the audit is reported,
		// while the reservation moves the global, queue and share counters.
		ghost := capacity.Key{Scope: capacity.ScopePipeline, ID: "ghost-" + p}
		it, err := items.Encode(counterItem{key: ghost, InUse: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		between = &interleaved{Capacity: audit, after: func() {
			Expect(prov.Reserve(ctx, l, envFor(l), 0)).To(Succeed())
		}}
		d, err = capacity.Audit(ctx, between)
		Expect(err).NotTo(HaveOccurred())
		Expect(d).To(Equal([]capacity.Drift{{Counter: "executing", Key: ghost, Stored: 1, Expected: 0}}))
	})

	It("counts a job a concurrency slot makes runnable into its share, with no drift", Label(testsupport.Req(16)), func(ctx SpecContext) {
		q, p := limits(ctx, 10, 10, 10)
		j := items.Job{
			ID: "limited", BuildID: "b", StepID: "limited", Attempt: 1, PipelineID: p, QueueID: q, State: state.JobLimiting, Version: state.First,
			ScheduledAt: items.Time(time.Now()), ConcurrencyGroup: "deploy", ConcurrencyLimit: 1,
		}
		j.SetQueued()
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		Expect(drift(ctx)).To(BeEmpty(), "a limiting job counts in no share")

		Expect(items.Concurrency{Table: table}.Acquire(ctx, "deploy", concurrency.Member{JobID: j.ID, State: j.State, Version: j.Version, Limit: 1})).To(Succeed())
		Expect(share(ctx, q, p).Runnable).To(Equal(1), "the slot's job enters its share")
		ji, err := table.Get(ctx, items.JobKey(j.ID), true)
		Expect(err).NotTo(HaveOccurred())
		got, err := items.Decode[items.Job](ji)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(state.JobRunnable))
		Expect(got.LimitedPK).To(BeEmpty(), "it left its group's queue in the same transaction")
		Expect(drift(ctx)).To(BeEmpty())
	})

	It("decrements each counter once when the same release is replayed three times", Label(testsupport.Req(20)), func(ctx SpecContext) {
		q, p := limits(ctx, 10, 5, 5)
		j := runnable(ctx, "j1", q, p)
		env := envFor(j)
		Expect(prov.Reserve(ctx, j, env, 0)).To(Succeed())
		Expect(prov.Transition(ctx, env, state.EnvProvisioning, "")).To(Succeed())
		env.State, env.Version = state.EnvProvisioning, env.Version.Next()

		Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		for range 2 {
			Expect(prov.End(ctx, env, state.EnvTerminated)).To(MatchError(domain.ErrStale))
		}
		snap, err := audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(BeEmpty())
		Expect(drift(ctx)).To(BeEmpty())
	})

	It("creates the counter of a queue its configuration never created, with no limit", func(ctx SpecContext) {
		limits(ctx, 10, 0, 0)
		j := runnable(ctx, "j1", "unconfigured", "")
		Expect(prov.Reserve(ctx, j, envFor(j), 0)).To(Succeed())
		snap, err := audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(HaveKeyWithValue(capacity.Key{Scope: capacity.ScopeQueue, ID: "unconfigured"}, 1))
	})

	It("counts a job executing from acquired until it finishes, in its queue and its pipeline", func(ctx SpecContext) {
		q, p := limits(ctx, 10, 0, 0)
		pj := runnable(ctx, "j1", q, p)
		env := envFor(pj)
		Expect(prov.Reserve(ctx, pj, env, 0)).To(Succeed())
		for _, to := range []state.EnvState{state.EnvProvisioning, state.EnvBooting, state.EnvBound} {
			Expect(prov.Transition(ctx, env, to, "")).To(Succeed())
			env.State, env.Version = to, env.Version.Next()
		}
		jobs := items.Jobs{Table: table}
		j, err := jobs.Job(ctx, pj.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(jobs.Acquire(ctx, j, job.Fields{})).To(Succeed())
		j, err = jobs.Job(ctx, pj.ID)
		Expect(err).NotTo(HaveOccurred())

		executing := map[capacity.Key]int{{Scope: capacity.ScopeQueue, ID: q}: 1, {Scope: capacity.ScopePipeline, ID: p}: 1}
		snap, err := audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Executing).To(Equal(executing))

		Expect(jobs.Transition(ctx, j, state.JobRunning, job.Fields{})).To(Succeed())
		j.State, j.Version = state.JobRunning, j.Version.Next()
		snap, err = audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Executing).To(Equal(executing), "running is still executing")

		Expect(jobs.Transition(ctx, j, state.JobFinished, job.Fields{})).To(Succeed())
		snap, err = audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Executing).To(BeEmpty())
		Expect(snap.Environments).To(HaveLen(3), "the environment still holds its slots until it ends")
		Expect(drift(ctx)).To(BeEmpty())

		Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		snap, err = audit.Snapshot(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Environments).To(BeEmpty(), "its end gives every slot back")
		Expect(drift(ctx)).To(BeEmpty())
	})
})

// shareItem is a share item as a direct write would leave it.
type shareItem struct {
	queue, pipeline string
	Envs            int `dynamodbav:"envs"`
	Runnable        int `dynamodbav:"runnable"`
}

func (s shareItem) Key() store.Key { return items.ShareKey(s.queue, s.pipeline) }

// counterItem is an executing-jobs counter written directly, as a
// corruption would.
type counterItem struct {
	key   capacity.Key
	InUse int `dynamodbav:"in_use"`
}

func (c counterItem) Key() store.Key { return items.ExecutingKey(c.key) }

// interleaved is a capacity.AuditStore over the table that runs after once,
// after the audit's first read of the counters and before its recount, as
// a write from live traffic would land.
type interleaved struct {
	items.Capacity
	after        func()
	ran          bool
	afterRecount func()
	recounted    bool
}

func (i *interleaved) Recount(ctx context.Context) (capacity.Snapshot, error) {
	snap, err := i.Capacity.Recount(ctx)
	if err == nil && i.afterRecount != nil && !i.recounted {
		i.recounted = true
		i.afterRecount()
	}
	return snap, err
}

func (i *interleaved) Stored(ctx context.Context) (capacity.Snapshot, error) {
	snap, err := i.Capacity.Stored(ctx)
	if err == nil && !i.ran {
		i.ran = true
		i.after()
	}
	return snap, err
}
