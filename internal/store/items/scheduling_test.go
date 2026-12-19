package items_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	domain "github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("scheduling passes against the table", Label(testsupport.Integration, testsupport.Req(16), testsupport.Req(20)), func() {
	var (
		table  *store.Table
		sched  *scheduler.Scheduler
		prov   items.Provisioning
		shares items.Scheduling
		queue  string
		pipeA  string
		pipeB  string
		seq    atomic.Int64
	)

	// A cluster with one queue limited to queueLimit environments and two
	// pipelines, under a global limit of 100.
	setup := func(ctx context.Context, queueLimit int) {
		GinkgoHelper()
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-scheduler")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)
		prov = items.Provisioning{Table: table}
		shares = items.Scheduling{Table: table}

		svc := &config.Service{Store: items.Config{Table: table}}
		_, err = svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 100}, nil)
		Expect(err).NotTo(HaveOccurred())
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Limit: config.Limit(queueLimit), Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		queue = q.ID
		for _, p := range []*string{&pipeA, &pipeB} {
			created, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: fmt.Sprintf("p%d", seq.Add(1)), Repository: "r", DefaultBranch: "main"}, nil)
			Expect(err).NotTo(HaveOccurred())
			*p = created.ID
		}
		p := &domain.Provisioner{Store: prov, NewID: func() string { return fmt.Sprintf("env-%d", seq.Add(1)) }}
		sched = &scheduler.Scheduler{Store: shares, Reserver: p}
	}

	// runnable writes n runnable jobs of pipeline, each scheduled after
	// every job written before, counted in the pipeline's share item as
	// a job's transition into runnable counts it.
	runnable := func(ctx context.Context, pipeline string, n int) {
		GinkgoHelper()
		for range n {
			i := seq.Add(1)
			j := items.Job{
				ID: fmt.Sprintf("job-%06d", i), BuildID: "b", StepID: fmt.Sprint(i), Attempt: 1,
				PipelineID: pipeline, QueueID: queue, State: state.JobRunnable, Version: state.First,
				ScheduledAt: fmt.Sprintf("2026-01-01T00:00:00.%06dZ", i),
			}
			j.SetRunnable(time.Unix(0, 0))
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			var tx store.Tx
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
			tx.Update(items.ShareKey(queue, pipeline), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
			Expect(table.Write(ctx, &tx)).To(Succeed())
		}
	}

	// counted is the queue's counter: environments in use and rounds.
	counted := func(ctx context.Context) (inUse int, rounds uint64) {
		GinkgoHelper()
		q, err := shares.Queue(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		return q.InUse, q.Rounds
	}

	// provisioning lists the jobs reserved, by pipeline, and checks each
	// has exactly one environment, requested, of its own.
	provisioning := func(ctx context.Context) map[string][]string {
		GinkgoHelper()
		out := map[string][]string{}
		envs := map[string]string{}
		Expect(table.Scan(ctx, expression.Name("sk").Equal(expression.Value("JOB")), func(page []store.Item) error {
			for _, it := range page {
				j, err := items.Decode[items.Job](it)
				Expect(err).NotTo(HaveOccurred())
				if j.State != state.JobProvisioning {
					continue
				}
				Expect(envs).NotTo(HaveKey(j.EnvID), "an environment serves one job")
				envs[j.EnvID] = j.ID
				e, err := prov.Env(ctx, j.EnvID)
				Expect(err).NotTo(HaveOccurred())
				Expect(e.JobID).To(Equal(j.ID))
				Expect(e.PipelineID).To(Equal(j.PipelineID))
				out[j.PipelineID] = append(out[j.PipelineID], j.ID)
			}
			return nil
		})).To(Succeed())
		return out
	}

	shareOf := func(ctx context.Context, pipeline string) scheduler.Share {
		GinkgoHelper()
		all, err := shares.Shares(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		for _, sh := range all {
			if sh.PipelineID == pipeline {
				return sh
			}
		}
		return scheduler.Share{PipelineID: pipeline}
	}

	It("serves the pipeline with one job beside 40 of another's in one pass at capacity 2, and counts each share", func(ctx SpecContext) {
		setup(ctx, 2)
		runnable(ctx, pipeA, 40)
		runnable(ctx, pipeB, 1)
		res, err := sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(scheduler.Result{Reserved: 2, Limit: capacity.ScopeQueue}))
		got := provisioning(ctx)
		Expect(got[pipeA]).To(HaveLen(1))
		Expect(got[pipeB]).To(HaveLen(1))
		Expect(shareOf(ctx, pipeA)).To(shareWith(pipeA, 1, 39))
		Expect(shareOf(ctx, pipeB)).To(shareWith(pipeB, 1, 0))
		inUse, rounds := counted(ctx)
		Expect(inUse).To(Equal(2))
		Expect(rounds).To(Equal(uint64(2)))
	})

	It("reserves no more than the limits allow when a pass is delivered again, or 20 run at once", func(ctx SpecContext) {
		setup(ctx, 6)
		runnable(ctx, pipeA, 40)
		runnable(ctx, pipeB, 40)
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			total   int
			errored []error
		)
		for range 20 {
			wg.Go(func() {
				res, err := sched.Pass(ctx, queue)
				mu.Lock()
				defer mu.Unlock()
				total += res.Reserved
				if err != nil {
					errored = append(errored, err)
				}
			})
		}
		wg.Wait()
		Expect(errored).To(BeEmpty())
		Expect(total).To(Equal(6))

		res, err := sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Reserved).To(BeZero(), "a redelivered pass finds the queue full")

		got := provisioning(ctx)
		Expect(len(got[pipeA]) + len(got[pipeB])).To(Equal(6))
		a, b := shareOf(ctx, pipeA), shareOf(ctx, pipeB)
		Expect(a.Envs).To(Equal(len(got[pipeA])))
		Expect(b.Envs).To(Equal(len(got[pipeB])))
		Expect(a.Runnable + b.Runnable).To(Equal(74))
		inUse, rounds := counted(ctx)
		Expect(inUse).To(Equal(6))
		Expect(rounds).To(Equal(uint64(6)))
	})

	It("gives an ended environment's share back, returns its job to the runnable count, and serves it again", Label(testsupport.Req(11)), func(ctx SpecContext) {
		setup(ctx, 1)
		runnable(ctx, pipeA, 1)
		_, err := sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		id := provisioning(ctx)[pipeA][0]
		j, err := prov.Job(ctx, id)
		Expect(err).NotTo(HaveOccurred())
		env, err := prov.Env(ctx, j.EnvID)
		Expect(err).NotTo(HaveOccurred())
		Expect(shareOf(ctx, pipeA)).To(shareWith(pipeA, 1, 0))
		Expect(itemstest.Activity(ctx, table, env.ID)).To(Equal(1), "the reservation counted the environment as activity")

		Expect(prov.End(ctx, env, state.EnvFailed)).To(Succeed())
		Expect(shareOf(ctx, pipeA)).To(shareWith(pipeA, 0, 1))
		Expect(itemstest.Activity(ctx, table, env.ID)).To(BeZero(), "its end took the count back")
		Expect(prov.End(ctx, env, state.EnvFailed)).NotTo(Succeed())
		Expect(itemstest.Activity(ctx, table, env.ID)).To(BeZero(), "a second end changes nothing")

		res, err := sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Reserved).To(Equal(1))
		Expect(provisioning(ctx)[pipeA]).To(Equal([]string{id}))
	})

	It("deletes a share item once it counts nothing", func(ctx SpecContext) {
		setup(ctx, 1)
		runnable(ctx, pipeA, 1)
		_, err := sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		j, err := prov.Job(ctx, provisioning(ctx)[pipeA][0])
		Expect(err).NotTo(HaveOccurred())
		env, err := prov.Env(ctx, j.EnvID)
		Expect(err).NotTo(HaveOccurred())
		// The job ends first, so the environment's end gives nothing back.
		_, err = table.Update(ctx, items.JobKey(j.ID), expression.Set(expression.Name("state"), expression.Value(state.JobCanceled)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())

		_, err = sched.Pass(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		all, err := shares.Shares(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(all).To(BeEmpty())
	})

	It("commits a plan's receipt in its last transaction at every size around a transaction's bound, and alone for a plan that changes nothing", Label(testsupport.Req(8)), func(ctx SpecContext) {
		setup(ctx, 0)
		receipts := store.Receipts{Table: table}
		write := func(v items.Keyed) {
			GinkgoHelper()
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		receipt := func(id string) (idempotency.Key, idempotency.Write) {
			GinkgoHelper()
			k := idempotency.Key{Principal: "token:t", Procedure: "/thresh.v1.BuildService/CancelBuild", RequestID: id}
			w, err := receipts.ReceiptWrite(k, sha256.Sum256([]byte(id)), []byte("response"), time.Now().Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			return k, w
		}
		committed := func(k idempotency.Key) bool {
			GinkgoHelper()
			_, ok, err := receipts.Lookup(ctx, k)
			Expect(err).NotTo(HaveOccurred())
			return ok
		}
		for n := 95; n <= 100; n++ {
			id := fmt.Sprintf("r%d", n)
			write(items.Build{ID: id, State: state.BuildRunning, Version: state.First})
			write(items.BuildGraph{BuildID: id, Version: state.First, Graph: "{}"})
			p := build.Plan{BuildID: id, Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: state.First}, GraphVersion: state.First, State: state.BuildRunning}
			for i := range n {
				job := fmt.Sprintf("%s-%03d", id, i)
				write(items.Job{ID: job, BuildID: id, StepID: job, Attempt: 1, State: state.JobPending, Version: state.First})
				p.Jobs = append(p.Jobs, build.JobChange{ID: job, Job: build.Job{ID: job}, From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobRunnable, BecameReady: true})
			}
			var k idempotency.Key
			k, p.Receipt = receipt(id)
			Expect(items.Builds{Table: table}.Write(ctx, p)).To(Succeed(), "%d jobs", n)
			Expect(committed(k)).To(BeTrue(), "%d jobs", n)
		}

		write(items.Build{ID: "noop", State: state.BuildCanceled, Version: state.First})
		k, w := receipt("noop")
		noop := build.Plan{BuildID: "noop", Build: state.Versioned[state.BuildState]{State: state.BuildCanceled, Version: state.First.Next()}, State: state.BuildCanceled, Receipt: w}
		Expect(items.Builds{Table: table}.Write(ctx, noop)).To(MatchError(build.ErrStale), "conditioned on the build's version")
		Expect(committed(k)).To(BeFalse())
		noop.Build.Version = state.First
		Expect(items.Builds{Table: table}.Write(ctx, noop)).To(Succeed())
		Expect(committed(k)).To(BeTrue())
	})

	It("counts jobs into and out of their share items across a plan larger than one transaction, and none for a job with no pipeline", func(ctx SpecContext) {
		setup(ctx, 0)
		const n = 150
		write := func(v items.Keyed) {
			GinkgoHelper()
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		write(items.Build{ID: "b", PipelineID: pipeA, Number: 1, State: state.BuildRunning, Version: state.First})
		write(items.BuildGraph{BuildID: "b", Version: state.First, Graph: "{}"})
		var ready build.Plan
		ready.BuildID, ready.Build, ready.GraphVersion, ready.State = "b", state.Versioned[state.BuildState]{State: state.BuildRunning, Version: state.First}, state.First, state.BuildRunning
		for i := range n + 4 {
			q, p := "q1", pipeA
			if i%2 == 1 {
				q = "q2"
			}
			if i >= n {
				p = ""
			}
			id := fmt.Sprintf("plan-%03d", i)
			write(items.Job{ID: id, BuildID: "b", StepID: id, Attempt: 1, PipelineID: p, QueueID: q, State: state.JobPending, Version: state.First})
			ready.Jobs = append(ready.Jobs, build.JobChange{ID: id, Job: build.Job{ID: id, QueueID: q, PipelineID: p}, From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobRunnable, BecameReady: true})
		}
		Expect(items.Builds{Table: table}.Write(ctx, ready)).To(Succeed())

		counts := func(q string) (int, int) {
			GinkgoHelper()
			all, err := items.Scheduling{Table: table}.Shares(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(all).To(HaveLen(1), "one share item for the pipeline, none for the jobs with no pipeline")
			return all[0].Envs, all[0].Runnable
		}
		for _, q := range []string{"q1", "q2"} {
			envs, runnable := counts(q)
			Expect(envs).To(BeZero())
			Expect(runnable).To(Equal(n / 2))
		}
		b, err := table.Get(ctx, items.BuildKey("b"), true)
		Expect(err).NotTo(HaveOccurred())
		bi, err := items.Decode[items.Build](b)
		Expect(err).NotTo(HaveOccurred())
		Expect(bi.Version).To(Equal(state.First.Next().Next()), "two transactions, each holding as many jobs as fit beside their two share items")

		cancel := build.Plan{BuildID: "b", Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: bi.Version}, GraphVersion: state.First, State: state.BuildRunning}
		for i := range n - 10 {
			q := "q1"
			if i%2 == 1 {
				q = "q2"
			}
			id := fmt.Sprintf("plan-%03d", i)
			cancel.Jobs = append(cancel.Jobs, build.JobChange{ID: id, Job: build.Job{ID: id, QueueID: q, PipelineID: pipeA}, From: state.Versioned[state.JobState]{State: state.JobRunnable, Version: state.First.Next()}, To: state.JobCanceled})
		}
		Expect(items.Builds{Table: table}.Write(ctx, cancel)).To(Succeed())
		for _, q := range []string{"q1", "q2"} {
			_, runnable := counts(q)
			Expect(runnable).To(Equal(5))
		}
	})

	It("refuses a reservation at a round earlier than the one that last served the pipeline", func(ctx SpecContext) {
		setup(ctx, 0)
		runnable(ctx, pipeA, 1)
		_, err := table.Update(ctx, items.ShareKey(queue, pipeA), expression.Set(expression.Name("since"), expression.Value(10)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		j, err := prov.Job(ctx, fmt.Sprintf("job-%06d", seq.Load()))
		Expect(err).NotTo(HaveOccurred())
		env := domain.Env{
			ID: "env-round", JobID: j.ID, QueueID: queue, PipelineID: pipeA, State: state.EnvRequested, Version: state.First, Holds: capacity.Holds(queue, pipeA),
			Spend: spending.Reserve(time.Now(), 0, spending.Expectation{}),
		}
		Expect(prov.Reserve(ctx, j, env, 9)).To(MatchError(domain.ErrRound))
		Expect(itemstest.Activity(ctx, table, env.ID)).To(BeZero(), "a refused reservation counts nothing")
		Expect(prov.Reserve(ctx, j, env, 10)).To(Succeed())
		Expect(itemstest.Activity(ctx, table, env.ID)).To(Equal(1))
		Expect(shareOf(ctx, pipeA)).To(And(shareWith(pipeA, 1, 0), HaveField("Since", uint64(10))))
	})

	It("lists every queue, and reads when its oldest runnable job became runnable from the runnable_age index", func(ctx SpecContext) {
		setup(ctx, 0)
		Expect(shares.QueueIDs(ctx)).To(Equal([]string{queue}))
		_, ok, err := shares.OldestRunnable(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "a queue with no runnable job")

		runnable(ctx, pipeA, 2)
		Eventually(func(ctx context.Context) (time.Time, error) {
			at, _, err := shares.OldestRunnable(ctx, queue)
			return at, err
		}).WithContext(ctx).Should(BeTemporally("==", time.Unix(0, 0)))
	})

	It("reads a queue's backoff_until, and refuses one that isn't a time", Label(testsupport.Req(19)), func(ctx SpecContext) {
		setup(ctx, 0)
		until := time.Date(2026, 3, 4, 5, 6, 7, 8e6, time.UTC)
		_, err := table.Update(ctx, items.QueueCapacityKey(queue), expression.Set(expression.Name("backoff_until"), expression.Value(items.Time(until))), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		q, err := shares.Queue(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(q.BackoffUntil).To(BeTemporally("==", until))

		_, err = table.Update(ctx, items.QueueCapacityKey(queue), expression.Set(expression.Name("backoff_until"), expression.Value("soon")), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		_, err = shares.Queue(ctx, queue)
		Expect(err).To(MatchError(ContainSubstring("backoff_until")))
	})

	It("marks eligibility only on a share item that exists, and never moves since back", func(ctx SpecContext) {
		setup(ctx, 0)
		runnable(ctx, pipeA, 1)
		Expect(shares.Mark(ctx, queue, pipeA, true, 4)).To(Succeed())
		Expect(shareOf(ctx, pipeA)).To(And(HaveField("Eligible", true), HaveField("Since", uint64(4))))
		Expect(shares.Mark(ctx, queue, pipeA, false, 6)).To(Succeed())
		Expect(shareOf(ctx, pipeA)).To(And(HaveField("Eligible", false), HaveField("Since", uint64(4))), "marking ineligible keeps since")
		_, err := table.Update(ctx, items.ShareKey(queue, pipeA), expression.Set(expression.Name("since"), expression.Value(9)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		Expect(shares.Mark(ctx, queue, pipeA, true, 7)).To(Succeed())
		Expect(shareOf(ctx, pipeA)).To(And(HaveField("Eligible", false), HaveField("Since", uint64(9))), "a later round served it")

		Expect(shares.Mark(ctx, queue, pipeB, true, 1)).To(Succeed())
		all, err := shares.Shares(ctx, queue)
		Expect(err).NotTo(HaveOccurred())
		Expect(all).To(HaveLen(1), "no share item for a pipeline with nothing in the queue")
	})
})

// shareWith matches a share of pipeline with envs environments and
// runnable jobs.
func shareWith(pipeline string, envs, runnable int) OmegaMatcher {
	return And(
		HaveField("PipelineID", pipeline),
		HaveField("Envs", envs),
		HaveField("Runnable", runnable),
	)
}
