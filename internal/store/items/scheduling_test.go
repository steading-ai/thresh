package items_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	domain "github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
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
		_, err = svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 100})
		Expect(err).NotTo(HaveOccurred())
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"})
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Limit: config.Limit(queueLimit), Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}})
		Expect(err).NotTo(HaveOccurred())
		queue = q.ID
		for _, p := range []*string{&pipeA, &pipeB} {
			created, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: fmt.Sprintf("p%d", seq.Add(1)), Repository: "r", DefaultBranch: "main"})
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

	It("serves the pipeline with one job ahead of 40 of another's, and counts each share", func(ctx SpecContext) {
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

		Expect(prov.End(ctx, env, state.EnvFailed)).To(Succeed())
		Expect(shareOf(ctx, pipeA)).To(shareWith(pipeA, 0, 1))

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
