package items_test

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Recovery's writes in the table", Ordered, Label(testsupport.Integration, testsupport.Req(21), testsupport.Req(1), testsupport.Req(2)), func() {
	var table *store.Table

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-recovery-items")
		_, err := adapters.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.HeartbeatLossTimer: time.Minute, state.JobExpiryTimer: time.Hour}})
		Expect(items.EnsureGlobalCapacity(ctx, table, 100)).To(Succeed())
	})

	// put writes v with extra attributes.
	put := func(ctx SpecContext, v items.Keyed, extra store.Item) {
		GinkgoHelper()
		it, err := items.Encode(v)
		Expect(err).NotTo(HaveOccurred())
		for k, a := range extra {
			it[k] = a
		}
		Expect(table.Create(ctx, it)).To(Succeed())
	}
	jobOf := func(ctx SpecContext, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}
	envItem := func(ctx SpecContext, id string) store.Item {
		GinkgoHelper()
		it, err := table.Get(ctx, items.EnvironmentKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		return it
	}
	number := func(it store.Item, name string) string {
		n, ok := it[name].(*types.AttributeValueMemberN)
		if !ok {
			return ""
		}
		return n.Value
	}

	// created is when the jobs ending seeds were created.
	created := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

	// ending seeds an environment in from, holding job jobID in js and a
	// slot of the global limit, counted as activity, and ends it
	// terminated through the release transaction.
	// endingAs is ending, ending the environment in to.
	endingAs := func(ctx SpecContext, from state.EnvState, ref string, js state.JobState, unacquired int, to state.EnvState) (envID, jobID string, err error) {
		envID, jobID = testkit.RunName("env"), testkit.RunName("job")
		_, err = table.Update(ctx, items.GlobalCapacityKey, expression.Add(expression.Name("in_use"), expression.Value(1)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		Expect(itemstest.CountActivity(ctx, table, envID)).To(Succeed())
		put(ctx, items.Environment{ID: envID, JobID: jobID, State: from, Version: state.First, Ref: ref, Holds: []string{"GLOBAL"}, LivePK: items.LivePK(envID), ReconciledAt: items.Time(time.Now())}, nil)
		put(ctx, items.Job{ID: jobID, EnvID: envID, QueueID: "q", State: js, Version: state.First, UnacquiredEnvs: unacquired, CreatedAt: items.Time(created)}, nil)
		prov := items.Provisioning{Table: table}
		env, err := prov.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		return envID, jobID, prov.End(ctx, env, to)
	}
	ending := func(ctx SpecContext, from state.EnvState, ref string, js state.JobState, unacquired int) (envID, jobID string, err error) {
		return endingAs(ctx, from, ref, js, unacquired, state.EnvTerminated)
	}

	DescribeTable("loses the job an ending environment holds acquired or running, with exit status -1 and no signal reason",
		func(ctx SpecContext, js state.JobState) {
			envID, jobID, err := ending(ctx, state.EnvDraining, "ref", js, 0)
			Expect(err).NotTo(HaveOccurred())
			j := jobOf(ctx, jobID)
			Expect(j.State).To(Equal(state.JobLost))
			Expect(j.Version).To(Equal(state.First.Next()))
			Expect(j.Finish).To(Equal(&items.JobFinish{ExitStatus: job.LostExitStatus}))
			Expect(j.FinishReceivedAt).NotTo(BeEmpty())
			Expect(envItem(ctx, envID)).NotTo(HaveKey("live_pk"), "it leaves the live_envs index")
		},
		Entry("acquired", state.JobAcquired),
		Entry("running", state.JobRunning),
	)

	It("leaves a job that already has an outcome as it is", func(ctx SpecContext) {
		_, jobID, err := ending(ctx, state.EnvDraining, "ref", state.JobFinished, 0)
		Expect(err).NotTo(HaveOccurred())
		j := jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Version).To(Equal(state.First))
	})

	It("returns a provisioning job to runnable, counting the environment only when it reached provisioning", Label(testsupport.Req(15)), func(ctx SpecContext) {
		_, jobID, err := ending(ctx, state.EnvDraining, "ref", state.JobProvisioning, 0)
		Expect(err).NotTo(HaveOccurred())
		j := jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobRunnable))
		it, err := table.Get(ctx, items.JobKey(jobID), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(it).To(HaveKeyWithValue(state.JobExpiryTimer.DueAttribute(), &types.AttributeValueMemberS{Value: store.Due(created.Add(time.Hour))}),
			"the requeue arms the expiry again at its due time from the job's creation, since one that fired while provisioning is spent")
		Expect(j.UnacquiredEnvs).To(Equal(1))
		Expect(j.EnvID).To(BeEmpty())

		_, jobID, err = ending(ctx, state.EnvDraining, "", state.JobProvisioning, 2)
		Expect(err).NotTo(HaveOccurred())
		j = jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobRunnable))
		Expect(j.UnacquiredEnvs).To(Equal(2), "an environment the backend never named doesn't count")
	})

	It("counts an environment the backend failed after accepting it, unnamed, and not one failed for want of capacity", Label(testsupport.Req(15)), func(ctx SpecContext) {
		_, jobID, err := endingAs(ctx, state.EnvProvisioning, "", state.JobProvisioning, provision.GiveUpAfter-1, state.EnvFailed)
		Expect(err).NotTo(HaveOccurred())
		j := jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobLost), "a backend refusing every launch gives the job up rather than looping")
		Expect(j.UnacquiredEnvs).To(Equal(provision.GiveUpAfter))

		_, jobID, err = endingAs(ctx, state.EnvRequested, "", state.JobProvisioning, provision.GiveUpAfter-1, state.EnvFailed)
		Expect(err).NotTo(HaveOccurred())
		j = jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobRunnable))
		Expect(j.UnacquiredEnvs).To(Equal(provision.GiveUpAfter - 1))
	})

	It("gives a provisioning job up as lost, with stack_error, at the environment that makes GiveUpAfter", func(ctx SpecContext) {
		_, jobID, err := ending(ctx, state.EnvDraining, "ref", state.JobProvisioning, provision.GiveUpAfter-1)
		Expect(err).NotTo(HaveOccurred())
		j := jobOf(ctx, jobID)
		Expect(j.State).To(Equal(state.JobLost))
		Expect(j.Finish).To(Equal(&items.JobFinish{ExitStatus: job.LostExitStatus, SignalReason: provision.GiveUpSignalReason}))
		Expect(j.UnacquiredEnvs).To(Equal(provision.GiveUpAfter))
	})

	It("arms heartbeat loss again on each heartbeat of a bound environment, and only records the heartbeat of one that isn't", func(ctx SpecContext) {
		bound, draining := testkit.RunName("env"), testkit.RunName("env")
		armed := store.Item{
			"deadline.heartbeat_loss.epoch": &types.AttributeValueMemberN{Value: "1"},
			"deadline.heartbeat_loss.due":   &types.AttributeValueMemberS{Value: items.Time(time.Now())},
		}
		put(ctx, items.Environment{ID: bound, State: state.EnvBound, Version: state.First}, armed)
		put(ctx, items.Environment{ID: draining, State: state.EnvDraining, Version: state.First}, store.Item{
			"deadline.heartbeat_loss.epoch": &types.AttributeValueMemberN{Value: "2"},
		})
		ags := items.Agents{Table: table}
		for i := range 2 {
			before := time.Now()
			Expect(ags.Heartbeat(ctx, bound, before)).To(Succeed())
			it := envItem(ctx, bound)
			Expect(number(it, "deadline.heartbeat_loss.epoch")).To(Equal(strconv.Itoa(i + 2)))
			due, err := time.Parse(state.DueLayout, it["deadline.heartbeat_loss.due"].(*types.AttributeValueMemberS).Value)
			Expect(err).NotTo(HaveOccurred())
			Expect(due).To(BeTemporally("~", before.Add(time.Minute), 5*time.Second))
			Expect(number(it, "version")).To(Equal("1"), "a heartbeat is no transition")
		}

		Expect(ags.Heartbeat(ctx, draining, time.Now())).To(Succeed())
		it := envItem(ctx, draining)
		Expect(number(it, "deadline.heartbeat_loss.epoch")).To(Equal("2"))
		Expect(it).NotTo(HaveKey("deadline.heartbeat_loss.due"))
		Expect(it).To(HaveKey("heartbeat_at"))
	})

	It("lists the items due earliest across the due index, with their due deadlines, and settles each to its earliest deadline still to come", Label(testsupport.Req(23)), func(ctx SpecContext) {
		sweeps := items.Sweeps{Table: table}
		// Earlier specs' items are due now; these are due long before.
		env, jobID := testkit.RunName("env"), testkit.RunName("job")
		at := func(minute int) time.Time { return time.Date(2001, 1, 1, 0, minute, 0, 0, time.UTC) }
		listed := func(next time.Time) store.Item {
			return store.Item{"next_due": &types.AttributeValueMemberS{Value: store.Due(next)}, "due_pk": &types.AttributeValueMemberS{Value: store.DuePartition(store.Due(next))}}
		}
		withDue := func(it store.Item, k state.TimerKind, epoch string, due time.Time) store.Item {
			it[k.EpochAttribute()] = &types.AttributeValueMemberN{Value: epoch}
			it[k.DueAttribute()] = &types.AttributeValueMemberS{Value: store.Due(due)}
			return it
		}
		// The environment's next_due is a write's own time, before its
		// earliest due time.
		put(ctx, items.Environment{ID: env, State: state.EnvBound, Version: state.First},
			withDue(withDue(listed(at(0)), state.HeartbeatLossTimer, "4", at(5)), state.EnvLifetimeTimer, "1", at(30)))
		put(ctx, items.Job{ID: jobID, State: state.JobRunnable, Version: state.First}, withDue(listed(at(5)), state.JobExpiryTimer, "2", at(5)))

		overdue := func(limit int) func() ([]recovery.Guarded, error) {
			return func() ([]recovery.Guarded, error) { return sweeps.Overdue(ctx, at(10), limit) }
		}
		// The index is eventually consistent.
		Eventually(overdue(10)).WithTimeout(10 * time.Second).Should(Equal([]recovery.Guarded{
			{Entity: state.EntityEnvironment, ID: env, Due: []recovery.Due{
				{Kind: state.HeartbeatLossTimer, Entity: env, Epoch: 4, At: at(5)},
				{Kind: state.EnvLifetimeTimer, Entity: env, Epoch: 1, At: at(30)},
			}},
			{Entity: state.EntityJob, ID: jobID, Due: []recovery.Due{{Kind: state.JobExpiryTimer, Entity: jobID, Epoch: 2, At: at(5)}}},
		}))
		Expect(overdue(1)()).To(HaveExactElements(HaveField("ID", env)), "the earliest first")

		later := func(d recovery.Due) bool { return d.At.After(at(10)) }
		Expect(sweeps.Settle(ctx, state.EntityEnvironment, env, later)).To(Succeed())
		Expect(sweeps.Settle(ctx, state.EntityJob, jobID, later)).To(Succeed())
		it := envItem(ctx, env)
		Expect(it["next_due"]).To(Equal(&types.AttributeValueMemberS{Value: store.Due(at(30))}), "the lifetime is the earliest still to come")
		Expect(it["due_pk"]).To(Equal(&types.AttributeValueMemberS{Value: store.DuePartition(store.Due(at(30)))}))
		j, err := table.Get(ctx, items.JobKey(jobID), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(j).NotTo(HaveKey("next_due"), "nothing is still to come, so the index drops the job")
		Expect(j).NotTo(HaveKey("due_pk"))
		Eventually(overdue(10)).WithTimeout(10 * time.Second).Should(BeEmpty())

		gone := testkit.RunName("env")
		Expect(sweeps.Settle(ctx, state.EntityEnvironment, gone, later)).To(Succeed(), "an item that's gone")

		By("leaving out, and reporting, an item the index lists that no deadline guards")
		stray := store.Item{"pk": &types.AttributeValueMemberS{Value: "QUEUE#" + testkit.RunName("q")}, "sk": &types.AttributeValueMemberS{Value: "QUEUE"}}
		for k, v := range listed(at(1)) {
			stray[k] = v
		}
		Expect(table.Create(ctx, stray)).To(Succeed())
		put(ctx, items.Job{ID: jobID + "-2", State: state.JobRunnable, Version: state.First}, withDue(listed(at(2)), state.JobExpiryTimer, "1", at(2)))
		Eventually(func(g Gomega) {
			out, err := sweeps.Overdue(ctx, at(10), 10)
			g.Expect(err).To(MatchError(ContainSubstring("no deadline guards it")))
			g.Expect(out).To(HaveExactElements(HaveField("ID", jobID+"-2")))
		}).WithTimeout(10 * time.Second).Should(Succeed())
		_, err = table.Get(ctx, items.EnvironmentKey(gone), true)
		Expect(err).To(MatchError(store.ErrNotFound), "settling creates nothing")
	})
})
