package items_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Agents in the table", Ordered, Label(testsupport.Integration, testsupport.Req(8), testsupport.Op("agent.register")), func() {
	var (
		table *store.Table
		ags   items.Agents
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-agents")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		ags = items.Agents{Table: table}
	})

	seed := func(ctx SpecContext, envState state.EnvState, jobState state.JobState) (string, string) {
		GinkgoHelper()
		env, job := testkit.RunName("env"), testkit.RunName("job")
		for _, v := range []items.Keyed{
			items.Environment{ID: env, JobID: job, State: envState, Version: state.First},
			items.Job{ID: job, EnvID: env, State: jobState, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		return env, job
	}

	It("registers, binds and drains an environment through conditional writes", func(ctx SpecContext) {
		envID, jobID := seed(ctx, state.EnvBooting, state.JobProvisioning)
		svc := &agent.Service{Store: ags, Tokens: fixedTokens{}}

		first, err := svc.Register(ctx, envID, jobID, agent.Agent{Name: "a", Features: []string{"acquire-job"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Connect(ctx, envID)).To(Succeed())
		second, err := svc.Register(ctx, envID, jobID, agent.Agent{Name: "b"})
		Expect(err).NotTo(HaveOccurred())
		Expect(second.Agent.ID).To(Equal(first.Agent.ID))

		env, err := ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(env.State).To(Equal(state.EnvBound))
		Expect(env.Version).To(Equal(state.First.Next()))
		Expect(env.AgentID).To(Equal(first.Agent.ID))

		it, err := table.Get(ctx, items.AgentKey(first.Agent.ID), true)
		Expect(err).NotTo(HaveOccurred())
		a, err := items.Decode[items.Agent](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Name).To(Equal("b"))
		Expect(a.Connected).To(BeTrue(), "a repeat registration keeps the connection")
		Expect(a.Version).To(Equal(state.First))

		_, err = svc.Heartbeat(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Disconnect(ctx, envID)).To(Succeed())
		Expect(svc.Disconnect(ctx, envID)).To(Succeed())
		Expect(svc.Stop(ctx, envID)).To(Succeed())
		Expect(svc.Ping(ctx, envID)).To(Succeed())
		env, err = ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(env.State).To(Equal(state.EnvDraining))

		it, err = table.Get(ctx, items.EnvironmentKey(envID), true)
		Expect(err).NotTo(HaveOccurred())
		e, err := items.Decode[items.Environment](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.HeartbeatAt).NotTo(BeEmpty())
	})

	It("refuses a registration computed from a stale environment", func(ctx SpecContext) {
		envID, _ := seed(ctx, state.EnvBooting, state.JobProvisioning)
		env, err := ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(ags.Transition(ctx, env, state.EnvFailed, nil)).To(Succeed())
		err = ags.Register(ctx, env, state.EnvBound, agent.Agent{ID: "a-" + envID, EnvID: envID})
		Expect(errors.Is(err, agent.ErrStale)).To(BeTrue(), "%v", err)
		_, err = table.Get(ctx, items.AgentKey("a-"+envID), true)
		Expect(err).To(MatchError(store.ErrNotFound))
	})

	It("refuses to rebind another environment's agent", func(ctx SpecContext) {
		envA, jobA := seed(ctx, state.EnvBooting, state.JobProvisioning)
		envB, _ := seed(ctx, state.EnvBooting, state.JobProvisioning)
		svc := &agent.Service{Store: ags, Tokens: fixedTokens{}}
		reg, err := svc.Register(ctx, envA, jobA, agent.Agent{})
		Expect(err).NotTo(HaveOccurred())
		env, err := ags.Env(ctx, envB)
		Expect(err).NotTo(HaveOccurred())
		err = ags.Register(ctx, env, state.EnvBound, agent.Agent{ID: reg.Agent.ID, EnvID: envB})
		Expect(errors.Is(err, agent.ErrStale)).To(BeTrue(), "%v", err)
	})

	It("terminates an environment with its receipt in one write, refusing a second receipt for the key and a stale read", Label(testsupport.Req(22), testsupport.Req(31)), func(ctx SpecContext) {
		envID, _ := seed(ctx, state.EnvBound, state.JobRunning)
		env, err := ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		receipt := func(id string) idempotency.Write {
			GinkgoHelper()
			w, err := store.Receipts{Table: table}.ReceiptWrite(idempotency.Key{Principal: "op", Procedure: "/terminate", RequestID: id}, [32]byte{}, []byte("draining"), time.Now().Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			return w
		}
		Expect(ags.Transition(ctx, env, state.EnvDraining, receipt("r1"))).To(Succeed())
		got, ok, err := store.Receipts{Table: table}.Lookup(ctx, idempotency.Key{Principal: "op", Procedure: "/terminate", RequestID: "r1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(got.Response).To(Equal([]byte("draining")))

		Expect(ags.Transition(ctx, env, state.EnvDraining, receipt("r2"))).To(MatchError(agent.ErrStale), "the environment moved")
		env, err = ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(ags.Unchanged(ctx, env, receipt("r1"))).To(MatchError(agent.ErrStale), "r1 has its receipt")
		Expect(ags.Unchanged(ctx, env, receipt("r2"))).To(Succeed())
		after, err := ags.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(after).To(Equal(env), "a receipt alone changes nothing")
	})

	It("lists environments that haven't ended, of one queue, with the times each has", Label(testsupport.Req(1)), func(ctx SpecContext) {
		queue := testkit.RunName("queue")
		at := time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)
		var live []string
		var ended string
		for i, s := range []state.EnvState{state.EnvRequested, state.EnvBound, state.EnvDraining, state.EnvTerminated} {
			id := testkit.RunName(fmt.Sprint("env", i))
			e := items.Environment{ID: id, JobID: "j" + id, QueueID: queue, State: s, Version: state.First, ReservedAt: items.Time(at), HeartbeatAt: items.Time(at.Add(time.Minute))}
			if !state.Env.Terminal(s) {
				e.LivePK, e.ReconciledAt = items.LivePK(id), items.Time(at)
				live = append(live, id)
			} else {
				e.EndedAt, ended = items.Time(at.Add(time.Hour)), id
			}
			it, err := items.Encode(e)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		other, _ := seed(ctx, state.EnvBound, state.JobRunning)
		Eventually(ctx, func(g Gomega) {
			envs, err := ags.Live(ctx, queue)
			g.Expect(err).NotTo(HaveOccurred())
			var ids []string
			for _, e := range envs {
				ids = append(ids, e.ID)
				g.Expect(e.QueueID).To(Equal(queue))
				g.Expect(e.CreatedAt).To(Equal(at))
				g.Expect(e.HeartbeatAt).To(Equal(at.Add(time.Minute)))
			}
			g.Expect(ids).To(ConsistOf(live))
			g.Expect(ids).NotTo(ContainElement(other))
		}).Should(Succeed())
		e, err := ags.Env(ctx, ended)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.EndedAt).To(Equal(at.Add(time.Hour)))
	})

	It("answers ErrNotFound for a missing environment, job or agent", func(ctx SpecContext) {
		_, err := ags.Env(ctx, "missing")
		Expect(err).To(MatchError(agent.ErrNotFound))
		_, err = ags.Job(ctx, "missing")
		Expect(err).To(MatchError(agent.ErrNotFound))
		Expect(ags.Connected(ctx, "missing", true, time.Now())).To(MatchError(agent.ErrNotFound))
		Expect(ags.Heartbeat(ctx, "missing", time.Now())).To(MatchError(agent.ErrNotFound))
	})
})

type fixedTokens struct{}

func (fixedTokens) IssueAgent(_ context.Context, envID string) (string, error) {
	return "bkaa_" + envID, nil
}
