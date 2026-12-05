package integration_test

import (
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	domain "github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("spending reserved and released in the table", Label(testsupport.Integration, "spending", testsupport.Req(18)), func() {
	const dollar = 1_000_000

	var (
		table  *store.Table
		prov   items.Provisioning
		ledger items.Spending
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-spending")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)
		prov = items.Provisioning{Table: table}
		ledger = items.Spending{Table: table}
	})

	// runnable writes a runnable job in queue.
	runnable := func(ctx SpecContext, id, queue string) domain.Job {
		GinkgoHelper()
		j := items.Job{ID: id, BuildID: "b", StepID: "s", Attempt: 1, QueueID: queue, State: state.JobRunnable, Version: state.First}
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		return items.ProvisionJob(j)
	}

	// status reads month's ledger.
	status := func(ctx SpecContext, month string) spending.Ledger {
		GinkgoHelper()
		l, err := ledger.Ledger(ctx, month)
		Expect(err).NotTo(HaveOccurred())
		return l
	}

	It("stops a reservation past the limit, leaving its job runnable, and never ends running environments for spending", func(ctx SpecContext) {
		var err error

		By("pricing the queue at $1 an hour, expected to run an hour, with a limit of 2 environments' estimate")
		svc := &config.Service{Store: items.Config{Table: table}}
		limits, err := svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 10, SpendingMicros: new(int64(2 * dollar))}, nil)
		Expect(err).NotTo(HaveOccurred())
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
			HourlyPriceMicros: dollar, ExpectedMinutes: 60,
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		n := 0
		p := &domain.Provisioner{Store: prov, Prices: spending.Config{}, NewID: func() string { n++; return fmt.Sprintf("env-%d", n) }}

		jobs := make([]domain.Job, 3)
		for i := range jobs {
			jobs[i] = runnable(ctx, fmt.Sprintf("j%d", i), q.ID)
		}
		Expect(p.ReserveRound(ctx, jobs[0], 0)).To(Succeed())
		Expect(p.ReserveRound(ctx, jobs[1], 0)).To(Succeed())

		By("refusing the third reservation for spending, leaving its job runnable")
		err = p.ReserveRound(ctx, jobs[2], 0)
		var reached *capacity.LimitReached
		Expect(errors.As(err, &reached)).To(BeTrue(), "got %v", err)
		Expect(reached.Key).To(Equal(capacity.Key{Scope: capacity.ScopeSpending}))
		Expect(err).To(MatchError(domain.ErrLimit))
		third, err := prov.Job(ctx, jobs[2].ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(third.State).To(Equal(state.JobRunnable))
		Expect(third.EnvID).To(BeEmpty())

		st, err := spending.StatusAt(ctx, ledger, time.Now())
		Expect(err).NotTo(HaveOccurred())
		Expect(st.EstimateMicros).To(Equal(int64(2 * dollar)))
		Expect(st.LimitMicros).To(HaveValue(Equal(int64(2 * dollar))))
		Expect(st.Reservations).To(HaveLen(2))

		By("binding both environments, then lowering the limit below the estimate")
		envs := make([]domain.Env, 2)
		for i := range envs {
			env, err := prov.Env(ctx, fmt.Sprintf("env-%d", i+1))
			Expect(err).NotTo(HaveOccurred())
			Expect(env.Spend.EstimateMicros).To(Equal(int64(dollar)))
			for _, to := range []state.EnvState{state.EnvProvisioning, state.EnvBooting, state.EnvBound} {
				ref := ""
				if to == state.EnvProvisioning {
					ref = "ref-" + env.ID
				}
				Expect(prov.Transition(ctx, env, to, ref)).To(Succeed())
				env, err = prov.Env(ctx, env.ID)
				Expect(err).NotTo(HaveOccurred())
			}
			envs[i] = env
		}
		limits.SpendingMicros = new(int64(dollar / 2))
		_, err = svc.SetGlobalLimits(ctx, limits, nil)
		Expect(err).NotTo(HaveOccurred())
		for _, env := range envs {
			after, err := prov.Env(ctx, env.ID)
			Expect(err).NotTo(HaveOccurred())
			Expect(after.State).To(Equal(state.EnvBound), "spending never ends a running environment")
		}
		Expect(errors.As(p.ReserveRound(ctx, jobs[2], 0), &reached)).To(BeTrue())
		Expect(reached.Key.Scope).To(Equal(capacity.ScopeSpending))

		By("replacing an ended environment's estimate with its actual cost")
		Expect(prov.Transition(ctx, envs[0], state.EnvDraining, "")).To(Succeed())
		drained, err := prov.Env(ctx, envs[0].ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(prov.End(ctx, drained, state.EnvTerminated)).To(Succeed())
		st, err = spending.StatusAt(ctx, ledger, time.Now())
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Reservations).To(HaveLen(1))
		Expect(st.EstimateMicros).To(And(BeNumerically(">=", dollar), BeNumerically("<", dollar+dollar/60)),
			"the bound environment's dollar, and seconds of the ended one's")
		Expect(st.LimitMicros).To(HaveValue(Equal(int64(dollar / 2))))
	}, SpecTimeout(2*time.Minute))

	It("refuses every reservation at a limit of 0, even an unpriced queue's, and admits them once the limit is cleared", func(ctx SpecContext) {
		svc := &config.Service{Store: items.Config{Table: table}}
		limits, err := svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 10, SpendingMicros: new(int64(0))}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.GlobalLimits(ctx)).To(HaveField("SpendingMicros", HaveValue(BeZero())), "a limit of 0 is kept, not cleared")
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		p := &domain.Provisioner{Store: prov, Prices: spending.Config{}, NewID: func() string { return "env-free" }}

		j := runnable(ctx, "j-free", q.ID)
		var reached *capacity.LimitReached
		Expect(errors.As(p.ReserveRound(ctx, j, 0), &reached)).To(BeTrue())
		Expect(reached.Key.Scope).To(Equal(capacity.ScopeSpending))
		st, err := spending.StatusAt(ctx, ledger, time.Now())
		Expect(err).NotTo(HaveOccurred())
		Expect(st.LimitMicros).To(HaveValue(BeZero()))
		Expect(st.HeadroomMicros).To(BeZero())

		limits.SpendingMicros = nil
		_, err = svc.SetGlobalLimits(ctx, limits, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.ReserveRound(ctx, j, 0)).To(Succeed())
		st, err = spending.StatusAt(ctx, ledger, time.Now())
		Expect(err).NotTo(HaveOccurred())
		Expect(st.LimitMicros).To(BeNil())
	}, SpecTimeout(2*time.Minute))

	It("creates a later month's ledger with the organization's limit, and releases into the month of the reservation, once", func(ctx SpecContext) {
		december := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
		// The limit is set in November, so neither month the spec reserves
		// in has a ledger until a reservation creates it.
		november := time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)
		svc := &config.Service{Store: items.Config{Table: table, Now: func() time.Time { return november }}}
		_, err := svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 10, SpendingMicros: new(int64(5 * dollar))}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(status(ctx, "2026-12")).To(BeZero())
		january := december.Add(2 * time.Hour)

		By("reserving in December, a month whose ledger nothing created yet")
		prov.Now = func() time.Time { return december }
		j := runnable(ctx, "j-dec", "")
		env := domain.Env{
			ID: "env-dec", JobID: j.ID, State: state.EnvRequested, Version: state.First,
			Holds: capacity.Holds("", ""), Spend: spending.Reserve(december, 2*dollar, spending.Expectation{Default: time.Hour}),
		}
		Expect(prov.Reserve(ctx, j, env, 0)).To(Succeed())
		Expect(status(ctx, "2026-12")).To(HaveField("LimitMicros", HaveValue(Equal(int64(5*dollar)))), "created with the organization's limit")
		Expect(status(ctx, "2026-12").EstimateMicros).To(Equal(int64(2 * dollar)))

		By("ending it in January, after 90 minutes of billable life")
		Expect(prov.Transition(ctx, env, state.EnvProvisioning, "ref")).To(Succeed())
		env, err = prov.Env(ctx, env.ID)
		Expect(err).NotTo(HaveOccurred())
		prov.Now = func() time.Time { return december.Add(90 * time.Minute) }
		Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		Expect(status(ctx, "2026-12")).To(Equal(spending.Ledger{EstimateMicros: 3 * dollar, LimitMicros: new(int64(5 * dollar))}), "the reservation's month takes the actual cost")
		Expect(status(ctx, "2027-01").EstimateMicros).To(BeZero())

		By("replaying the release, which changes nothing")
		Expect(prov.End(ctx, env, state.EnvTerminated)).To(MatchError(domain.ErrStale))
		Expect(status(ctx, "2026-12").EstimateMicros).To(Equal(int64(3 * dollar)))

		By("reserving in January, whose ledger the first reservation creates")
		prov.Now = func() time.Time { return january }
		j = runnable(ctx, "j-jan", "")
		Expect(prov.Reserve(ctx, j, domain.Env{
			ID: "env-jan", JobID: j.ID, State: state.EnvRequested, Version: state.First,
			Holds: capacity.Holds("", ""), Spend: spending.Reserve(january, dollar, spending.Expectation{Default: time.Hour}),
		}, 0)).To(Succeed())
		Expect(status(ctx, "2027-01")).To(HaveField("LimitMicros", HaveValue(Equal(int64(5*dollar)))))
		Expect(status(ctx, "2027-01").EstimateMicros).To(Equal(int64(dollar)))
	}, SpecTimeout(2*time.Minute))
})
