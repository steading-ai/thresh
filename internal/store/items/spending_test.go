package items_test

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Spending in the table", Label(testsupport.Integration, "spending", testsupport.Req(18)), func() {
	var table *store.Table

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := adapters.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-spending-items")
		_, err := adapters.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(adapters.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)
	})

	It("releases an environment that holds no spending reservation without touching a ledger", func(ctx SpecContext) {
		prov := items.Provisioning{Table: table}
		Expect(items.EnsureGlobalCapacity(ctx, table, 10)).To(Succeed())
		_, err := table.Update(ctx, items.GlobalCapacityKey, expression.Add(expression.Name("in_use"), expression.Value(1)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		// Its reservation counted it as activity too.
		Expect(itemstest.CountActivity(ctx, table, "env-old")).To(Succeed())
		it, err := items.Encode(items.Environment{
			ID: "env-old", JobID: "gone", State: state.EnvDraining, Version: 3, Holds: []string{"GLOBAL"}, LivePK: items.LivePK("env-old"),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())

		env, err := prov.Env(ctx, "env-old")
		Expect(err).NotTo(HaveOccurred())
		Expect(env.Spend).To(BeZero())
		Expect(prov.End(ctx, env, state.EnvTerminated)).To(Succeed())
		l, err := items.Spending{Table: table}.Ledger(ctx, spending.Month(time.Now()))
		Expect(err).NotTo(HaveOccurred())
		Expect(l).To(BeZero(), "no ledger was written")
	})

	It("refuses to reserve an environment with no spending reservation", func(ctx SpecContext) {
		prov := items.Provisioning{Table: table}
		Expect(items.EnsureGlobalCapacity(ctx, table, 10)).To(Succeed())
		err := prov.Reserve(ctx, provision.Job{ID: "j", State: state.JobRunnable, Version: state.First},
			provision.Env{ID: "e", JobID: "j", Holds: []capacity.Key{{Scope: capacity.ScopeGlobal}}}, 0)
		Expect(err).To(MatchError(ContainSubstring("no spending reservation")))
	})
})
