package store_test

import (
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("The store against the emulator", Ordered, Label(testsupport.Integration, testsupport.Req(9)), func() {
	var table *store.Table

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-store")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
	})

	newJob := func(ctx SpecContext, version state.Version) items.Job {
		GinkgoHelper()
		job := items.Job{
			ID: testkit.RunName("job"), BuildID: "b1", StepID: "s1", Attempt: 1,
			State: state.JobRunnable, Version: version, PipelineID: "p1",
		}
		it, err := items.Encode(job)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		return job
	}

	read := func(ctx SpecContext, key store.Key) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, key, true)
		Expect(err).NotTo(HaveOccurred())
		job, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return job
	}

	It("refuses a stale write and leaves the item unchanged", func(ctx SpecContext) {
		job := newJob(ctx, 3)
		_, err := table.Transition(ctx, job.Key(), 2, func(m *store.Mutation) { m.Update = setState("provisioning") })
		Expect(err).To(Equal(store.ErrStale{Current: 3}))
		Expect(read(ctx, job.Key())).To(Equal(job))
	})

	It("lets exactly one of 50 concurrent transitions from one version succeed", func(ctx SpecContext) {
		job := newJob(ctx, 1)
		var wg sync.WaitGroup
		errs := make([]error, 50)
		for i := range errs {
			wg.Go(func() {
				defer GinkgoRecover()
				_, errs[i] = table.Transition(ctx, job.Key(), 1, func(m *store.Mutation) { m.Update = setState("provisioning") })
			})
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			if err == nil {
				won++
				continue
			}
			Expect(err).To(Equal(store.ErrStale{Current: 2}))
		}
		Expect(won).To(Equal(1))
		Expect(read(ctx, job.Key()).Version).To(Equal(state.Version(2)))
	})

	It("applies a transition whose condition holds, and refuses one whose condition fails", func(ctx SpecContext) {
		job := newJob(ctx, 1)
		fromRunnable := func(m *store.Mutation) {
			m.Update = setState("provisioning")
			m.Condition = expression.Name("state").Equal(expression.Value("runnable"))
		}
		it, err := table.Transition(ctx, job.Key(), 1, fromRunnable)
		Expect(err).NotTo(HaveOccurred())
		after, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(after.State).To(Equal(state.JobProvisioning))
		Expect(after.Version).To(Equal(state.Version(2)))

		_, err = table.Transition(ctx, job.Key(), 2, fromRunnable)
		var cond *store.ConditionError
		Expect(err).To(BeAssignableToTypeOf(cond))
		Expect(read(ctx, job.Key()).Version).To(Equal(state.Version(2)))

		_, err = table.Transition(ctx, items.JobKey("missing"), 1, nil)
		Expect(err).To(MatchError(store.ErrNotFound))
		Expect(table.Create(ctx, mustEncode(job))).To(MatchError(store.ErrExists))
	})

	It("writes a transaction whole, or names the action that cancelled it and writes nothing", func(ctx SpecContext) {
		job := newJob(ctx, 1)
		env := items.Environment{ID: testkit.RunName("env"), JobID: job.ID, State: state.EnvRequested, Version: 1}
		reserve := func(from state.Version) *store.Tx {
			return (&store.Tx{}).
				Put(mustEncode(env), expression.AttributeNotExists(expression.Name("pk"))).
				Update(job.Key(),
					setState("provisioning").Set(expression.Name("env_id"), expression.Value(env.ID)).
						Set(expression.Name("version"), expression.Value(from.Next())),
					expression.Name("version").Equal(expression.Value(from)))
		}

		err := table.Write(ctx, reserve(7))
		var txErr *store.TxError
		Expect(err).To(BeAssignableToTypeOf(txErr))
		txErr = err.(*store.TxError)
		Expect(txErr.Index).To(Equal(1))
		Expect(txErr.Key).To(Equal(job.Key()))
		Expect(txErr.Code).To(Equal("ConditionalCheckFailed"))
		_, err = table.Get(ctx, env.Key(), true)
		Expect(err).To(MatchError(store.ErrNotFound))

		Expect(table.Write(ctx, reserve(1))).To(Succeed())
		after := read(ctx, job.Key())
		Expect(after.EnvID).To(Equal(env.ID))
		Expect(after.Version).To(Equal(state.Version(2)))
		_, err = table.Get(ctx, env.Key(), true)
		Expect(err).NotTo(HaveOccurred())
	})
})

func mustEncode(v items.Keyed) store.Item {
	GinkgoHelper()
	it, err := items.Encode(v)
	Expect(err).NotTo(HaveOccurred())
	return it
}
