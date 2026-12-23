package items_test

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("reading an environment's spending reservation", Label(testsupport.Unit, testsupport.Req(18)), func() {
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	env := func(reservedAt string) items.Environment {
		return items.Environment{ID: "e1", State: state.EnvProvisioning, Version: state.First, ReservedAt: reservedAt}
	}
	// reads are the reads of an environment's view, each returning its
	// reservation's time.
	reads := map[string]func(context.Context, items.Environment) (time.Time, error){
		"ProvisionEnv": func(_ context.Context, e items.Environment) (time.Time, error) {
			v, err := items.ProvisionEnv(e)
			return v.Spend.At, err
		},
		"View": func(_ context.Context, e items.Environment) (time.Time, error) {
			v, err := items.View(e)
			if err != nil {
				return time.Time{}, err
			}
			return v.(provision.Env).Spend.At, nil
		},
		"Provisioning.Env": func(ctx context.Context, e items.Environment) (time.Time, error) {
			GinkgoHelper()
			it, err := items.Encode(e)
			Expect(err).NotTo(HaveOccurred())
			v, err := items.Provisioning{Table: store.New(holding{items: map[string]store.Item{e.Key().SK: it}}, "t")}.Env(ctx, "e1")
			return v.Spend.At, err
		},
	}

	for name, read := range reads {
		It("reports a malformed reserved_at from "+name+", naming the environment, rather than reading none", func(ctx SpecContext) {
			_, err := read(ctx, env("yesterday"))
			Expect(err).To(MatchError(And(ContainSubstring("environment e1: reserved_at"), ContainSubstring(`"yesterday"`))))
		})

		It("reads an environment's reserved_at from "+name+", or the zero time for none", func(ctx SpecContext) {
			Expect(read(ctx, env(items.Time(at)))).To(Equal(at))
			Expect(read(ctx, env(""))).To(BeZero())
		})
	}
})

var _ = Describe("reading whether an environment's agent registered", Label(testsupport.Unit, testsupport.Req(27), testsupport.Op("agent.register")), func() {
	It("reports an environment registered once its first registration recorded the agent, which Gone reads to skip a second withdrawal", func() {
		e := items.Environment{ID: "e1", State: state.EnvTerminated, Version: 5}
		v, err := items.View(e)
		Expect(err).NotTo(HaveOccurred())
		Expect(v.(provision.Env).Registered).To(BeFalse(), "ended before registering")
		e.AgentID = "a1"
		v, err = items.View(e)
		Expect(err).NotTo(HaveOccurred())
		Expect(v.(provision.Env).Registered).To(BeTrue())
	})
})

var _ = Describe("reading an environment's launch retry", Label(testsupport.Unit, testsupport.Req(19)), func() {
	It("reads its refusals, its launch retry and when its acquire window falls due from the deadline attributes the writers keep", func(ctx SpecContext) {
		at := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
		it, err := items.Encode(items.Environment{ID: "e1", State: state.EnvRequested, Version: 3, LaunchRefusals: 2})
		Expect(err).NotTo(HaveOccurred())
		it[state.LaunchRetryTimer.EpochAttribute()] = &types.AttributeValueMemberN{Value: "4"}
		it[state.LaunchRetryTimer.DueAttribute()] = &types.AttributeValueMemberS{Value: store.Due(at)}
		it[state.AcquireWindowTimer.DueAttribute()] = &types.AttributeValueMemberS{Value: store.Due(at.Add(time.Minute))}
		v, err := items.Provisioning{Table: store.New(holding{items: map[string]store.Item{"ENV": it}}, "t")}.Env(ctx, "e1")
		Expect(err).NotTo(HaveOccurred())
		Expect(v.Refusals).To(Equal(2))
		Expect(v.Retry).To(Equal(state.Deadline{Epoch: 4, Due: at}))
		Expect(v.AcquireBy).To(Equal(at.Add(time.Minute)))
	})

	It("reports a malformed launch retry due time, naming the environment", func() {
		_, err := items.ProvisionEnv(items.Environment{ID: "e1", State: state.EnvRequested, LaunchRetryDue: "soon"})
		Expect(err).To(MatchError(ContainSubstring("environment e1: deadline.launch_retry.due")))
	})
})
