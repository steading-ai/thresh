package agent_test

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// envs keeps environments in memory, recording the receipts each write
// commits; moved, when set, moves an environment under the next write.
type envs struct {
	agent.Store
	byID     map[string]agent.Env
	receipts []idempotency.Write
	moved    func(agent.Env) agent.Env
}

func (m *envs) Env(_ context.Context, id string) (agent.Env, error) {
	e, ok := m.byID[id]
	if !ok {
		return agent.Env{}, fmt.Errorf("environment %s: %w", id, agent.ErrNotFound)
	}
	return e, nil
}

// check moves env if moved says to, and fails with ErrStale when env
// isn't at its version.
func (m *envs) check(env agent.Env) error {
	if m.moved != nil {
		m.byID[env.ID] = m.moved(m.byID[env.ID])
		m.moved = nil
	}
	if m.byID[env.ID].Version != env.Version {
		return agent.ErrStale
	}
	return nil
}

func (m *envs) Transition(_ context.Context, env agent.Env, to state.EnvState, receipt idempotency.Write) error {
	if err := m.check(env); err != nil {
		return err
	}
	env.State, env.Version = to, env.Version.Next()
	m.byID[env.ID] = env
	m.receipts = append(m.receipts, receipt)
	return nil
}

func (m *envs) Unchanged(_ context.Context, env agent.Env, receipt idempotency.Write) error {
	if err := m.check(env); err != nil {
		return err
	}
	m.receipts = append(m.receipts, receipt)
	return nil
}

func (m *envs) Live(_ context.Context, queueID string) ([]agent.Env, error) {
	var out []agent.Env
	for _, e := range m.byID {
		if (queueID == "" || e.QueueID == queueID) && !state.Env.Terminal(e.State) {
			out = append(out, e)
		}
	}
	return out, nil
}

// receiptOf is a receipt callback that records the environment each
// receipt is for, and returns it as the receipt.
func receiptOf(got *[]agent.Env) func(agent.Env) (idempotency.Write, error) {
	return func(e agent.Env) (idempotency.Write, error) {
		*got = append(*got, e)
		return e.State, nil
	}
}

var _ = Describe("An operator's environments", Label(testsupport.Unit, testsupport.Req(1), testsupport.Req(31)), func() {
	var (
		m *envs
		s *agent.Service
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		m = &envs{byID: map[string]agent.Env{
			"01A": {ID: "01A", QueueID: "linux", State: state.EnvBound, Version: state.First},
			"01B": {ID: "01B", QueueID: "linux", State: state.EnvBooting, Version: state.First},
			"01C": {ID: "01C", QueueID: "mac", State: state.EnvRequested, Version: state.First},
			"01D": {ID: "01D", QueueID: "linux", State: state.EnvTerminated, Version: 9},
		}}
		s = &agent.Service{Store: m}
	})

	It("terminates a bound environment by draining it, committing the receipt for it draining with the transition", Label(testsupport.Req(22)), func(ctx SpecContext) {
		var got []agent.Env
		e, err := s.Terminate(ctx, "01A", receiptOf(&got))
		Expect(err).NotTo(HaveOccurred())
		Expect(e.State).To(Equal(state.EnvDraining))
		Expect(e.Version).To(Equal(state.First.Next()))
		Expect(got).To(Equal([]agent.Env{e}))
		Expect(m.byID["01A"]).To(Equal(e))
		Expect(m.receipts).To(Equal([]idempotency.Write{state.EnvDraining}))
	})

	It("answers an environment that has already ended as it is, committing its receipt with a check that it hasn't moved", func(ctx SpecContext) {
		var got []agent.Env
		e, err := s.Terminate(ctx, "01D", receiptOf(&got))
		Expect(err).NotTo(HaveOccurred())
		Expect(e).To(Equal(m.byID["01D"]))
		Expect(m.receipts).To(Equal([]idempotency.Write{state.EnvTerminated}))
	})

	It("reads the environment again when it moved, and answers and receipts it as it is then", func(ctx SpecContext) {
		m.moved = func(e agent.Env) agent.Env {
			e.State, e.Version = state.EnvDraining, e.Version.Next()
			return e
		}
		var got []agent.Env
		e, err := s.Terminate(ctx, "01A", receiptOf(&got))
		Expect(err).NotTo(HaveOccurred())
		Expect(e.State).To(Equal(state.EnvDraining))
		Expect(e.Version).To(Equal(state.First.Next()), "the drain another writer made, not a second")
		Expect(got).To(HaveLen(2), "one receipt for each read")
		Expect(m.receipts).To(Equal([]idempotency.Write{state.EnvDraining}))
	})

	It("answers ErrNotFound for an environment there is none of", func(ctx SpecContext) {
		_, err := s.Terminate(ctx, "missing", nil)
		Expect(err).To(MatchError(agent.ErrNotFound))
		_, err = s.Environment(ctx, "missing")
		Expect(err).To(MatchError(agent.ErrNotFound))
	})

	It("lists the environments that haven't ended, of one queue or all, newest first", func(ctx SpecContext) {
		ids := func(es []agent.Env) []string {
			var out []string
			for _, e := range es {
				out = append(out, e.ID)
			}
			return out
		}
		linux, err := s.Live(ctx, "linux")
		Expect(err).NotTo(HaveOccurred())
		Expect(ids(linux)).To(Equal([]string{"01B", "01A"}))
		all, err := s.Live(ctx, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(ids(all)).To(Equal([]string{"01C", "01B", "01A"}))
	})
})
