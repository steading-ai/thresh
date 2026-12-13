package recovery_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// calls records what the service asked of jobs and environments, in order.
type calls struct {
	log  []string
	envs map[string]provision.Env
}

func (c *calls) Lose(_ context.Context, jobID, envID string, e state.JobEvent) error {
	c.log = append(c.log, fmt.Sprintf("lose %s in %q by %s", jobID, envID, e))
	return nil
}

func (c *calls) Expire(_ context.Context, id string, e state.EnvEvent) error {
	c.log = append(c.log, fmt.Sprintf("expire %s by %s", id, e))
	return nil
}

func (c *calls) Env(_ context.Context, id string) (provision.Env, error) {
	e, ok := c.envs[id]
	if !ok {
		return provision.Env{}, fmt.Errorf("%s: %w", id, provision.ErrNotFound)
	}
	return e, nil
}

var _ = Describe("Recovering abandoned jobs and lost environments", Label(testsupport.Unit, testsupport.Req(21)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	var (
		c *calls
		s *recovery.Service
	)
	BeforeEach(func() {
		c = &calls{envs: map[string]provision.Env{
			"E": {ID: "E", JobID: "J"},
			"I": {ID: "I"},
		}}
		s = &recovery.Service{Jobs: c, Envs: c, Store: c}
	})

	It("loses a job accepted and never started, whatever holds it", func(ctx SpecContext) {
		Expect(s.AcceptedNotStarted(ctx, "J")).To(Succeed())
		Expect(c.log).To(Equal([]string{`lose J in "" by accepted_not_started`}))
	})

	It("loses the job of an environment whose agent stopped heartbeating, then drains the environment", func(ctx SpecContext) {
		Expect(s.HeartbeatLoss(ctx, "E")).To(Succeed())
		Expect(c.log).To(Equal([]string{`lose J in "E" by heartbeat_loss`, "expire E by heartbeat_loss"}))
	})

	It("drains an environment whose agent never acquired its job, leaving the job to the environment's end", func(ctx SpecContext) {
		Expect(s.AcquireWindow(ctx, "E")).To(Succeed())
		Expect(c.log).To(Equal([]string{"expire E by acquire_window"}))
	})

	It("records an environment's teardown grace", func(ctx SpecContext) {
		Expect(s.TeardownGrace(ctx, "E")).To(Succeed())
		Expect(c.log).To(Equal([]string{"expire E by teardown_grace"}))
	})

	It("loses the job of an environment that is gone", func(ctx SpecContext) {
		Expect(s.EnvGone(ctx, "E")).To(Succeed())
		Expect(c.log).To(Equal([]string{`lose J in "E" by lost`}))
	})

	It("does nothing for an environment that holds no job or doesn't exist", func(ctx SpecContext) {
		Expect(s.EnvGone(ctx, "I")).To(Succeed())
		Expect(s.EnvGone(ctx, "missing")).To(Succeed())
		Expect(s.HeartbeatLoss(ctx, "missing")).To(Succeed())
		Expect(c.log).To(BeEmpty())
	})
})

// guarded is an item in memory: its deadlines still due, and its next_due,
// zero when the due index doesn't list it.
type guarded struct {
	g    recovery.Guarded
	next time.Time
}

// sweeps holds guarded items in memory, listed by next_due as the due
// index lists them.
type sweeps struct {
	items []*guarded
}

func (s *sweeps) Overdue(_ context.Context, before time.Time, limit int) ([]recovery.Guarded, error) {
	var listed []*guarded
	for _, it := range s.items {
		if !it.next.IsZero() && !it.next.After(before) {
			listed = append(listed, it)
		}
	}
	sort.SliceStable(listed, func(i, j int) bool { return listed[i].next.Before(listed[j].next) })
	var out []recovery.Guarded
	for _, it := range listed[:min(limit, len(listed))] {
		out = append(out, it.g)
	}
	return out, nil
}

func (s *sweeps) Settle(_ context.Context, entity state.Entity, id string, keep func(recovery.Due) bool) error {
	for _, it := range s.items {
		if it.g.Entity != entity || it.g.ID != id {
			continue
		}
		it.next = time.Time{}
		for _, d := range it.g.Due {
			if keep(d) && (it.next.IsZero() || d.At.Before(it.next)) {
				it.next = d.At
			}
		}
	}
	return nil
}

// unreadable lists what its sweeps do, and reports an item it couldn't
// read beside them.
type unreadable struct{ *sweeps }

func (u *unreadable) Overdue(ctx context.Context, before time.Time, limit int) ([]recovery.Guarded, error) {
	out, _ := u.sweeps.Overdue(ctx, before, limit)
	return out, errors.New("QUEUE#q / QUEUE is in the due index but no deadline guards it")
}

// of is the item id in s.
func (s *sweeps) of(id string) *guarded {
	for _, it := range s.items {
		if it.g.ID == id {
			return it
		}
	}
	return nil
}

var _ = Describe("The reconciler's deadline sweep", Label(testsupport.Unit, testsupport.Req(21), testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	now := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	var (
		st    *sweeps
		fired []recovery.Due
		fail  map[string]bool
		sw    *recovery.Sweep
	)
	BeforeEach(func() {
		st = &sweeps{}
		fired, fail = nil, map[string]bool{}
		sw = &recovery.Sweep{
			Store: st,
			Fire: func(_ context.Context, d recovery.Due) error {
				fired = append(fired, d)
				if fail[d.Entity] {
					return errors.New("unavailable")
				}
				// The consequence ends the deadline.
				it := st.of(d.Entity)
				it.g.Due = slices.DeleteFunc(it.g.Due, func(o recovery.Due) bool { return o == d })
				return nil
			},
			Kinds:     map[state.TimerKind]bool{state.HeartbeatLossTimer: true, state.JobExpiryTimer: true},
			Tolerance: time.Minute,
			Now:       func() time.Time { return now },
		}
	})
	item := func(entity state.Entity, id string, next time.Time, due ...recovery.Due) {
		st.items = append(st.items, &guarded{g: recovery.Guarded{Entity: entity, ID: id, Due: due}, next: next})
	}

	It("fires every deadline due past the tolerance, of a kind with a consequence, at the epoch it holds, and moves next_due to the earliest still to come", func(ctx SpecContext) {
		overdue := recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 4, At: now.Add(-2 * time.Minute)}
		soon := recovery.Due{Kind: state.AcquireWindowTimer, Entity: "E1", Epoch: 1, At: now.Add(-30 * time.Second)}
		later := recovery.Due{Kind: state.EnvLifetimeTimer, Entity: "E1", Epoch: 1, At: now.Add(time.Hour)}
		item(state.EntityEnvironment, "E1", overdue.At, overdue, soon, later)
		expiry := recovery.Due{Kind: state.JobExpiryTimer, Entity: "J1", Epoch: 2, At: now.Add(-time.Hour)}
		timeout := recovery.Due{Kind: state.JobTimeoutTimer, Entity: "J1", Epoch: 1, At: now.Add(-time.Hour)}
		item(state.EntityJob, "J1", expiry.At, expiry, timeout)

		next, n, err := sw.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(n).To(Equal(2))
		Expect(fired).To(ConsistOf(overdue, expiry), "one within the tolerance, or of a kind with no consequence, is left to its timer")
		Expect(st.of("E1").next).To(Equal(soon.At), "the deadline within the tolerance is the earliest still to come")
		Expect(st.of("J1").next).To(BeZero(), "an overdue kind with no consequence is left out of next_due")
	})

	It("passes over an item whose next_due is within the tolerance, and settles one written with next_due at its write time", func(ctx SpecContext) {
		lifetime := recovery.Due{Kind: state.EnvLifetimeTimer, Entity: "E1", Epoch: 1, At: now.Add(time.Hour)}
		item(state.EntityEnvironment, "E1", now.Add(-2*time.Minute), lifetime)
		item(state.EntityEnvironment, "E2", now.Add(-30*time.Second), recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E2", Epoch: 1, At: now.Add(-30 * time.Second)})
		_, n, err := sw.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(1))
		Expect(fired).To(BeEmpty())
		Expect(st.of("E1").next).To(Equal(lifetime.At))
		Expect(st.of("E2").next).To(Equal(now.Add(-30*time.Second)), "left for its timer")
	})

	It("reaches every overdue item within passes of limit each, the earliest first", func(ctx SpecContext) {
		for i := range 5 {
			id := fmt.Sprintf("E%d", i)
			item(state.EntityEnvironment, id, now.Add(-time.Duration(10-i)*time.Minute), recovery.Due{Kind: state.HeartbeatLossTimer, Entity: id, Epoch: 1, At: now.Add(-time.Duration(10-i) * time.Minute)})
		}
		for range 3 {
			_, _, err := sw.Sweep(ctx, "", 2)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(fired).To(HaveLen(5))
		Expect(fired[0].Entity).To(Equal("E0"))
		_, n, err := sw.Sweep(ctx, "", 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(BeZero(), "nothing is left to list")
	})

	It("keeps in next_due an overdue deadline the pass fired at an epoch the item no longer holds, so the next pass fires it", func(ctx SpecContext) {
		at := now.Add(-time.Hour)
		lagging := recovery.Due{Kind: state.JobExpiryTimer, Entity: "J1", Epoch: 1, At: at}
		item(state.EntityJob, "J1", at, lagging)
		// The consequence finds the item at epoch 2, armed again at the
		// same due time, and changes nothing.
		sw.Fire = func(_ context.Context, d recovery.Due) error {
			fired = append(fired, d)
			st.of("J1").g.Due = []recovery.Due{{Kind: state.JobExpiryTimer, Entity: "J1", Epoch: 2, At: at}}
			return nil
		}
		_, _, err := sw.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(fired).To(HaveLen(1))
		Expect(st.of("J1").next).To(Equal(at), "the epoch-2 deadline is still to fire")
		_, _, err = sw.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(fired).To(ConsistOf(lagging, HaveField("Epoch", int64(2))))
	})

	It("goes on with the items it could read when the index lists one it can't", func(ctx SpecContext) {
		e1 := recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 1, At: now.Add(-time.Hour)}
		item(state.EntityEnvironment, "E1", e1.At, e1)
		sw.Store = &unreadable{st}
		_, n, err := sw.Sweep(ctx, "", 10)
		Expect(err).To(MatchError(ContainSubstring("no deadline guards it")))
		Expect(n).To(Equal(1))
		Expect(fired).To(ConsistOf(e1))
	})

	It("reports a consequence that failed and leaves its item unsettled, so the next pass tries it first", func(ctx SpecContext) {
		e1 := recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 1, At: now.Add(-time.Hour)}
		item(state.EntityEnvironment, "E1", e1.At, e1)
		item(state.EntityEnvironment, "E2", now.Add(-time.Hour), recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E2", Epoch: 1, At: now.Add(-time.Hour)})
		fail["E1"] = true
		_, _, err := sw.Sweep(ctx, "", 10)
		Expect(err).To(MatchError(ContainSubstring("heartbeat_loss of E1")))
		Expect(fired).To(HaveLen(2), "the rest are still tried")
		Expect(st.of("E1").next).To(Equal(e1.At))
		Expect(st.of("E2").next).To(BeZero())
	})
})
