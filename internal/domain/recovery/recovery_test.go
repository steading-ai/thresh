package recovery_test

import (
	"context"
	"errors"
	"fmt"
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

// sweeps holds live environments in memory, ordered by when the sweep
// last visited each.
type sweeps struct {
	lives   []recovery.Live
	visited map[string]time.Time
}

func (s *sweeps) Stalest(_ context.Context, limit int) ([]recovery.Live, error) {
	out := append([]recovery.Live(nil), s.lives...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if s.visited[out[j].EnvID].Before(s.visited[out[i].EnvID]) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out[:min(limit, len(out))], nil
}

func (s *sweeps) Reconciled(_ context.Context, envID string, at time.Time) error {
	s.visited[envID] = at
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
		st = &sweeps{visited: map[string]time.Time{}}
		fired, fail = nil, map[string]bool{}
		sw = &recovery.Sweep{
			Store: st,
			Fire: func(_ context.Context, d recovery.Due) error {
				fired = append(fired, d)
				if fail[d.Entity] {
					return errors.New("unavailable")
				}
				return nil
			},
			Kinds:     map[state.TimerKind]bool{state.HeartbeatLossTimer: true, state.AcceptedNotStartedTimer: true},
			Tolerance: time.Minute,
			Now:       func() time.Time { return now },
		}
	})

	It("fires every deadline due past the tolerance, of a kind with a consequence, at the epoch it holds", func(ctx SpecContext) {
		overdue := recovery.Due{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 4, At: now.Add(-2 * time.Minute)}
		job := recovery.Due{Kind: state.AcceptedNotStartedTimer, Entity: "J1", Epoch: 2, At: now.Add(-time.Hour)}
		st.lives = []recovery.Live{{EnvID: "E1", Due: []recovery.Due{
			overdue,
			job,
			{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 4, At: now.Add(-30 * time.Second)},
			{Kind: state.JobTimeoutTimer, Entity: "J1", Epoch: 1, At: now.Add(-time.Hour)},
		}}}
		next, n, err := sw.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(n).To(Equal(1))
		Expect(fired).To(Equal([]recovery.Due{overdue, job}), "one within the tolerance, or of a kind with no consequence, is left to its timer")
		Expect(st.visited).To(HaveKeyWithValue("E1", now))
	})

	It("reaches every live environment within passes of limit each, the least recently visited first", func(ctx SpecContext) {
		for i := range 5 {
			st.lives = append(st.lives, recovery.Live{EnvID: fmt.Sprintf("E%d", i)})
		}
		for pass := range 3 {
			now = now.Add(time.Duration(pass+1) * time.Minute)
			_, n, err := sw.Sweep(ctx, "", 2)
			Expect(err).NotTo(HaveOccurred())
			Expect(n).To(Equal(2))
		}
		Expect(st.visited).To(HaveLen(5))
	})

	It("reports a consequence that failed and leaves its environment unvisited, so the next pass tries it first", func(ctx SpecContext) {
		st.lives = []recovery.Live{
			{EnvID: "E1", Due: []recovery.Due{{Kind: state.HeartbeatLossTimer, Entity: "E1", Epoch: 1, At: now.Add(-time.Hour)}}},
			{EnvID: "E2", Due: []recovery.Due{{Kind: state.HeartbeatLossTimer, Entity: "E2", Epoch: 1, At: now.Add(-time.Hour)}}},
		}
		fail["E1"] = true
		_, _, err := sw.Sweep(ctx, "", 10)
		Expect(err).To(MatchError(ContainSubstring("heartbeat_loss of E1")))
		Expect(fired).To(HaveLen(2), "the rest are still tried")
		Expect(st.visited).NotTo(HaveKey("E1"))
		Expect(st.visited).To(HaveKey("E2"))
	})
})
