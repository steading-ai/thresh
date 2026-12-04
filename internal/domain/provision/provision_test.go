package provision_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the provisioner", Label(testsupport.Unit), func() {
	var (
		ctx context.Context
		s   *store
		b   *backend
		p   *provision.Provisioner
	)

	setup := func(limit int) {
		ctx = context.Background()
		s, b = newStore(limit), newBackend()
		n := 0
		p = &provision.Provisioner{
			Store: s, Backend: b, Credentials: credentials{},
			NewID:    func() string { n++; return fmt.Sprintf("e%d", n) },
			Endpoint: "http://edge/v3", Lifetime: time.Hour,
		}
	}

	// launched reserves and launches job id, and returns its environment.
	launched := func(id string) provision.Env {
		GinkgoHelper()
		Expect(p.Reserve(ctx, id)).To(Succeed())
		envID := s.job(id).EnvID
		Expect(envID).NotTo(BeEmpty())
		Expect(p.Launch(ctx, envID)).To(Succeed())
		return s.env(envID)
	}

	Describe("reserving", Label(testsupport.Req(11), testsupport.Req(12), testsupport.Req(14)), func() {
		It("reserves an environment for a runnable job under the limit", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			j := s.job("j1")
			Expect(j.State).To(Equal(state.JobProvisioning))
			Expect(s.env(j.EnvID)).To(Equal(provision.Env{
				ID: j.EnvID, JobID: "j1", QueueID: "q", State: state.EnvRequested, Version: state.First,
				Holds: []capacity.Key{{Scope: capacity.ScopeGlobal}, {Scope: capacity.ScopeQueue, ID: "q"}},
			}), "a job with no pipeline holds the global and its queue's counters")
			Expect(s.used()).To(Equal(1))
		})

		It("leaves a job runnable, with no environment, once the limit is reached", func() {
			setup(1)
			s.addRunnable("j1")
			s.addRunnable("j2")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			Expect(p.Reserve(ctx, "j2")).To(Succeed())
			Expect(s.job("j2").State).To(Equal(state.JobRunnable))
			Expect(s.envs).To(HaveLen(1))
		})

		It("does nothing for a job that is no longer runnable", func() {
			setup(2)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			Expect(s.envs).To(HaveLen(1))
			Expect(s.used()).To(Equal(1))
		})

		It("fills a released slot with the queue's first runnable job, and only one", func() {
			setup(1)
			for _, id := range []string{"j1", "j2", "j3"} {
				s.addRunnable(id)
			}
			env := launched("j1")
			Expect(p.Reserve(ctx, "j2")).To(Succeed())
			Expect(s.job("j2").State).To(Equal(state.JobRunnable))

			s.endJob("j1", state.JobFinished)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.used()).To(BeZero())

			Expect(p.Fill(ctx, "q")).To(Succeed())
			Expect(p.Fill(ctx, "q")).To(Succeed())
			Expect(s.job("j2").State).To(Equal(state.JobProvisioning))
			Expect(s.job("j3").State).To(Equal(state.JobRunnable))
			Expect(s.used()).To(Equal(1))
		})

		It("fills a slot another queue released with a job the limit turned away", func() {
			setup(1)
			s.addRunnableIn("a1", "a")
			s.addRunnableIn("b1", "b")
			env := launched("a1")
			Expect(p.Reserve(ctx, "b1")).To(Succeed())
			Expect(s.job("b1").State).To(Equal(state.JobRunnable))

			s.endJob("a1", state.JobFinished)
			Expect(p.JobEnded(ctx, "a1")).To(Succeed())
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(p.Fill(ctx, "a")).To(Succeed())
			Expect(s.job("b1").State).To(Equal(state.JobProvisioning))
			Expect(p.Fill(ctx, "a")).To(Succeed())
			Expect(s.waiting).To(BeEmpty(), "queues found with nothing runnable are forgotten")
		})

		It("passes over a job whose pipeline's limit is reached for the queue's next job of another pipeline", func() {
			setup(10)
			s.addRunnableOf("a1", "q", "pa")
			s.addRunnableOf("b1", "q", "pb")
			s.full[capacity.Key{Scope: capacity.ScopePipeline, ID: "pa"}] = true
			Expect(p.Fill(ctx, "q")).To(Succeed())
			Expect(s.job("a1").State).To(Equal(state.JobRunnable))
			Expect(s.job("b1").State).To(Equal(state.JobProvisioning))
		})

		It("passes over a queue whose limit is reached for another queue the limit turned away", func() {
			setup(10)
			s.addRunnableIn("q1", "q")
			s.addRunnableIn("q2", "q")
			s.addRunnableIn("r1", "r")
			s.waiting["r"] = true
			s.full[capacity.Key{Scope: capacity.ScopeQueue, ID: "q"}] = true
			before := s.reserves
			Expect(p.Fill(ctx, "q")).To(Succeed())
			Expect(s.reserves-before).To(Equal(2), "one refusal ends the queue: its next job isn't tried")
			Expect(s.job("q2").State).To(Equal(state.JobRunnable))
			Expect(s.job("r1").State).To(Equal(state.JobProvisioning))
			Expect(s.waiting).To(HaveKey("q"), "the refused queue waits for its own slot")
		})

		It("stops at the limit rather than trying every candidate", func() {
			setup(1)
			for _, id := range []string{"j1", "j2", "j3", "j4"} {
				s.addRunnable(id)
			}
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			before := s.reserves
			Expect(p.Fill(ctx, "q")).To(Succeed())
			Expect(s.reserves - before).To(Equal(1))
		})
	})

	Describe("launching", Label(testsupport.Req(20)), func() {
		It("provisions a requested environment once, however often it is asked", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			Expect(p.Launch(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.provisions, env.ID)).To(Equal(1))
			Expect(s.env(env.ID).State).To(Equal(state.EnvProvisioning))
		})

		It("fails a call the backend refuses for now, leaving the environment requested", Label(testsupport.Req(19)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: time.Second, Reason: "rate limited"}
			var capacityErr *exec.CapacityError
			Expect(errors.As(p.Launch(ctx, envID), &capacityErr)).To(BeTrue())
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(s.used()).To(Equal(1))
		})

		It("fails an environment the backend refuses outright, releases its slot and returns its job to runnable", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Reason: "vCPU quota exhausted"}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvFailed))
			Expect(s.used()).To(BeZero())
			Expect(s.job("j1").State).To(Equal(state.JobRunnable))
		})
	})

	Describe("launching, when something else happens", Label(testsupport.Req(1), testsupport.Req(20)), func() {
		It("fails the call on an error that isn't a refusal, so the record is retried", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = errors.New("connection reset")
			Expect(p.Launch(ctx, envID)).To(MatchError("connection reset"))
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(s.used()).To(Equal(1))
		})

		It("drains a requested environment of a job that ended, provisions nothing, and ends it at teardown", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.endJob("j1", state.JobCanceled)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvDraining))
			Expect(s.used()).To(Equal(1), "Launch may be creating it")
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(p.Teardown(ctx, envID)).To(Succeed())
			Expect(b.count(b.terminates, envID)).To(BeZero(), "the backend has nothing to terminate")
			Expect(s.env(envID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})

		It("fails teardown when the backend can't say whether it has a drained environment, so the record is retried", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.endJob("j1", state.JobCanceled)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			b.describeErr = errors.New("throttled")
			Expect(p.Teardown(ctx, envID)).To(MatchError("throttled"))
			Expect(s.env(envID).State).To(Equal(state.EnvDraining))
			Expect(s.used()).To(Equal(1))
		})

		It("provisions nothing for an environment drained while its token was published, and ends it at teardown", Label(testsupport.Req(11)), func() {
			setup(1)
			p.Credentials = credentials{published: func(string) {
				s.endJob("j1", state.JobCanceled)
				Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			}}
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(s.used()).To(Equal(1))
			Expect(p.Teardown(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})

		It("keeps the slot of an environment drained while the backend created it until the backend reports it terminated", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.during = func() {
				s.endJob("j1", state.JobCanceled)
				Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.terminates, envID)).To(Equal(1))
			Expect(s.env(envID).State).To(Equal(state.EnvDraining))
			Expect(s.env(envID).Ref).To(Equal("ref-"+envID), "Launch records what the backend created")
			Expect(s.used()).To(Equal(1), "what the backend created still runs")

			b.describeErr = exec.ErrUnknown
			Expect(p.Teardown(ctx, envID)).To(Succeed())
			Expect(b.count(b.describes, envID)).To(BeZero(), "a recorded ref needs no Describe, which may lag")
			Expect(s.env(envID).State).To(Equal(state.EnvDraining), "the backend has it, so teardown waits for its event")
			Expect(p.Observe(ctx, exec.Event{EnvID: envID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})
	})

	Describe("observing the backend", Label(testsupport.Req(1), testsupport.Req(11)), func() {
		It("moves an environment the backend reports on before Launch recorded it", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(p.Reserve(ctx, "j1")).To(Succeed())
			envID := s.job("j1").EnvID
			Expect(p.Observe(ctx, exec.Event{EnvID: envID, Kind: exec.Launched})).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvBooting))
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
		})

		It("fails an environment that failed to launch and returns its job to runnable", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Failed, Reason: "boom"})).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvFailed))
			Expect(s.used()).To(BeZero())
			Expect(s.job("j1").State).To(Equal(state.JobRunnable))
		})

		It("keeps the slot of a finished job's environment until the backend reports it terminated", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			s.endJob("j1", state.JobFinished)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvDraining))
			Expect(s.used()).To(Equal(1), "a draining environment still holds its slot")

			Expect(p.Teardown(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.terminates, env.ID)).To(Equal(1))
			Expect(s.used()).To(Equal(1))

			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
			Expect(s.job("j1").State).To(Equal(state.JobFinished))

			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.used()).To(BeZero(), "a second terminated event releases nothing")
		})

		It("drains a finished job's environment that the backend moved between the read and the write", Label(testsupport.Req(20)), func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			s.endJob("j1", state.JobFinished)
			s.interfere = func(envs map[string]provision.Env) {
				e := envs[env.ID]
				e.State, e.Version = state.EnvBooting, e.Version.Next()
				envs[env.ID] = e
			}
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvDraining))
		})

		It("returns the job of an environment lost before acquire to runnable", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Lost, Reason: "spot reclaimed"})).To(Succeed())
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.job("j1").State).To(Equal(state.JobRunnable))
			Expect(s.used()).To(BeZero())
		})

		It("terminates an environment that failed after the backend accepted it", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			Expect(p.Reclaim(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.terminates, env.ID)).To(Equal(1))
		})

		It("drains an environment whose agent exited, and ends one terminated without draining", func() {
			setup(2)
			s.addRunnable("j1")
			s.addRunnable("j2")
			exited, gone := launched("j1"), launched("j2")
			Expect(p.Observe(ctx, exec.Event{EnvID: exited.ID, Kind: exec.Exited, Code: 1})).To(Succeed())
			Expect(s.env(exited.ID).State).To(Equal(state.EnvDraining))
			Expect(p.Observe(ctx, exec.Event{EnvID: gone.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.env(gone.ID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(Equal(1))
		})

		It("leaves an environment with no job ended alone", func() {
			setup(1)
			Expect(p.JobEnded(ctx, "missing")).To(MatchError(provision.ErrNotFound))
			Expect(p.Observe(ctx, exec.Event{EnvID: "missing", Kind: exec.Running})).To(Succeed())
		})
	})
})

// failingWithdraw is credentials whose Withdraw fails.
type failingWithdraw struct{ credentials }

func (failingWithdraw) Withdraw(context.Context, string) error {
	return errors.New("parameter store unreachable")
}

var _ = Describe("An environment's credentials", Label(testsupport.Unit, testsupport.Req(1), testsupport.Req(27), testsupport.Op("agent.register")), func() {
	var (
		c *calls
		p *provision.Provisioner
	)
	BeforeEach(func() {
		c = newCalls()
		creds := credentials{calls: c}
		p = &provision.Provisioner{Store: newStore(1), Backend: newBackend(), Credentials: creds, Tokens: creds}
	})

	It("withdraws the acquisition token once the agent registers, and revokes nothing", func(ctx SpecContext) {
		Expect(p.Registered(ctx, "e1")).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(BeEmpty())
	})

	It("withdraws the acquisition token and revokes every token once the environment is gone", func(ctx SpecContext) {
		Expect(p.Gone(ctx, "e1")).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
	})

	It("withdraws and revokes again when the environment ended while its token was being published", func(ctx SpecContext) {
		s := newStore(1)
		s.addRunnable("j1")
		b := newBackend()
		creds := credentials{calls: c}
		creds.published = func(envID string) {
			// The job was canceled meanwhile: the environment ended, and
			// Gone ran before the token existed.
			s.mu.Lock()
			e := s.envs[envID]
			e.State, e.Version = state.EnvFailed, e.Version.Next()
			s.envs[envID] = e
			s.mu.Unlock()
		}
		p := &provision.Provisioner{Store: s, Backend: b, Credentials: creds, Tokens: creds, NewID: func() string { return "e1" }, Lifetime: time.Hour}
		Expect(p.Reserve(ctx, "j1")).To(Succeed())
		Expect(p.Launch(ctx, "e1")).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
		Expect(b.count(b.provisions, "e1")).To(BeZero(), "nothing is created for an environment that ended")
	})

	It("still revokes when withdrawing fails, and reports the failure", func(ctx SpecContext) {
		p.Credentials = failingWithdraw{credentials{calls: c}}
		Expect(p.Gone(ctx, "e1")).To(MatchError(ContainSubstring("parameter store unreachable")))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
	})
})
