package provision_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gstruct"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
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
			Store: s, Backend: b, Credentials: credentials{}, Tokens: credentials{},
			NewID:    func() string { n++; return fmt.Sprintf("e%d", n) },
			Endpoint: "http://edge/v3", Lifetime: time.Hour,
		}
	}

	// reserve reserves an environment for job id, as a scheduling pass
	// does, if it is runnable, and treats a job that moved or a reached
	// limit as done.
	var round uint64
	reserve := func(id string) error {
		j, err := s.Job(ctx, id)
		if err != nil {
			return err
		}
		if j.State != state.JobRunnable {
			return nil
		}
		round++
		err = p.ReserveRound(ctx, j, round)
		if errors.Is(err, provision.ErrStale) || errors.Is(err, provision.ErrLimit) {
			return nil
		}
		return err
	}

	// launched reserves and launches job id, and returns its environment.
	launched := func(id string) provision.Env {
		GinkgoHelper()
		Expect(reserve(id)).To(Succeed())
		envID := s.job(id).EnvID
		Expect(envID).NotTo(BeEmpty())
		Expect(p.Launch(ctx, envID)).To(Succeed())
		return s.env(envID)
	}

	Describe("reserving", Label(testsupport.Req(11), testsupport.Req(12), testsupport.Req(14)), func() {
		It("prices the environment at its queue's hourly price for the queue's expected duration", Label(testsupport.Req(18)), func() {
			setup(1)
			now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
			p.Now, p.Prices = func() time.Time { return now }, spending.Config{}
			s.addRunnable("j1")
			q := s.queues["q"]
			q.Template.HourlyPriceMicros, q.Template.ExpectedMinutes = 2_000_000, 30
			s.queues["q"] = q
			Expect(reserve("j1")).To(Succeed())
			Expect(s.env(s.job("j1").EnvID).Spend).To(Equal(spending.Reservation{Month: "2026-12", EstimateMicros: 1_000_000, HourlyMicros: 2_000_000, At: now}))
		})

		It("reserves an environment for a runnable job under the limit", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			j := s.job("j1")
			Expect(j.State).To(Equal(state.JobProvisioning))
			env := s.env(j.EnvID)
			Expect(env.Spend.EstimateMicros).To(BeZero(), "a provisioner with no price table prices nothing")
			Expect(env.Spend.Month).NotTo(BeEmpty())
			env.Spend = spending.Reservation{}
			Expect(env).To(Equal(provision.Env{
				ID: j.EnvID, JobID: "j1", QueueID: "q", State: state.EnvRequested, Version: state.First,
				Holds: []capacity.Key{{Scope: capacity.ScopeGlobal}, {Scope: capacity.ScopeQueue, ID: "q"}},
			}), "a job with no pipeline holds the global and its queue's counters")
			Expect(s.used()).To(Equal(1))
		})

		It("leaves a job runnable, with no environment, once the limit is reached", func() {
			setup(1)
			s.addRunnable("j1")
			s.addRunnable("j2")
			Expect(reserve("j1")).To(Succeed())
			Expect(reserve("j2")).To(Succeed())
			Expect(s.job("j2").State).To(Equal(state.JobRunnable))
			Expect(s.envs).To(HaveLen(1))
		})

		It("does nothing for a job that is no longer runnable", func() {
			setup(2)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			Expect(reserve("j1")).To(Succeed())
			Expect(s.envs).To(HaveLen(1))
			Expect(s.used()).To(Equal(1))
		})

		It("returns a runnable job whose queue no longer exists to waiting, unplaced, reserving nothing", Label(testsupport.Req(11)), func() {
			setup(2)
			s.addRunnableIn("j1", "gone")
			delete(s.queues, "gone")
			err := p.ReserveRound(ctx, s.job("j1"), 1)
			Expect(err).To(MatchError(provision.ErrQueueGone))
			Expect(err).To(MatchError(provision.ErrStale), "a scheduling pass passes over it")
			Expect(s.reserves).To(BeZero())
			Expect(s.envs).To(BeEmpty())
			Expect(s.used()).To(BeZero())
			j := s.job("j1")
			Expect(j.State).To(Equal(state.JobWaiting))
			Expect(j.Unplaced).To(BeTrue())
			Expect(s.order).To(BeEmpty())
			Expect(p.ReserveRound(ctx, j, 1)).To(MatchError(provision.ErrStale), "a waiting job isn't reserved again")
			Expect(s.envs).To(BeEmpty())
		})

		It("records the queue of a job the limit turned away as waiting", func() {
			setup(1)
			s.addRunnableIn("a1", "a")
			s.addRunnableIn("b1", "b")
			Expect(reserve("a1")).To(Succeed())
			Expect(p.ReserveRound(ctx, s.job("b1"), 2)).To(MatchError(provision.ErrLimit))
			Expect(s.waiting).To(HaveKey("b"))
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

		It("provisions from the queue's template, with its tags as the agent's", Label(testsupport.Req(4)), func() {
			setup(1)
			s.addRunnableIn("j1", "q1")
			q := s.queues["q1"]
			q.Key = "builders"
			q.Template.Tags = map[string]string{"os": "linux"}
			s.queues["q1"] = q
			env := launched("j1")
			spec := b.specs[env.ID]
			Expect(spec.Template).To(Equal(exec.Template{Image: "image-q1", Resources: exec.Resources{MilliCPU: 1000, MemoryMiB: 1024, DiskMiB: 2048, Arch: "arm64"}}))
			Expect(spec.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_TAGS", "os=linux"))
			Expect(spec.Queue).To(Equal("builders"))
			Expect(spec).To(gstruct.MatchFields(gstruct.IgnoreExtras, gstruct.Fields{
				"ID": Equal(env.ID), "JobID": Equal("j1"), "Endpoint": Equal("http://edge/v3"),
				"BootstrapCredential": Equal("/thresh/env/" + env.ID + "/acquisition-token"), "Deadline": Not(BeZero()),
			}))
		})

		It("fails an environment whose queue no longer exists, releases its slot and returns its job to waiting, unplaced, so it isn't reserved again", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnableIn("j1", "gone")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			delete(s.queues, "gone")
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(s.env(envID).State).To(Equal(state.EnvFailed))
			Expect(s.used()).To(BeZero())
			j := s.job("j1")
			Expect(j.State).To(Equal(state.JobWaiting))
			Expect(j.Unplaced).To(BeTrue())
			Expect(j.QueueID).To(BeEmpty())
			Expect(s.unplaced).To(HaveKeyWithValue("j1", "queue gone no longer exists"))
			Expect(s.order).To(BeEmpty(), "nothing is left to reserve")

			Expect(p.ReserveRound(ctx, j, 1)).To(MatchError(provision.ErrStale), "a waiting job isn't reserved again")
			Expect(s.envs).To(HaveLen(1))
		})

		It("leaves a job that moved before Launch could unplace it", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnableIn("j1", "gone")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			delete(s.queues, "gone")
			s.jobMoved = 1
			Expect(p.Launch(ctx, envID)).To(MatchError(provision.ErrJobMoved), "End's own error, for the record to be redelivered")
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.job("j1").State).To(Equal(state.JobWaiting))
		})

		It("finishes a call the backend refuses for now, leaving the environment requested, its queue backing off until the refusal's RetryAfter, jittered, and its launch retry armed then", Label(testsupport.Req(19), testsupport.Req(20)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			p.Now = func() time.Time { return now }
			var jittered []time.Duration
			p.Jitter = func(d time.Duration) time.Duration { jittered = append(jittered, d); return 2 * time.Second }
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "rate limited"}
			Expect(p.Launch(ctx, envID)).To(Succeed(), "the record is done: the launch retry, not the stream, tries again")
			env := s.env(envID)
			Expect(env.State).To(Equal(state.EnvRequested))
			Expect(s.used()).To(Equal(1), "it keeps its slot")
			Expect(jittered).To(Equal([]time.Duration{30 * time.Second}))
			Expect(s.backoff).To(Equal(map[string]time.Time{"q": now.Add(32 * time.Second)}))
			Expect(env.Retry).To(Equal(state.Deadline{Epoch: 1, Due: now.Add(32 * time.Second)}), "retried when its queue's backoff ends")
			Expect(env.Refusals).To(Equal(1))

			now = now.Add(10 * time.Second)
			Expect(p.RetryLaunch(ctx, envID, env.Retry.Epoch)).To(Succeed())
			Expect(p.Launch(ctx, envID)).To(Succeed(), "the retry, refused again while the queue still backs off")
			Expect(s.backoffWrites).To(Equal(1), "the backoff already in force holds")
			Expect(s.backoff["q"]).To(Equal(now.Add(22 * time.Second)))
			Expect(s.env(envID).Retry).To(Equal(state.Deadline{Epoch: 3, Due: now.Add(32 * time.Second)}))
			Expect(s.env(envID).Refusals).To(Equal(2))
		})

		It("leaves an environment whose launch retry is armed to the retry, however often the record that launched it is delivered again", Label(testsupport.Req(19), testsupport.Req(20)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "no Spot capacity"}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			armed := s.env(envID)
			b.err = nil
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(Equal(1), "the backend isn't asked before the retry is due")
			Expect(s.env(envID)).To(Equal(armed), "neither counted again nor armed again")
		})

		It("records no backoff for a refusal that names no time to wait, and retries it a moment later", Label(testsupport.Req(19)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			p.Now = func() time.Time { return now }
			p.Jitter = func(time.Duration) time.Duration { return 0 }
			b.err = &exec.CapacityError{Retryable: true, Reason: "rate limited"}
			Expect(p.Launch(ctx, s.job("j1").EnvID)).To(Succeed())
			Expect(s.backoffWrites).To(BeZero())
			Expect(s.env(s.job("j1").EnvID).Retry.Due).To(Equal(now.Add(provision.MinRetry)))
		})

		It("launches again when its launch retry fires, and the backend now accepting it moves it on", Label(testsupport.Req(19), testsupport.Req(21)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "no Spot capacity"}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			refused := s.env(envID)

			Expect(p.RetryLaunch(ctx, envID, refused.Retry.Epoch)).To(Succeed())
			fired := s.env(envID)
			Expect(fired.State).To(Equal(state.EnvRequested))
			Expect(fired.Retry.Due).To(BeZero())
			Expect(fired.Retry.Epoch).To(BeNumerically(">", refused.Retry.Epoch), "a second delivery of the timer finds it moved on")
			Expect(provision.Relaunched(refused, fired)).To(BeTrue(), "the reactor launches it again on this change")
			Expect(b.count(b.provisions, envID)).To(Equal(1), "firing reaches no backend")

			b.err = nil
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(Equal(2))
			Expect(b.specs[envID].Attempt).To(Equal(1), "keyed apart from the refused attempt")
			Expect(s.env(envID).State).To(Equal(state.EnvProvisioning))
			Expect(s.job("j1").State).To(Equal(state.JobProvisioning))
		})

		It("does nothing when a launch retry fires at an epoch that moved on, or for an environment no longer requested", Label(testsupport.Req(20), testsupport.Req(21)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "no Spot capacity"}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			first := s.env(envID).Retry.Epoch
			Expect(p.RetryLaunch(ctx, envID, first)).To(Succeed())
			Expect(p.Launch(ctx, envID)).To(Succeed())
			armed := s.env(envID)

			Expect(p.RetryLaunch(ctx, envID, first)).To(Succeed())
			Expect(s.env(envID)).To(Equal(armed), "the earlier retry's timer is stale")
			Expect(p.RetryLaunch(ctx, "gone", 1)).To(Succeed())

			Expect(p.RetryLaunch(ctx, envID, armed.Retry.Epoch)).To(Succeed())
			fired := s.env(envID)
			Expect(p.RetryLaunch(ctx, envID, armed.Retry.Epoch)).To(Succeed())
			Expect(s.env(envID)).To(Equal(fired), "a timer delivered twice fires once")

			Expect(p.Launch(ctx, envID)).To(Succeed())
			armed = s.env(envID)
			s.endJob(state.JobCanceled)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			drained := s.env(envID)
			Expect(drained.State).To(Equal(state.EnvDraining))
			Expect(p.RetryLaunch(ctx, envID, armed.Retry.Epoch)).To(Succeed())
			Expect(s.env(envID)).To(Equal(drained))
		})

		It("fails an environment once its next launch retry would fall at or after its acquire window, releasing its slot and returning its job to runnable, logging each refusal", Label(testsupport.Req(11), testsupport.Req(19)), func() {
			setup(1)
			var logged bytes.Buffer
			p.Log = slog.New(slog.NewJSONHandler(&logged, nil))
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			p.Now = func() time.Time { return now }
			p.Jitter = func(time.Duration) time.Duration { return 2 * time.Second }
			env := s.envs[envID]
			env.AcquireBy = now.Add(40 * time.Second)
			s.envs[envID] = env
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "MaxSpotInstanceCountExceeded"}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvRequested), "a retry 32 seconds away comes before the window")
			Expect(logged.String()).To(SatisfyAll(
				ContainSubstring(`"msg":"launch refused; retrying"`), ContainSubstring(`"env_id":"`+envID+`"`),
				ContainSubstring(`"refusals":1`), ContainSubstring(`"reason":"MaxSpotInstanceCountExceeded"`), ContainSubstring(`"retry_at":"2026-01-01T00:00:32Z"`)))

			now = now.Add(10 * time.Second)
			Expect(p.RetryLaunch(ctx, envID, s.env(envID).Retry.Epoch)).To(Succeed())
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvFailed), "a retry at 42 seconds would come after the window")
			Expect(logged.String()).To(ContainSubstring(`"msg":"launch refused; failing the environment as capacity exhausted, its job runnable again"`))
			Expect(s.used()).To(BeZero())
			Expect(s.job("j1").State).To(Equal(state.JobRunnable))
		})

		It("fails an environment with no acquire window at its MaxRefusals-th refusal", Label(testsupport.Req(11), testsupport.Req(19)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: time.Second, Reason: "rate limited"}
			for range provision.MaxRefusals - 1 {
				Expect(p.Launch(ctx, envID)).To(Succeed())
				Expect(p.RetryLaunch(ctx, envID, s.env(envID).Retry.Epoch)).To(Succeed())
			}
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvFailed))
			Expect(s.job("j1").State).To(Equal(state.JobRunnable))
		})

		It("leaves an environment another writer moved while the backend refused it", Label(testsupport.Req(20)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Retryable: true, RetryAfter: 30 * time.Second, Reason: "rate limited"}
			b.during = func() {
				s.endJob(state.JobCanceled)
				Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			env := s.env(envID)
			Expect(env.State).To(Equal(state.EnvDraining))
			Expect(env.Retry.Due).To(BeZero())
			Expect(env.Refusals).To(BeZero())
		})

		It("fails an environment the backend refuses outright, releases its slot and returns its job to runnable", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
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
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = errors.New("connection reset")
			Expect(p.Launch(ctx, envID)).To(MatchError("connection reset"))
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(s.used()).To(Equal(1))
		})

		It("drains a requested environment of a job that ended, provisions nothing, and ends it at teardown", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.endJob(state.JobCanceled)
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

		It("provisions nothing for a job that ended before its job's end drained the environment, which JobEnded then ends", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.endJob(state.JobCanceled)
			Expect(p.Launch(ctx, envID)).To(Succeed(), "the environment's record, delivered before the job's")
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(p.Teardown(ctx, envID)).To(Succeed())
			Expect(b.count(b.terminates, envID)).To(BeZero(), "the backend has nothing to terminate")
			Expect(s.env(envID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})

		DescribeTable("provisions nothing for a job whose build is", Label(testsupport.Req(11)), func(b0 state.BuildState) {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			j := s.jobs["j1"]
			j.BuildID = "b1"
			s.jobs["j1"] = j
			s.builds["b1"] = b0
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(s.env(envID).State).To(Equal(state.EnvRequested), "for the job's cancellation to drain")
		},
			Entry(nil, state.BuildCanceling),
			Entry(nil, state.BuildCanceled),
			Entry(nil, state.BuildSkipped),
			Entry(nil, state.BuildFailed),
		)

		It("provisions a job whose build is running", func() {
			setup(1)
			s.addRunnable("j1")
			j := s.jobs["j1"]
			j.BuildID = "b1"
			s.jobs["j1"] = j
			s.builds["b1"] = state.BuildRunning
			env := launched("j1")
			Expect(b.count(b.provisions, env.ID)).To(Equal(1))
		})

		It("fails teardown when the backend can't say whether it has a drained environment, so the record is retried", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.endJob(state.JobCanceled)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			b.describeErr = errors.New("throttled")
			Expect(p.Teardown(ctx, envID)).To(MatchError("throttled"))
			Expect(s.env(envID).State).To(Equal(state.EnvDraining))
			Expect(s.used()).To(Equal(1))
		})

		It("provisions nothing for an environment drained while its token was published, and ends it at teardown", Label(testsupport.Req(11)), func() {
			setup(1)
			p.Credentials = credentials{published: func(string) {
				s.endJob(state.JobCanceled)
				Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			}}
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(b.count(b.provisions, envID)).To(BeZero())
			Expect(s.used()).To(Equal(1))
			Expect(p.Teardown(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})

		It("leaves bound an environment whose agent registered before its acceptance was recorded, recording the backend's ref", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.interfere = func(envs map[string]provision.Env) {
				e := envs[envID]
				e.State, e.Version = state.EnvBound, e.Version.Next()
				envs[envID] = e
			}
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID)).To(And(HaveField("State", state.EnvBound), HaveField("Ref", "ref-"+envID)))
			Expect(b.count(b.terminates, envID)).To(BeZero())
			Expect(s.used()).To(Equal(1))
		})

		It("records the backend's ref when a retried launch finds the environment bound, without provisioning or publishing again", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			s.transitionErr = errors.New("throttled")
			Expect(p.Launch(ctx, envID)).To(MatchError("throttled"))
			s.interfere = nil
			s.mu.Lock()
			e := s.envs[envID]
			e.State, e.Version = state.EnvBound, e.Version.Next()
			s.envs[envID] = e
			s.mu.Unlock()

			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID)).To(And(HaveField("State", state.EnvBound), HaveField("Ref", "ref-"+envID)))
			Expect(b.count(b.provisions, envID)).To(Equal(1))
		})

		It("keeps the slot of an environment drained while the backend created it until the backend reports it terminated", Label(testsupport.Req(11)), func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.during = func() {
				s.endJob(state.JobCanceled)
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

	Describe("expiring an environment's deadlines", Label(testsupport.Req(21), testsupport.Req(1)), func() {
		It("drains an environment whose acquire window passed, and leaves one the deadline no longer applies to", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			Expect(p.Expire(ctx, env.ID, state.EnvAcquireWindow)).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvDraining))
			v := s.env(env.ID).Version
			Expect(p.Expire(ctx, env.ID, state.EnvAcquireWindow)).To(Succeed(), "a redelivered deadline")
			Expect(p.Expire(ctx, env.ID, state.EnvHeartbeatLoss)).To(Succeed(), "a deadline of a state it left")
			Expect(s.env(env.ID).Version).To(Equal(v))
			Expect(p.Expire(ctx, "missing", state.EnvAcquireWindow)).To(Succeed())
		})

		It("terminates a draining environment at its teardown grace, and ends it once the backend no longer knows it", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			s.endJob(state.JobFinished)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			Expect(p.TerminateDraining(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.terminates, env.ID)).To(Equal(1))
			Expect(s.env(env.ID).State).To(Equal(state.EnvDraining), "the backend still describes it, so its event is awaited")
			Expect(s.used()).To(Equal(1))

			b.describeErr = exec.ErrUnknown
			Expect(p.TerminateDraining(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.terminates, env.ID)).To(Equal(2), "terminating again is harmless")
			Expect(s.env(env.ID).State).To(Equal(state.EnvTerminated), "its terminated event was lost")
			Expect(s.used()).To(BeZero())
			Expect(p.TerminateDraining(ctx, env.ID)).To(Succeed())
			Expect(b.count(b.terminates, env.ID)).To(Equal(2), "an ended environment is left alone")
		})

		It("ends an environment whose job moved while its end was written, by reading the job again", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			s.endJob(state.JobFinished)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			s.jobMoved = 2
			Expect(p.Observe(ctx, exec.Event{EnvID: env.ID, Kind: exec.Terminated})).To(Succeed())
			Expect(s.env(env.ID).State).To(Equal(state.EnvTerminated))
			Expect(s.used()).To(BeZero())
		})

		It("fails, rather than treating it as done, an end refused because its job moved where a repeat is ignored", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
			envID := s.job("j1").EnvID
			b.err = &exec.CapacityError{Reason: "vCPU quota exhausted"}
			s.jobMoved = 1
			Expect(p.Launch(ctx, envID)).To(MatchError(provision.ErrJobMoved), "the record is delivered again")
			Expect(s.env(envID).State).To(Equal(state.EnvRequested))
			Expect(p.Launch(ctx, envID)).To(Succeed())
			Expect(s.env(envID).State).To(Equal(state.EnvFailed))
		})

		It("fails teardown grace when the backend can't say whether it has the environment, so the deadline is retried", func() {
			setup(1)
			s.addRunnable("j1")
			env := launched("j1")
			s.endJob(state.JobFinished)
			Expect(p.JobEnded(ctx, "j1")).To(Succeed())
			b.describeErr = errors.New("throttled")
			Expect(p.TerminateDraining(ctx, env.ID)).To(MatchError("throttled"))
			Expect(s.env(env.ID).State).To(Equal(state.EnvDraining))
		})
	})

	Describe("observing the backend", Label(testsupport.Req(1), testsupport.Req(11)), func() {
		It("moves an environment the backend reports on before Launch recorded it", func() {
			setup(1)
			s.addRunnable("j1")
			Expect(reserve("j1")).To(Succeed())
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
			s.endJob(state.JobFinished)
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
			s.endJob(state.JobFinished)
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

// throttledWithdraw is credentials whose Withdraw the parameter store
// throttles.
type throttledWithdraw struct{ credentials }

func (t throttledWithdraw) Withdraw(ctx context.Context, envID string) error {
	_ = t.credentials.Withdraw(ctx, envID)
	return fmt.Errorf("deleting %s: %w", envID, provision.ErrThrottled)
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

	It("revokes an ended job's token as it drains the job's environment", Label(testsupport.Req(21)), func(ctx SpecContext) {
		s := newStore(1)
		s.addRunnable("j1")
		creds := credentials{calls: c}
		p := &provision.Provisioner{Store: s, Backend: newBackend(), Credentials: creds, Tokens: creds, NewID: func() string { return "e1" }, Lifetime: time.Hour}
		Expect(p.ReserveRound(ctx, s.job("j1"), 1)).To(Succeed())
		Expect(p.Launch(ctx, "e1")).To(Succeed())
		s.endJob(state.JobLost)
		Expect(p.JobEnded(ctx, "j1")).To(Succeed())
		Expect(c.jobRevoked).To(Equal(map[string]int{"e1/j1": 1}))
		Expect(c.revoked).To(BeEmpty(), "the agent's token lasts until the environment is gone")
	})

	It("withdraws the acquisition token and revokes every token once an environment gone before registering is gone", func(ctx SpecContext) {
		Expect(p.Gone(ctx, provision.Env{ID: "e1"})).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
	})

	It("makes no second withdrawal once an environment that registered is gone, and revokes every token", func(ctx SpecContext) {
		Expect(p.Registered(ctx, "e1")).To(Succeed())
		Expect(p.Gone(ctx, provision.Env{ID: "e1", Registered: true})).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}), "only Registered deletes the parameter")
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
		Expect(p.ReserveRound(ctx, s.job("j1"), 1)).To(Succeed())
		Expect(p.Launch(ctx, "e1")).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
		Expect(b.count(b.provisions, "e1")).To(BeZero(), "nothing is created for an environment that ended")
	})

	It("still revokes when withdrawing fails, and reports the failure", func(ctx SpecContext) {
		p.Credentials = failingWithdraw{credentials{calls: c}}
		Expect(p.Gone(ctx, provision.Env{ID: "e1"})).To(MatchError(ContainSubstring("parameter store unreachable")))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
	})

	It("succeeds and still revokes when the parameter store throttles the withdrawal, leaving the parameter to the sweep", func(ctx SpecContext) {
		p.Credentials = throttledWithdraw{credentials{calls: c}}
		Expect(p.Gone(ctx, provision.Env{ID: "e1"})).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}))
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))
		Expect(p.Registered(ctx, "e2")).To(Succeed(), "a throttled withdrawal on registration")
	})
})
