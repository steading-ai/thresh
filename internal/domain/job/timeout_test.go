package job_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// deadline is a job deadline as the store holds it.
type deadline struct {
	epoch int64
	due   time.Time
}

// clocked holds one job in memory with its deadlines, armed and disarmed
// as the store arms them, on a test clock. Every arm sends a timer, as an
// SQS delay does, which no disarm takes back; due delivers those that are
// due through a timers.Dispatcher, whose epoch check drops a stale one.
type clocked struct {
	job.Store
	j         job.Job
	c         job.Context
	now       time.Time
	deadlines map[state.TimerKind]deadline
	sent      []timers.Fired
	at        map[timers.Fired]time.Time
	ended     []state.Effect
}

func (s *clocked) Job(_ context.Context, id string) (job.Job, error) {
	if id != s.j.ID {
		return job.Job{}, fmt.Errorf("%s: %w", id, job.ErrNotFound)
	}
	return s.j, nil
}

func (s *clocked) Env(context.Context, string) (job.Env, error) {
	return job.Env{ID: s.j.EnvID, JobID: s.j.ID, State: state.EnvBound}, nil
}

func (s *clocked) Context(context.Context, job.Job, job.Env) (job.Context, error) { return s.c, nil }

func (s *clocked) Acquire(_ context.Context, j job.Job, f job.Fields) error {
	s.j.State, s.j.Version, s.j.TimeoutMinutes, s.j.TimeoutCapMinutes = state.JobAcquired, j.Version.Next(), f.TimeoutMinutes, f.TimeoutCapMinutes
	return nil
}

func (s *clocked) Transition(_ context.Context, j job.Job, to state.JobState, f job.Fields) error {
	if j.Version != s.j.Version {
		return job.ErrStale
	}
	tm := state.Job.Timers(j.State, to)
	for _, k := range tm.Disarm {
		if k.Entity() == state.EntityJob && !slices.Contains(tm.Arm, k) {
			s.deadlines[k] = deadline{epoch: s.deadlines[k].epoch + 1}
		}
	}
	for _, k := range tm.Arm {
		switch {
		case k == state.JobTimeoutTimer && !f.TimeoutDue.IsZero():
			s.arm(k, f.TimeoutDue)
		case k == state.TerminationGraceTimer:
			s.arm(k, s.now.Add(time.Minute))
		}
	}
	if f.StartedAt != "" {
		s.j.StartedAt, s.j.StartReceivedAt = f.StartedAt, f.StartReceivedAt
	}
	if f.Finish != nil {
		s.j.Finish = f.Finish
	}
	if state.Job.Terminal(to) {
		for _, e := range []state.JobEvent{state.JobFinish, state.JobTerminationGrace} {
			if next, effects, err := state.Job.Next(j.State, e); err == nil && next == to {
				s.ended = effects
			}
		}
	}
	s.j.State, s.j.Version = to, j.Version.Next()
	return nil
}

func (s *clocked) Retime(_ context.Context, j job.Job, minutes int, due time.Time) error {
	if j.Version != s.j.Version {
		return job.ErrStale
	}
	s.j.TimeoutMinutes, s.j.Version = minutes, j.Version.Next()
	if !due.IsZero() {
		s.arm(state.JobTimeoutTimer, due)
	}
	return nil
}

func (s *clocked) arm(k state.TimerKind, due time.Time) {
	d := deadline{epoch: s.deadlines[k].epoch + 1, due: due}
	s.deadlines[k] = d
	f := timers.Fired{Kind: timers.Kind(k), Entity: s.j.ID, Epoch: d.epoch}
	s.sent = append(s.sent, f)
	s.at[f] = due
}

// due advances the clock by d and delivers every timer due by then, in
// the order they were sent.
func (s *clocked) due(ctx context.Context, d *timers.Dispatcher, by time.Duration) {
	GinkgoHelper()
	s.now = s.now.Add(by)
	pending := s.sent
	s.sent = nil
	var left []timers.Fired
	for _, f := range pending {
		if s.at[f].After(s.now) {
			left = append(left, f)
			continue
		}
		Expect(d.Dispatch(ctx, f)).To(Succeed())
	}
	// A timer a delivery armed waits for the next call.
	s.sent = append(left, s.sent...)
}

// epoch is the store's epoch reader: an ended deadline has none.
func (s *clocked) epoch(k state.TimerKind) func(context.Context, string) (int64, error) {
	return func(context.Context, string) (int64, error) {
		d := s.deadlines[k]
		if d.due.IsZero() {
			return 0, nil
		}
		return d.epoch, nil
	}
}

var _ = Describe("A job's effective timeout", Label(testsupport.Unit, testsupport.Req(13)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	DescribeTable("takes the step's, else the pipeline's default, else the organization's, cut to both maximums",
		func(step int, pipeline, org job.Timeouts, want int) {
			Expect(job.EffectiveTimeout(step, pipeline, org)).To(Equal(want))
		},
		Entry("the step's", 30, job.Timeouts{DefaultMinutes: 10}, job.Timeouts{DefaultMinutes: 20}, 30),
		Entry("the step's, cut to the operator's maximum", 90, job.Timeouts{}, job.Timeouts{MaximumMinutes: 60}, 60),
		Entry("the step's, cut to the pipeline's maximum", 90, job.Timeouts{MaximumMinutes: 45}, job.Timeouts{MaximumMinutes: 60}, 45),
		Entry("the step's, cut to the operator's maximum when the pipeline's is higher", 90, job.Timeouts{MaximumMinutes: 120}, job.Timeouts{MaximumMinutes: 60}, 60),
		Entry("the pipeline's default when the step sets none", 0, job.Timeouts{DefaultMinutes: 10}, job.Timeouts{DefaultMinutes: 20}, 10),
		Entry("the operator's default when neither sets one", 0, job.Timeouts{}, job.Timeouts{DefaultMinutes: 20}, 20),
		Entry("the pipeline's default, cut to the operator's maximum", 0, job.Timeouts{DefaultMinutes: 90}, job.Timeouts{MaximumMinutes: 60}, 60),
		Entry("a maximum, when nothing sets a default", 0, job.Timeouts{MaximumMinutes: 45}, job.Timeouts{}, 45),
		Entry("the pipeline's default over the operator's, both under the maximum", 0, job.Timeouts{DefaultMinutes: 10}, job.Timeouts{DefaultMinutes: 20, MaximumMinutes: 60}, 10),
		Entry("the operator's default, cut to its own maximum", 0, job.Timeouts{}, job.Timeouts{DefaultMinutes: 90, MaximumMinutes: 60}, 60),
		Entry("the operator's maximum, when nothing sets a default", 0, job.Timeouts{}, job.Timeouts{MaximumMinutes: 60}, 60),
		Entry("none, when nothing sets one", 0, job.Timeouts{}, job.Timeouts{}, 0),
	)
})

var _ = Describe("A job's timeout", Label(testsupport.Unit, testsupport.Req(2), testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	var (
		st *clocked
		s  *job.Service
		d  *timers.Dispatcher
	)

	BeforeEach(func(ctx SpecContext) {
		st = &clocked{
			j:         job.Job{ID: "J", EnvID: "E", State: state.JobProvisioning, Version: 3},
			now:       time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC),
			deadlines: map[state.TimerKind]deadline{},
			at:        map[timers.Fired]time.Time{},
		}
		st.c = payloadContext()
		st.c.Step.TimeoutInMinutes = 1
		s = &job.Service{Store: st, Tokens: tokens{}, Org: job.Org{Slug: "org", ChunksMaxSizeBytes: 1}, Now: func() time.Time { return st.now }}
		d = &timers.Dispatcher{}
		d.Register(timers.Kind(state.JobTimeoutTimer), timers.Handler{
			Epoch: st.epoch(state.JobTimeoutTimer),
			Fire:  func(ctx context.Context, f timers.Fired) error { return s.Timeout(ctx, f.Entity) },
		})
		d.Register(timers.Kind(state.TerminationGraceTimer), timers.Handler{
			Epoch: st.epoch(state.TerminationGraceTimer),
			Fire:  func(ctx context.Context, f timers.Fired) error { return s.TerminationGrace(ctx, f.Entity) },
		})

		p, err := s.Acquire(ctx, "E", "J")
		Expect(err).NotTo(HaveOccurred())
		Expect(st.j.TimeoutMinutes).To(Equal(1))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_TIMEOUT", "1"))
		Expect(s.Start(ctx, "E", "J", "2026-12-04T09:00:00Z")).To(Succeed())
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(Equal(st.now.Add(time.Minute)), "the timeout counts from the accepted start")
	})

	It("reaches the agent as timing_out once it passes, and the agent's finish ends the job timed out with its exit status", func(ctx SpecContext) {
		st.due(ctx, d, 59*time.Second)
		Expect(s.State(ctx, "E", "J")).To(Equal(state.JobRunning))

		st.due(ctx, d, time.Second)
		Expect(s.State(ctx, "E", "J")).To(Equal(state.JobTimingOut))

		Expect(s.Finish(ctx, "E", "J", job.Finish{ExitStatus: "143", Signal: "SIGTERM", SignalReason: "cancel", FinishedAt: "2026-12-04T09:01:05Z"})).To(Succeed())
		Expect(st.j.State).To(Equal(state.JobTimedOut))
		Expect(st.j.Finish.ExitStatus).To(Equal("143"))
		Expect(st.ended).To(ContainElement(state.TerminateEnv{}))

		By("leaving the job as it is when its termination grace then fires")
		st.due(ctx, d, time.Hour)
		Expect(st.j.State).To(Equal(state.JobTimedOut))
		Expect(st.j.Finish.ExitStatus).To(Equal("143"))
	})

	It("ends a job its agent never finishes timed out with exit -1 once its termination grace passes, terminating its environment", func(ctx SpecContext) {
		st.due(ctx, d, time.Minute)
		Expect(st.j.State).To(Equal(state.JobTimingOut))
		st.due(ctx, d, time.Minute)
		Expect(st.j.State).To(Equal(state.JobTimedOut))
		Expect(st.j.Finish).To(Equal(&job.Finish{ExitStatus: "-1"}))
		Expect(st.ended).To(ContainElement(state.TerminateEnv{}))
	})

	It("is armed again by Rearm, counting from the start, so the first deadline's timer is dropped when it arrives", func(ctx SpecContext) {
		Expect(s.Rearm(ctx, "E", "J", 5)).To(Succeed())
		Expect(st.j.TimeoutMinutes).To(Equal(5))
		Expect(st.deadlines[state.JobTimeoutTimer]).To(Equal(deadline{epoch: 2, due: st.now.Add(5 * time.Minute)}))

		st.due(ctx, d, time.Minute)
		Expect(st.j.State).To(Equal(state.JobRunning), "the epoch 1 timer is stale")
		st.due(ctx, d, 4*time.Minute)
		Expect(st.j.State).To(Equal(state.JobTimingOut))
	})

	It("is disarmed when the job finishes first, so a later firing changes nothing", func(ctx SpecContext) {
		st.due(ctx, d, 30*time.Second)
		Expect(s.Finish(ctx, "E", "J", job.Finish{ExitStatus: "0", FinishedAt: "2026-12-04T09:00:30Z"})).To(Succeed())
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(BeZero())

		st.due(ctx, d, time.Hour)
		Expect(st.j.State).To(Equal(state.JobFinished))
		Expect(st.j.Finish.ExitStatus).To(Equal("0"))
	})

	It("leaves a job that isn't running as it is when it fires, as a canceling one", func(ctx SpecContext) {
		Expect(st.Transition(ctx, st.j, state.JobCanceling, job.Fields{})).To(Succeed())
		Expect(s.Timeout(ctx, "J")).To(Succeed())
		Expect(st.j.State).To(Equal(state.JobCanceling))
		Expect(s.Timeout(ctx, "gone")).To(Succeed())
	})

	It("refuses a Rearm of a canceling job", func(ctx SpecContext) {
		Expect(st.Transition(ctx, st.j, state.JobCanceling, job.Fields{})).To(Succeed())
		Expect(s.Rearm(ctx, "E", "J", 5)).To(MatchError(job.ErrRefused))
	})

	It("refuses a Rearm to less than a minute, or of a job that has stopped running", func(ctx SpecContext) {
		Expect(s.Rearm(ctx, "E", "J", 0)).To(MatchError(job.ErrTimeout))
		st.due(ctx, d, time.Minute)
		Expect(s.Rearm(ctx, "E", "J", 5)).To(MatchError(job.ErrRefused))
		Expect(s.Rearm(ctx, "other", "J", 5)).To(MatchError(job.ErrNotOwner))
	})

	It("cuts a Rearm to the pipeline's maximum when the job was acquired, and the operator's now (R13)", Label(testsupport.Req(13)), func(ctx SpecContext) {
		st.j.TimeoutCapMinutes = 30
		Expect(s.Rearm(ctx, "E", "J", 90)).To(Succeed())
		Expect(st.j.TimeoutMinutes).To(Equal(30))
		s.Org.Timeouts.MaximumMinutes = 20
		Expect(s.Rearm(ctx, "E", "J", 90)).To(Succeed())
		Expect(st.j.TimeoutMinutes).To(Equal(20))
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(Equal(st.now.Add(20 * time.Minute)))
	})

	It("counts each minute as the service's Minute, at the start and at a Rearm", func(ctx SpecContext) {
		s.Minute = 20 * time.Second
		st.j = job.Job{ID: "K", EnvID: "E", State: state.JobProvisioning, Version: 3}
		st.deadlines = map[state.TimerKind]deadline{}
		_, err := s.Acquire(ctx, "E", "K")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Start(ctx, "E", "K", "2026-12-04T09:00:00Z")).To(Succeed())
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(Equal(st.now.Add(20 * time.Second)))
		Expect(s.Rearm(ctx, "E", "K", 3)).To(Succeed())
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(Equal(st.now.Add(time.Minute)))
		st.due(ctx, d, 59*time.Second)
		Expect(st.j.State).To(Equal(state.JobRunning))
		st.due(ctx, d, time.Second)
		Expect(st.j.State).To(Equal(state.JobTimingOut))
	})

	It("takes a Rearm of an acquired job when the job starts", func(ctx SpecContext) {
		st.j = job.Job{ID: "K", EnvID: "E", State: state.JobProvisioning, Version: 3}
		st.deadlines = map[state.TimerKind]deadline{}
		_, err := s.Acquire(ctx, "E", "K")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Rearm(ctx, "E", "K", 7)).To(Succeed())
		Expect(st.deadlines).To(BeEmpty(), "nothing is armed before the start")
		Expect(s.Start(ctx, "E", "K", "2026-12-04T09:00:00Z")).To(Succeed())
		Expect(st.deadlines[state.JobTimeoutTimer].due).To(Equal(st.now.Add(7 * time.Minute)))
	})

	It("records, when acquired, the lower of its pipeline's and the operator's maximums", Label(testsupport.Req(13)), func(ctx SpecContext) {
		st.j = job.Job{ID: "K", EnvID: "E", State: state.JobProvisioning, Version: 3}
		st.c.Pipeline.Timeouts.MaximumMinutes = 45
		s.Org.Timeouts.MaximumMinutes = 60
		_, err := s.Acquire(ctx, "E", "K")
		Expect(err).NotTo(HaveOccurred())
		Expect(st.j.TimeoutMinutes).To(Equal(1))
		Expect(st.j.TimeoutCapMinutes).To(Equal(45))
	})
})

var _ = Describe("A job without a timeout", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("arms no deadline when it starts, and tells its agent BUILDKITE_TIMEOUT=false", func(ctx SpecContext) {
		st := &clocked{
			j:         job.Job{ID: "J", EnvID: "E", State: state.JobProvisioning, Version: 3},
			c:         payloadContext(),
			deadlines: map[state.TimerKind]deadline{},
			at:        map[timers.Fired]time.Time{},
		}
		s := &job.Service{Store: st, Tokens: tokens{}, Org: job.Org{Slug: "org", ChunksMaxSizeBytes: 1}}
		p, err := s.Acquire(ctx, "E", "J")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_TIMEOUT", "false"))
		Expect(s.Start(ctx, "E", "J", "2026-12-04T09:00:00Z")).To(Succeed())
		Expect(st.sent).To(BeEmpty())
	})
})

// tokens issues fixed tokens.
type tokens struct{}

func (tokens) IssueJob(context.Context, string, string) (string, error) { return "bkaj_t", nil }
func (tokens) SpendAcquisitions(context.Context, string) error          { return nil }

// payloadContext is a context a payload can be built from.
func payloadContext() job.Context {
	return job.Context{
		Pipeline:  job.Pipeline{ID: "p1", Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "trunk"},
		Build:     job.Build{ID: "b1", Number: 7},
		Step:      pipeline.Step{Kind: pipeline.KindCommand, Command: &pipeline.Command{Command: "true"}},
		Queue:     config.Queue{Key: "default"},
		AgentName: "agent",
	}
}
