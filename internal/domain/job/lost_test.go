package job_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("Losing a job", Label(testsupport.Unit, testsupport.Req(21)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	var (
		st *clocked
		s  *job.Service
	)
	at := func(js state.JobState) {
		st = &clocked{
			j:         job.Job{ID: "J", EnvID: "E", State: js, Version: 3},
			now:       time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC),
			deadlines: map[state.TimerKind]deadline{},
			at:        map[timers.Fired]time.Time{},
		}
		s = &job.Service{Store: st, Now: func() time.Time { return st.now }}
	}

	DescribeTable("ends a job its agent or environment abandoned lost, with exit status -1 and no signal reason",
		func(ctx SpecContext, from state.JobState, e state.JobEvent, envID string) {
			at(from)
			Expect(s.Lose(ctx, "J", envID, e)).To(Succeed())
			Expect(st.j.State).To(Equal(state.JobLost))
			Expect(st.j.Version).To(Equal(state.Version(4)))
			Expect(st.j.Finish).To(Equal(&job.Finish{ExitStatus: job.LostExitStatus}))
		},
		Entry("accepted and never started", state.JobAcquired, state.JobAcceptedNotStarted, ""),
		Entry("running, its agent silent", state.JobRunning, state.JobHeartbeatLoss, "E"),
		Entry("acquired, its environment gone", state.JobAcquired, state.JobEnvLost, "E"),
		Entry("running, its environment gone", state.JobRunning, state.JobEnvLost, "E"),
	)

	DescribeTable("leaves a job as it is",
		func(ctx SpecContext, from state.JobState, e state.JobEvent, envID string) {
			at(from)
			Expect(s.Lose(ctx, "J", envID, e)).To(Succeed())
			Expect(st.j.State).To(Equal(from))
			Expect(st.j.Version).To(Equal(state.Version(3)))
			Expect(st.j.Finish).To(BeNil())
		},
		Entry("once its finish was accepted", state.JobFinished, state.JobEnvLost, "E"),
		Entry("once it is lost already, so a redelivered event changes nothing", state.JobLost, state.JobHeartbeatLoss, "E"),
		Entry("when it runs in another environment than the event's", state.JobRunning, state.JobEnvLost, "E-old"),
		Entry("when its agent started it before the deadline fired", state.JobRunning, state.JobAcceptedNotStarted, ""),
	)

	It("does nothing for a job that doesn't exist", func(ctx SpecContext) {
		at(state.JobRunning)
		Expect(s.Lose(ctx, "missing", "", state.JobEnvLost)).To(Succeed())
	})
})
