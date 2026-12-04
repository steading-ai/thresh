package job_test

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// jobs holds jobs in memory and records each transition.
type jobs struct {
	job.Store
	byID  map[string]job.Job
	moves []string
	f     []job.Fields
}

func (s *jobs) Job(_ context.Context, id string) (job.Job, error) {
	j, ok := s.byID[id]
	if !ok {
		return job.Job{}, fmt.Errorf("%s: %w", id, job.ErrNotFound)
	}
	return j, nil
}

func (s *jobs) Transition(_ context.Context, j job.Job, to state.JobState, f job.Fields) error {
	s.moves = append(s.moves, fmt.Sprintf("%s: %s -> %s", j.ID, j.State, to))
	s.f = append(s.f, f)
	j.State, j.Version = to, j.Version.Next()
	s.byID[j.ID] = j
	return nil
}

var _ = Describe("A job's termination grace", Label(testsupport.Unit, testsupport.Req(1), testsupport.Req(22)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("ends a job the agent didn't finish in time with exit -1, and leaves every other job as it is", func(ctx SpecContext) {
		st := &jobs{byID: map[string]job.Job{
			"c": {ID: "c", EnvID: "e", State: state.JobCanceling, Version: 4},
			"t": {ID: "t", State: state.JobTimingOut, Version: 4},
			"f": {ID: "f", State: state.JobFinished, Version: 4},
		}}
		s := &job.Service{Store: st}
		for _, id := range []string{"c", "t", "f", "gone"} {
			Expect(s.TerminationGrace(ctx, id)).To(Succeed())
		}
		Expect(st.moves).To(Equal([]string{"c: canceling -> canceled", "t: timing_out -> timed_out"}))
		Expect(st.f[0].Finish).To(Equal(&job.Finish{ExitStatus: job.GraceExitStatus}))
		Expect(job.GraceExitStatus).To(Equal("-1"))

		By("refusing a finish the agent sends afterwards")
		Expect(s.Finish(ctx, "e", "c", job.Finish{ExitStatus: "0", SignalReason: "cancel"})).To(MatchError(job.ErrRefused))
	})
})
