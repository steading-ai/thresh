package state_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the deadlines a move arms", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("are the move's, whichever event made it", func() {
		Expect(state.Job.Timers(state.JobRunning, state.JobCanceling)).To(Equal(state.Timers{Arm: []state.TimerKind{state.TerminationGraceTimer}}))
		Expect(state.Job.Timers(state.JobCanceling, state.JobCanceled).Disarm).To(ContainElement(state.TerminationGraceTimer))
		Expect(state.Env.CreateTimers().Arm).To(ConsistOf(state.AcquireWindowTimer, state.EnvLifetimeTimer))
		Expect(state.Build.CreateTimers().Arm).To(ConsistOf(state.BuildLifetimeTimer))
	})

	It("are another entity's only where a job's acquire ends its environment's acquire window", func() {
		for _, d := range state.Machines() {
			own := map[string]state.Entity{"build": state.EntityBuild, "job": state.EntityJob, "environment": state.EntityEnvironment}[d.Name]
			for _, t := range d.Transitions {
				for _, e := range t.Effects {
					var k state.TimerKind
					switch e := e.(type) {
					case state.ArmTimer:
						k = e.Kind
					case state.DisarmTimer:
						k = e.Kind
					default:
						continue
					}
					if k.Entity() == own {
						continue
					}
					Expect([]string{d.Name, t.From, t.To, string(k)}).To(Equal([]string{"job", "provisioning", "acquired", "acquire_window"}))
				}
			}
		}
	})

	It("name dotted attributes, one per kind", func() {
		Expect(state.TerminationGraceTimer.EpochAttribute()).To(Equal("deadline.termination_grace.epoch"))
		Expect(state.TerminationGraceTimer.DueAttribute()).To(Equal("deadline.termination_grace.due"))
		for _, k := range state.TimerKinds() {
			Expect(func() { k.Entity() }).NotTo(Panic())
		}
	})
})
