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
		Expect(state.Job.Timers(state.JobRunning, state.JobCanceling)).To(Equal(state.Timers{
			Arm: []state.TimerKind{state.TerminationGraceTimer}, Entity: state.EntityJob, Held: []state.TimerKind{state.JobTimeoutTimer},
		}))
		Expect(state.Job.Timers(state.JobCanceling, state.JobCanceled).Disarm).To(ContainElement(state.TerminationGraceTimer))
		Expect(state.Env.CreateTimers().Arm).To(ConsistOf(state.AcquireWindowTimer, state.EnvLifetimeTimer))
		Expect(state.Build.CreateTimers().Arm).To(ConsistOf(state.BuildLifetimeTimer))
	})

	It("hold what an earlier move armed and the move neither arms nor disarms, so a writer knows when it sees every due time", func() {
		Expect(state.Env.Timers(state.EnvBooting, state.EnvBound).Held).To(ConsistOf(state.AcquireWindowTimer, state.EnvLifetimeTimer), "the lifetime runs from creation")
		Expect(state.Env.Timers(state.EnvBound, state.EnvDraining).Held).To(ConsistOf(state.EnvLifetimeTimer))
		Expect(state.Job.Timers(state.JobRunnable, state.JobProvisioning).Held).To(ConsistOf(state.JobExpiryTimer))
		Expect(state.Job.Timers(state.JobProvisioning, state.JobAcquired).Held).To(BeEmpty(), "the acquire disarms the expiry it held")
		Expect(state.Build.Timers(state.BuildRunning, state.BuildPassed).Held).To(BeEmpty())
		Expect(state.Build.CreateTimers().Entity).To(Equal(state.EntityBuild))
		for _, t := range []state.Timers{state.Job.Timers(state.JobRunning, state.JobCanceling), state.Env.Timers(state.EnvBound, state.EnvDraining)} {
			for _, k := range t.Held {
				Expect(t.Arm).NotTo(ContainElement(k))
				Expect(t.Disarm).NotTo(ContainElement(k))
			}
		}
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
