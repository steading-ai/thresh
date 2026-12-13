package state_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"pgregory.net/rapid"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// triggerEvents finish a trigger step's job, which runs no agent: the
// server decides its outcome from its child build
// (docs/compatibility/pipeline-features.md "Trigger steps").
var triggerEvents = []state.JobEvent{state.JobChildCreatedAsync, state.JobTriggerFailed, state.JobChildEnded}

var _ = Describe("the job machine", Label(testsupport.Unit, testsupport.Req(2), testsupport.Req(1), testsupport.Op("job.finish")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("loses a running job whose agent exits without finish", func() {
		to, effects, err := state.Job.Next(state.JobRunning, state.JobEnvExited)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.JobLost))
		Expect(effects).To(ContainElements(state.ArmRetryEvaluation{}, state.TerminateEnv{}))
	})

	It("cancels a canceling job on an accepted finish", func() {
		to, effects, err := state.Job.Next(state.JobCanceling, state.JobFinish)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.JobCanceled))
		Expect(effects).To(ContainElements(state.TerminateEnv{}, state.RevokeJobToken{}))
	})

	It("refuses an illegal transition, naming the state and the event", func() {
		to, effects, err := state.Job.Next(state.JobFinished, state.JobStart)
		var illegal *state.ErrIllegalTransition
		Expect(errors.As(err, &illegal)).To(BeTrue())
		Expect(*illegal).To(Equal(state.ErrIllegalTransition{Machine: "job", State: "finished", Event: "start"}))
		Expect(err.Error()).To(And(ContainSubstring(`"finished"`), ContainSubstring(`"start"`)))
		Expect(to).To(Equal(state.JobFinished))
		Expect(effects).To(BeNil())
	})

	It("never finishes a job on an environment event, only loses it or leaves it", func() {
		for _, s := range state.Job.States() {
			for _, e := range []state.JobEvent{state.JobEnvExited, state.JobEnvTerminated, state.JobEnvLost} {
				to, _, err := state.Job.Next(s, e)
				if err != nil {
					Expect(to).To(Equal(s))
					continue
				}
				Expect(to).To(Equal(state.JobLost), "%s in %s", e, s)
			}
		}
	})

	It("terminates the environment and revokes the job token on reaching every terminal state", func() {
		reached := map[state.JobState]bool{}
		for _, s := range state.Job.States() {
			for _, e := range state.Job.Events() {
				to, effects, err := state.Job.Next(s, e)
				if err != nil || !state.Job.Terminal(to) {
					continue
				}
				reached[to] = true
				Expect(effects).To(ContainElements(state.TerminateEnv{}, state.RevokeJobToken{}), "%s --%s--> %s", s, e, to)
			}
		}
		for _, s := range state.Job.States() {
			if state.Job.Terminal(s) {
				Expect(reached).To(HaveKey(s), "no transition reaches terminal %s", s)
			}
		}
	})

	It("only reaches finished through finish, or a trigger step's job through its child build", func() {
		for _, s := range state.Job.States() {
			for _, e := range state.Job.Events() {
				if to, _, err := state.Job.Next(s, e); err == nil && to == state.JobFinished {
					if s == state.JobTriggering || s == state.JobTriggered {
						Expect(triggerEvents).To(ContainElement(e))
						continue
					}
					Expect(e).To(Equal(state.JobFinish))
				}
			}
		}
	})

	It("keeps a trigger step's job away from every agent state", func() {
		agent := []state.JobState{state.JobRunnable, state.JobProvisioning, state.JobAcquired, state.JobRunning, state.JobCanceling, state.JobTimingOut}
		for _, s := range []state.JobState{state.JobTriggering, state.JobTriggered} {
			for _, e := range state.Job.Events() {
				if to, _, err := state.Job.Next(s, e); err == nil {
					Expect(agent).NotTo(ContainElement(to), "%s --%s--> %s", s, e, to)
				}
			}
		}
	})

	It("keeps limiting and provisioning apart (R15)", Label(testsupport.Req(15)), func() {
		to, _, err := state.Job.Next(state.JobPending, state.JobLimit)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.JobLimiting))
		_, _, err = state.Job.Next(state.JobLimited, state.JobReserve)
		Expect(err).To(HaveOccurred(), "a limited job waits for a slot before capacity")
	})
})

// walk applies random events from m's initial state and checks the
// properties every machine shares; onAccept sees each accepted step.
func walk[S, E ~string](t *rapid.T, m *state.Machine[S, E], onAccept func(from S, e E, to S)) {
	cur, _ := m.Create()
	Expect(cur.Version).To(Equal(state.First))
	events := m.Events()
	for range rapid.IntRange(1, 60).Draw(t, "steps") {
		// Mostly an event that keeps the entity alive, so walks reach deep
		// states; sometimes one that ends it, and sometimes any event, so
		// endings and refusals are exercised too.
		var continuing, ending []E
		for _, e := range events {
			if to, _, err := m.Next(cur.State, e); err == nil {
				if m.Terminal(to) {
					ending = append(ending, e)
				} else {
					continuing = append(continuing, e)
				}
			}
		}
		pool := events
		switch roll := rapid.IntRange(0, 9).Draw(t, "bias"); {
		case roll >= 3 && len(continuing) > 0:
			pool = continuing
		case roll >= 1 && len(ending) > 0:
			pool = ending
		}
		e := rapid.SampledFrom(pool).Draw(t, "event")
		next, effects, err := m.Apply(cur, e)
		if m.Terminal(cur.State) && !m.Reopening(e) {
			Expect(err).To(HaveOccurred(), "%s left terminal %s on %s", m.Name(), cur.State, e)
		}
		if err != nil {
			Expect(next).To(Equal(cur))
			Expect(effects).To(BeNil())
			continue
		}
		Expect(next.Version).To(BeNumerically(">", cur.Version))
		if onAccept != nil {
			onAccept(cur.State, e, next.State)
		}
		cur = next
	}
}

var _ = Describe("every machine under random event sequences", Label(testsupport.Unit, testsupport.Req(2), testsupport.Req(1), testsupport.Op("job.finish")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("leaves a terminal state only on a reopening event, and increments the version on each accepted event", func() {
		rapid.Check(GinkgoT(), func(t *rapid.T) {
			walk(t, state.Build, nil)
			walk(t, state.Env, nil)
			walk(t, state.Job, nil)
		})
	})

	It("reaches finished only through an accepted finish", func() {
		rapid.Check(GinkgoT(), func(t *rapid.T) {
			finished := false
			walk(t, state.Job, func(from state.JobState, e state.JobEvent, to state.JobState) {
				if e == state.JobFinish && from == state.JobRunning || slices.Contains(triggerEvents, e) {
					finished = true
				}
				if to == state.JobFinished {
					Expect(finished).To(BeTrue(), "%s --%s--> finished", from, e)
				}
			})
		})
	})
})

var _ = Describe("the build machine", Label(testsupport.Unit, testsupport.Req(2), testsupport.Op("job.finish")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("fails a build whose jobs all ended without one starting", func() {
		for _, from := range []state.BuildState{state.BuildScheduled, state.BuildBlocked} {
			to, effects, err := state.Build.Next(from, state.BuildAllDone)
			Expect(err).NotTo(HaveOccurred(), "from %s", from)
			Expect(to).To(Equal(state.BuildFailed))
			Expect(effects).To(ContainElement(state.PublishBuildFinished{}))
		}
	})

	It("reopens a passed or failed build to running on a retry by hand, arming its lifetime again from its creation, and no other ended build", func() {
		for _, from := range []state.BuildState{state.BuildPassed, state.BuildFailed} {
			to, effects, err := state.Build.Next(from, state.BuildReopen)
			Expect(err).NotTo(HaveOccurred(), "from %s", from)
			Expect(to).To(Equal(state.BuildRunning))
			Expect(effects).To(Equal([]state.Effect{state.ArmTimer{Kind: state.BuildLifetimeTimer}}))
		}
		Expect(state.Build.Reopening(state.BuildReopen)).To(BeTrue())
		Expect(state.BuildLifetimeTimer.FromCreation()).To(BeTrue())
		for _, from := range []state.BuildState{state.BuildCanceled, state.BuildSkipped, state.BuildNotRun, state.BuildCanceling, state.BuildRunning, state.BuildFailing} {
			_, _, err := state.Build.Next(from, state.BuildReopen)
			Expect(err).To(HaveOccurred(), "from %s", from)
		}
		for _, e := range state.Build.Events() {
			if e != state.BuildReopen {
				Expect(state.Build.Reopening(e)).To(BeFalse(), "%s", e)
			}
		}
	})

	It("reopens only a skipped job, to pending, so a retry of its dependency lets it run", func() {
		to, effects, err := state.Job.Next(state.JobSkipped, state.JobReopen)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.JobPending))
		Expect(effects).To(BeEmpty())
		Expect(state.Job.Reopening(state.JobReopen)).To(BeTrue())
		for _, s := range state.Job.States() {
			if s != state.JobSkipped {
				_, _, err := state.Job.Next(s, state.JobReopen)
				Expect(err).To(HaveOccurred(), "from %s", s)
			}
		}
	})
})

var _ = Describe("the environment machine", Label(testsupport.Unit, testsupport.Req(2), testsupport.Req(1), testsupport.Op("agent.register")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("calls Terminate at once on failing, and arms teardown grace on draining", func() {
		_, effects, err := state.Env.Next(state.EnvBooting, state.EnvFailedEvent)
		Expect(err).NotTo(HaveOccurred())
		Expect(effects).To(ContainElement(state.CallTerminate{}))
		to, effects, err := state.Env.Next(state.EnvBound, state.EnvJobEnded)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.EnvDraining))
		Expect(effects).To(ContainElements(state.ArmTimer{Kind: state.TeardownGraceTimer}, state.DisarmTimer{Kind: state.HeartbeatLossTimer}))
	})

	It("binds an environment whose agent registers before its acceptance is recorded, which then changes nothing", func() {
		to, effects, err := state.Env.Next(state.EnvRequested, state.EnvRegistered)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.EnvBound))
		Expect(effects).To(ContainElement(state.ArmTimer{Kind: state.HeartbeatLossTimer}))
		to, effects, err = state.Env.Next(state.EnvBound, state.EnvProvisionAccepted)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.EnvBound))
		Expect(effects).To(BeEmpty())
	})

	It("records an interruption without changing state", func() {
		to, effects, err := state.Env.Next(state.EnvBound, state.EnvInterrupted)
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(Equal(state.EnvBound))
		Expect(effects).To(Equal([]state.Effect{state.RecordInterruption{}}))
	})

	It("names no backend detail in its states", func() {
		for _, s := range state.Env.States() {
			Expect(strings.ToLower(string(s))).NotTo(MatchRegexp(`ec2|container|instance|task|docker|ecs|fargate`))
		}
	})
})

var _ = Describe("the package boundary", Label(testsupport.Unit, testsupport.Req(4), testsupport.Op("job.finish")), func() {
	It("imports no AWS SDK, store or execution backend", func() {
		out, err := exec.Command("go", "list", "-deps", "./...").CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		for dep := range strings.Lines(string(out)) {
			Expect(dep).NotTo(MatchRegexp(`aws-sdk|internal/store|internal/exec`))
		}
	})
})

var _ = Describe("docs/state-machines.md", Label(testsupport.Unit, testsupport.Req(2), testsupport.Op("job.finish")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("matches the tables", func() {
		path := filepath.Join("..", "..", "..", "docs", "state-machines.md")
		doc, err := os.ReadFile(path)
		Expect(err).NotTo(HaveOccurred())
		want, err := state.Document(doc)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(doc)).To(Equal(string(want)), "run go run ./internal/domain/state/cmd/statediagram")
	})

	It("draws each machine's every state", func() {
		rendered := state.Render(state.Machines())
		for _, d := range state.Machines() {
			states := map[string]bool{d.Initial: true}
			for _, t := range d.Transitions {
				states[t.From], states[t.To] = true, true
			}
			for s := range states {
				Expect(rendered).To(ContainSubstring(s))
			}
		}
		var names []string
		for _, d := range state.Machines() {
			names = append(names, d.Name)
		}
		Expect(names).To(Equal([]string{"build", "job", "environment"}))
	})
})
