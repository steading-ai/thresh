package dag_test

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var labels = Label(testsupport.Unit, testsupport.Req(17), testsupport.Req(30), testsupport.Op("job.finish"))

var _ = Describe("Dependency readiness", labels, func() {
	It("schedules the step after a wait once the steps before it pass (Scenario: Implicit wait)", func() {
		g := graphOf(`steps: [{command: a, key: a}, wait, {command: b, key: b}]`)
		e := evaluate(g, nil)
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "a"), dag.Ready))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Defer))
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
	})

	// Each row is one outcome of step a, which step b depends on, with b's
	// allow_dependency_failure; the description quotes buildkite/docs
	// b116c8fd pages/pipelines/configure.
	DescribeTable("decides a dependent from its dependency's outcome",
		func(outcome string, allow bool, want dag.Decision) {
			yaml := fmt.Sprintf(`steps: [{command: a, key: a}, {command: b, key: b, depends_on: a, allow_dependency_failure: %t}]`, allow)
			var g *dag.Graph
			var e *dag.Evaluation
			if outcome == "skipped" {
				g = graphOf(yaml, "a")
				e = evaluate(g, nil)
			} else {
				g = graphOf(yaml)
				st := dag.Status(outcome)
				if outcome == "expired" {
					st = dag.StatusOf(state.JobExpired, dag.ExitPassed)
				}
				e = evaluate(g, map[string]dag.Status{"a": st})
			}
			Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), want))
		},
		Entry(`passed, not allowed: depends_on.md L212 "Passed | ✅ Satisfied | Run normally"`, "passed", false, dag.Ready),
		Entry(`passed, allowed: depends_on.md L212 "Passed | ✅ Satisfied | Run normally"`, "passed", true, dag.Ready),
		Entry(`failed, not allowed: depends_on.md L215 "Failed (no allow_failure) | ❌ Failed | Don't run"`, "failed", false, dag.DependencyFailed),
		Entry(`failed, allowed: depends_on.md L173 "The step will then run when the depended-on jobs complete, fail, or do not run."`, "failed", true, dag.Ready),
		Entry(`soft-failed, not allowed: depends_on.md L238 "soft_fail ... will also allow steps that depend upon it to run, even when allow_dependency_failure: false"`, "soft_failed", false, dag.Ready),
		Entry(`soft-failed, allowed: soft_fail.md L3 "The step is marked as passed"`, "soft_failed", true, dag.Ready),
		Entry(`canceled, not allowed: depends_on.md L217 "Canceled/Expired | ❌ Failed | Don't run"`, "canceled", false, dag.DependencyFailed),
		Entry(`canceled, allowed: depends_on.md L173 "if you cancel a job, any subsequent steps with allow_dependency_failure: true do not execute"`, "canceled", true, dag.DependencyFailed),
		Entry(`skipped, not allowed: depends_on.md L203 "When a step is skipped (due to an if condition returning false), any steps that depend on that step will still run."`, "skipped", false, dag.Ready),
		Entry(`skipped, allowed: depends_on.md L213 "Skipped (due to if condition) | ✅ Satisfied | Run normally"`, "skipped", true, dag.Ready),
		Entry(`broken, not allowed: depends_on.md L206 "failed or canceled steps that block dependent steps, unless allow_dependency_failure is used"`, "broken", false, dag.DependencyFailed),
		Entry(`broken, allowed: depends_on.md L173 "The step will then run when the depended-on jobs complete, fail, or do not run."`, "broken", true, dag.Ready),
		Entry(`not run, not allowed: depends_on.md L215 "Failed (no allow_failure) | ❌ Failed | Don't run", as L259 counts waiting_failed with failures`, "not_run", false, dag.DependencyFailed),
		Entry(`not run, allowed: depends_on.md L259 "steps which do not run due to failed dependencies are in the waiting_failed state, which is included in the scope of allow_failure"`, "not_run", true, dag.Ready),
		Entry(`expired, not allowed: depends_on.md L217 "Canceled/Expired | ❌ Failed | Don't run"`, "expired", false, dag.DependencyFailed),
		Entry(`expired, allowed: depends_on.md L173 "The step will then run when the depended-on jobs complete, fail, or do not run." (Thresh's reading; docs/dependencies.md)`, "expired", true, dag.Ready),
	)

	It("lets one dependency fail with allow_failure, and counts a step that didn't run as failed (depends_on.md L186, L259)", func() {
		g := graphOf(`
steps:
  - {command: a, key: step-a}
  - {command: b, key: step-b, depends_on: [{step: step-a}]}
  - {command: c, key: step-c, depends_on: [{step: step-b, allow_failure: true}]}
  - {command: d, key: step-d, depends_on: [step-b]}
`)
		e := evaluate(g, map[string]dag.Status{"step-a": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "step-b"), dag.DependencyFailed))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "step-c"), dag.Ready))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "step-d"), dag.DependencyFailed))
	})

	It("stops a dependent of a failed step and fails the build once nothing runs (Scenario: Dependency failure without allowance)", func() {
		g := graphOf(`steps: [{command: a, key: a}, {command: c, key: c}, {command: b, key: b, depends_on: a, allow_dependency_failure: false}]`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed, "c": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.DependencyFailed))
		bs, err := e.Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildFailing))

		e = evaluate(g, map[string]dag.Status{"a": dag.Failed, "c": dag.Passed, "b": dag.NotRun})
		bs, err = e.Build(state.BuildFailing)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildFailed))
	})

	It("schedules the dependents of a soft-failed step (Scenario: Soft failure satisfies dependents)", func() {
		g := graphOf(`
steps:
  - {command: exit 1, key: a, soft_fail: true}
  - {command: b, key: b, depends_on: a}
  - wait
  - {command: c, key: c}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.SoftFailed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
		e = evaluate(g, map[string]dag.Status{"a": dag.SoftFailed, "b": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Ready))
		bs, err := evaluate(g, map[string]dag.Status{"a": dag.SoftFailed, "b": dag.Passed, "c": dag.Passed}).Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildPassed))
	})

	It("runs a step with an explicit empty depends_on at once, past a wait (depends_on.md L96)", func() {
		g := graphOf(`steps: [{command: a, key: a}, wait, {command: b, key: b, depends_on: ~}, {command: c, key: c}]`)
		e := evaluate(g, nil)
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Defer))
	})

	It("doesn't wait for a wait step a step with depends_on doesn't name (depends_on.md L61)", func() {
		g := graphOf(`steps: [{command: a, key: a}, {command: x, key: x}, wait, {command: b, key: b, depends_on: a}]`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Passed, "x": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
	})

	It("makes a wait step wait for every step above it, through earlier waits (depends_on.md L13)", func() {
		g := graphOf(`steps: [{command: a, key: a}, wait, {command: x, key: x, depends_on: []}, wait, {command: b, key: b}]`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed, "x": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.DependencyFailed))
	})
})

var _ = Describe("Wait steps", labels, func() {
	It("runs the steps after a wait with continue_on_failure, and still fails the build (wait_step.md L93-L95)", func() {
		g := graphOf(`
steps:
  - {command: command.sh, key: a}
  - wait: ~
    continue_on_failure: true
  - {command: echo regardless, key: b}
`)
		s := newSim(g)
		s.react()
		s.run(id(g, "a"), dag.ExitFailed)
		s.react()
		Expect(s.build.State).To(Equal(state.BuildFailing))
		Expect(s.state("b")).To(Equal(state.JobRunnable))
		s.run(id(g, "b"), dag.ExitPassed)
		s.react()
		Expect(s.state("b")).To(Equal(state.JobFinished))
		Expect(s.build.State).To(Equal(state.BuildFailed))
	})

	It("runs nothing after a regular wait that follows a failure, not even past a later continue_on_failure (wait_step.md L109)", func() {
		g := graphOf(`
steps:
  - {command: exit 1, key: a}
  - wait
  - {command: b, key: b}
  - wait: ~
    continue_on_failure: true
  - {command: c, key: c}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.DependencyFailed))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.DependencyFailed))
	})

	It("runs every step after consecutive continue_on_failure waits (wait_step.md L124)", func() {
		g := graphOf(`
steps:
  - {command: exit 1, key: a}
  - wait: ~
    continue_on_failure: true
  - {command: b, key: b}
  - wait: ~
    continue_on_failure: true
  - {command: c, key: c}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
		e = evaluate(g, map[string]dag.Status{"a": dag.Failed, "b": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Ready))
	})

	It("continues past a step a failure kept from running, the usual shape of a test step that depends on a build (wait_step.md L93)", func() {
		g := graphOf(`
steps:
  - {command: build, key: a}
  - {command: test, key: b, depends_on: a}
  - wait: ~
    continue_on_failure: true
  - {command: notify, key: n}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed, "b": dag.NotRun})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "n"), dag.Ready))
	})

	It("doesn't continue past a canceled job (wait_step.md L145)", func() {
		g := graphOf(`
steps:
  - {command: a, key: a}
  - wait: ~
    continue_on_failure: true
  - {command: b, key: b}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Canceled})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.DependencyFailed))
	})
})

var _ = Describe("Block and input steps", labels, func() {
	It("blocks once the steps before it pass, and holds the steps after it until it is unblocked", func() {
		g := graphOf(`steps: [{command: a, key: a}, {block: "Deploy?", key: gate}, {command: b, key: b}]`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "gate"), dag.Blocking))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Defer))
		bs, err := e.Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildBlocked))
		Expect(bs.BlockedState).To(Equal("passed"))

		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "gate": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
		bs, err = e.Build(state.BuildBlocked)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.Events).To(Equal([]state.BuildEvent{state.BuildUnblock}))
		Expect(bs.State).To(Equal(state.BuildRunning))
	})

	It("recovers a failing build whose failure a retry replaced, and blocks it at its next block step", Label(testsupport.Req(21)), func() {
		g := graphOf(`
steps:
  - {command: a, key: a}
  - {block: unblock me, key: gate}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Passed})
		bs, err := e.Build(state.BuildFailing)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.Events).To(Equal([]state.BuildEvent{state.BuildRecovered, state.BuildBlock}))
		Expect(bs.State).To(Equal(state.BuildBlocked))
	})

	It("never blocks a block step after a failure, even past a continue_on_failure wait (_block_wait.md L11)", func() {
		g := graphOf(`
steps:
  - {command: exit -1, key: a}
  - wait: ~
    continue_on_failure: true
  - {block: unblock me, key: gate}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "gate"), dag.DependencyFailed))
		bs, err := e.Build(state.BuildFailing)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildFailed))
	})

	It("blocks after a soft-failed step (_block_wait.md L23)", func() {
		g := graphOf(`
steps:
  - command: exit -1
    key: a
    soft_fail: [{exit_status: "*"}]
  - {block: unblock me, key: gate}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.SoftFailed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "gate"), dag.Blocking))
	})

	It("gives an input step no implicit dependencies, and keeps the build from finishing (input_step.md L5-L7)", func() {
		g := graphOf(`steps: [{command: a, key: a}, wait, {input: "Who?", key: who}, {command: b, key: b}]`)
		e := evaluate(g, nil)
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "who"), dag.Blocking))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Defer))
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "who": dag.Blocked, "b": dag.Passed})
		bs, err := e.Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildBlocked))
	})

	It("triggers a trigger step once its dependencies pass, and gates its dependents on its outcome (trigger_step.md)", func() {
		g := graphOf(`steps: [{command: a, key: a}, wait, {trigger: deploy, key: t}, wait, {command: b, key: b}]`)
		e := evaluate(g, nil)
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "t"), dag.Defer), "it waits for a, which hasn't run")
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "t"), dag.Triggering))
		Expect(dag.Triggering.Event()).To(Equal(state.JobTrigger))
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "t": dag.Active, "b": dag.Waiting})
		Expect(e.Decisions).NotTo(HaveKey(id(g, "b")), "a triggered step is active until its child ends")
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "t": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.DependencyFailed))
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "t": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
	})

	It("reports a blocked build's most severe blocked_state (block_step.md L87)", func() {
		g := graphOf(`steps: [{block: one, key: one, blocked_state: running}, {input: two, key: two, blocked_state: failed}, {input: three, key: three}]`)
		bs, err := evaluate(g, map[string]dag.Status{"one": dag.Blocked, "two": dag.Blocked, "three": dag.Blocked}).Build(state.BuildScheduled)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.BlockedState).To(Equal("failed"))
	})

	It("fails a build whose only unfinished job is blocked once another failed", func() {
		g := graphOf(`steps: [{command: a, key: a}, {input: who, key: who}]`)
		bs, err := evaluate(g, map[string]dag.Status{"a": dag.Failed, "who": dag.Blocked}).Build(state.BuildRunning)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildFailed))
	})
})

var _ = Describe("Group steps", labels, func() {
	It("makes a step that depends on a group wait for every step in it, and gives its steps the group's dependencies", func() {
		g := graphOf(`
steps:
  - {command: setup, key: setup}
  - group: Tests
    key: tests
    depends_on: setup
    steps:
      - {command: unit, key: unit}
      - {command: lint, key: lint}
  - {command: deploy, key: deploy, depends_on: tests}
`)
		e := evaluate(g, nil)
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "unit"), dag.Defer))
		e = evaluate(g, map[string]dag.Status{"setup": dag.Passed, "unit": dag.Passed, "lint": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "deploy"), dag.Defer))
		e = evaluate(g, map[string]dag.Status{"setup": dag.Passed, "unit": dag.Passed, "lint": dag.Failed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "deploy"), dag.DependencyFailed))
	})

	It("runs the wait steps of two groups independently (group_step.md L197)", func() {
		g := graphOf(`
steps:
  - group: Group01
    steps: [{command: a.sh, key: a}, wait, {command: b.sh, key: b}]
  - group: Group02
    steps: [{command: c.sh, key: c}, wait, {command: d.sh, key: d}]
`)
		e := evaluate(g, map[string]dag.Status{"c": dag.Passed, "a": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "d"), dag.Ready))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Defer))
	})

	It("makes a top-level wait wait for a whole group", func() {
		g := graphOf(`
steps:
  - group: G
    steps: [{command: a, key: a}, {command: b, key: b}]
  - wait
  - {command: c, key: c}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Passed, "b": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Defer))
		e = evaluate(g, map[string]dag.Status{"a": dag.Passed, "b": dag.Passed})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Ready))
	})
})

var _ = Describe("cancel_on_build_failing", labels, func() {
	It("cancels the running and waiting jobs of steps that set it once another step fails (command_step.md L494)", func() {
		g := graphOf(`
steps:
  - {command: a, key: a}
  - {command: b, key: b, cancel_on_build_failing: true}
  - {command: c, key: c}
  - {command: d, key: d, depends_on: c, cancel_on_build_failing: true}
  - {command: e, key: e, cancel_on_build_failing: true}
`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed, "b": dag.Active, "c": dag.Active, "e": dag.Passed})
		Expect(e.Cancel).To(ConsistOf(id(g, "b"), id(g, "d")))

		s := newSim(g)
		s.react()
		s.run(id(g, "e"), dag.ExitPassed)
		for _, k := range []string{"b", "c"} {
			for _, ev := range []state.JobEvent{state.JobReserve, state.JobAcquire, state.JobStart} {
				s.apply(id(g, k), ev)
			}
		}
		s.run(id(g, "a"), dag.ExitFailed)
		s.react()
		Expect(s.state("b")).To(Equal(state.JobCanceling))
		Expect(s.state("c")).To(Equal(state.JobRunning))
		Expect(s.state("d")).To(Equal(state.JobCanceled))
	})

	It("isn't set off by a soft failure (command_step.md L492)", func() {
		g := graphOf(`steps: [{command: a, key: a, soft_fail: true}, {command: b, key: b, cancel_on_build_failing: true}]`)
		Expect(evaluate(g, map[string]dag.Status{"a": dag.SoftFailed, "b": dag.Active}).Cancel).To(BeEmpty())
	})
})

var _ = Describe("Build state", labels, func() {
	It("schedules a new build, and doesn't run one without jobs (_build_states.md)", func() {
		g := graphOf(`steps: [{command: a, key: a}]`)
		bs, err := evaluate(g, nil).Build(state.BuildCreating)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildScheduled))

		g = graphOf(`steps: [{command: a, key: a}]`, "a")
		bs, err = evaluate(g, nil).Build(state.BuildCreating)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildNotRun))
	})

	It("settles a canceling build once no job is unfinished", func() {
		g := graphOf(`steps: [{command: a, key: a}, {block: b, key: b}]`)
		bs, err := evaluate(g, map[string]dag.Status{"a": dag.Active, "b": dag.Canceled}).Build(state.BuildCanceling)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.Events).To(BeEmpty())
		bs, err = evaluate(g, map[string]dag.Status{"a": dag.Canceled, "b": dag.Canceled}).Build(state.BuildCanceling)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildCanceled))
	})

	It("leaves an ended build as it is", func() {
		g := graphOf(`steps: [{command: a, key: a}]`)
		bs, err := evaluate(g, map[string]dag.Status{"a": dag.Active}).Build(state.BuildCanceled)
		Expect(err).NotTo(HaveOccurred())
		Expect(bs.State).To(Equal(state.BuildCanceled))
	})
})

var _ = Describe("The graph", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	It("ignores a dependency on a step the build left out, and refuses one no step has", func() {
		g := graphOf(`steps: [{command: a, key: a, if: build.branch == "main"}, {command: b, key: b, depends_on: a}]`, "a")
		Expect(g.Nodes).To(HaveLen(1))
		Expect(g.Nodes[0].Deps).To(BeEmpty())

		_, err := dag.New([]dag.Step{{Kind: dag.Command, Key: "b", Path: "steps[0]", ExplicitDependencies: true, DependsOn: []dag.Dependency{{Key: "a"}}}}, nil)
		Expect(err).To(MatchError(ContainSubstring(`steps[0]: depends_on names "a"`)))
	})

	It("refuses a cycle, naming its steps", func() {
		_, err := dag.New([]dag.Step{
			{Kind: dag.Command, Key: "a", Path: "steps[0]", ExplicitDependencies: true, DependsOn: []dag.Dependency{{Key: "b"}}},
			{Kind: dag.Command, Key: "b", Path: "steps[1]", ExplicitDependencies: true, DependsOn: []dag.Dependency{{Key: "a"}}},
		}, nil)
		Expect(err).To(MatchError(ContainSubstring("[steps[0] steps[1]]")))
	})

	It("leaves out a group whose steps are all excluded, so a step that depends on it waits only for its other dependencies", func() {
		g := graphOf(`
steps:
  - {command: a, key: a}
  - group: G
    key: g
    depends_on: a
    steps: [{command: m, key: m, if: build.branch == "main"}]
  - {command: c, key: c, depends_on: [a, g]}
  - wait
  - {command: d, key: d}
`, "m")
		for _, n := range g.Nodes {
			Expect(n.Kind).NotTo(Equal(dag.Group))
		}
		e := evaluate(g, map[string]dag.Status{"a": dag.Active})
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "c"), dag.Defer))
		Expect(e.Decisions).To(HaveKeyWithValue(id(g, "d"), dag.Defer))
	})

	It("decides only what the job machine accepts: no wait for a waiting job, no cancel for a canceling one", func() {
		g := graphOf(`steps: [{command: a, key: a}, {command: b, key: b, cancel_on_build_failing: true}, {command: c, key: c, depends_on: d}, {command: d, key: d}]`)
		e := evaluate(g, map[string]dag.Status{"a": dag.Failed, "b": dag.Stopping, "c": dag.Waiting, "d": dag.Active})
		Expect(e.Decisions).NotTo(HaveKey(id(g, "c")))
		Expect(e.Cancel).To(BeEmpty())
	})

	It("leaves a step whose skip attribute is set out, as satisfied", func() {
		g := graphOf(`steps: [{command: a, key: a, skip: flaky}, {command: b, key: b, depends_on: a}]`)
		Expect(evaluate(g, nil).Decisions).To(HaveKeyWithValue(id(g, "b"), dag.Ready))
	})

	It("ignores the continue_on_failure of a wait a block step follows (_block_wait.md L1)", func() {
		g := graphOf(`
steps:
  - {command: a, key: a}
  - wait: ~
    continue_on_failure: true
  - {block: b, key: b}
`)
		for _, n := range g.Nodes {
			Expect(n.ContinueOnFailure).To(BeFalse())
		}
	})
})
