package dag_test

import (
	"fmt"
	"maps"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"pgregory.net/rapid"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Redelivery", Label(testsupport.Unit, testsupport.Req(20), testsupport.Op("job.finish")), func() {
	// play runs one build to its end. With redeliver, every job event is
	// delivered twice and the rules are evaluated twice after each.
	play := func(redeliver bool) *sim {
		g := graphOf(`
steps:
  - {command: a, key: a, soft_fail: true}
  - {command: c, key: c, depends_on: a}
  - wait: ~
    continue_on_failure: true
  - group: G
    key: g
    steps: [{command: d, key: d}, wait, {command: e, key: e}]
  - {input: Who, key: who}
  - {block: Ship, key: ship, depends_on: g}
  - {command: f, key: f, depends_on: [ship, who]}
  - wait: ~
    continue_on_failure: true
  - {command: b, key: b}
  - {command: h, key: h, cancel_on_build_failing: true}
`)
		s := newSim(g)
		react := func() {
			s.react()
			if redeliver {
				s.react()
			}
		}
		deliver := func(key string, e state.JobEvent) {
			s.apply(id(g, key), e)
			if redeliver {
				s.apply(id(g, key), e)
			}
			react()
		}
		start := func(key string) {
			for _, e := range []state.JobEvent{state.JobReserve, state.JobAcquire, state.JobStart} {
				deliver(key, e)
			}
		}
		run := func(key string, exit dag.Exit) {
			start(key)
			s.exits[id(g, key)] = exit
			deliver(key, state.JobFinish)
		}
		react()
		run("a", dag.ExitSoftFailed)
		run("c", dag.ExitPassed)
		run("d", dag.ExitPassed)
		run("e", dag.ExitPassed)
		deliver("who", state.JobUnblock)
		deliver("ship", state.JobUnblock)
		run("f", dag.ExitPassed)
		start("h")
		run("b", dag.ExitFailed)
		deliver("h", state.JobFinish)
		return s
	}

	It("reaches the same job and build states, at the same versions, when every job event is delivered twice", func() {
		once, twice := play(false), play(true)
		Expect(twice.jobs).To(Equal(once.jobs))
		Expect(twice.build).To(Equal(once.build))
		Expect(once.build.State).To(Equal(state.BuildFailed))
		Expect(once.state("f")).To(Equal(state.JobFinished))
		Expect(once.state("h")).To(Equal(state.JobCanceled))
	})
})

// genSteps draws a pipeline of up to a dozen steps of every kind, each
// depends_on naming only earlier keys, so it has no cycle.
func genSteps(t *rapid.T) []dag.Step {
	var keys []string
	next := 0
	var draw func(path string, inGroup bool) dag.Step
	draw = func(path string, inGroup bool) dag.Step {
		kinds := []dag.Kind{dag.Command, dag.Command, dag.Wait, dag.Block, dag.Input, dag.Trigger}
		if !inGroup {
			kinds = append(kinds, dag.Group)
		}
		st := dag.Step{
			Kind:                   rapid.SampledFrom(kinds).Draw(t, "kind"),
			Key:                    fmt.Sprintf("k%d", next),
			Path:                   path,
			AllowDependencyFailure: rapid.Bool().Draw(t, "allow_dependency_failure"),
			CancelOnBuildFailing:   rapid.Bool().Draw(t, "cancel_on_build_failing"),
		}
		next++
		if st.Kind == dag.Wait {
			st.ContinueOnFailure = rapid.Bool().Draw(t, "continue_on_failure")
		}
		if len(keys) > 0 && rapid.IntRange(0, 2).Draw(t, "explicit") == 0 {
			st.ExplicitDependencies = true
			for range rapid.IntRange(0, 2).Draw(t, "deps") {
				st.DependsOn = append(st.DependsOn, dag.Dependency{
					Key:          rapid.SampledFrom(keys).Draw(t, "dep"),
					AllowFailure: rapid.Bool().Draw(t, "allow_failure"),
				})
			}
		}
		if st.Kind == dag.Group {
			for i := range rapid.IntRange(1, 4).Draw(t, "members") {
				st.Steps = append(st.Steps, draw(fmt.Sprintf("%s.steps[%d]", path, i), true))
			}
		}
		keys = append(keys, st.Key)
		return st
	}
	var steps []dag.Step
	for i := range rapid.IntRange(1, 12).Draw(t, "steps") {
		steps = append(steps, draw(fmt.Sprintf("steps[%d]", i), false))
	}
	return steps
}

// behindBlock reports whether a node depends, through any path of
// dependencies and group members, on a blocked job.
func behindBlock(s *sim, from dag.ID) bool {
	seen := map[dag.ID]bool{}
	var visit func(id dag.ID) bool
	visit = func(id dag.ID) bool {
		if seen[id] {
			return false
		}
		seen[id] = true
		if j, ok := s.jobs[id]; ok && j.State == state.JobBlocked {
			return true
		}
		n := s.g.Nodes[id]
		for _, e := range n.Deps {
			if visit(e.To) {
				return true
			}
		}
		for _, m := range n.Members {
			if visit(m) {
				return true
			}
		}
		return false
	}
	return visit(from)
}

var _ = Describe("Random graphs", Label(testsupport.Unit, testsupport.Req(17), testsupport.Op("job.finish")), func() {
	It("bring every job to an end or a block once every runnable job ends, and to an end once every block is unblocked", func() {
		rapid.Check(GinkgoT(), func(t *rapid.T) {
			g, err := dag.New(genSteps(t), nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			s := newSim(g)
			ids := slices.Sorted(maps.Keys(s.jobs))
			exits := []dag.Exit{dag.ExitPassed, dag.ExitFailed, dag.ExitSoftFailed}
			// settle runs every runnable job to an end until none is left.
			settle := func() {
				for range 4 * len(g.Nodes) {
					s.react()
					ran := false
					for _, id := range ids {
						if st := s.jobs[id].State; st == state.JobRunnable || st == state.JobTriggering || st == state.JobCanceling {
							s.run(id, rapid.SampledFrom(exits).Draw(t, "exit"))
							ran = true
						}
					}
					if !ran {
						return
					}
				}
				t.Fatalf("still running after %d rounds", 4*len(g.Nodes))
			}
			settle()
			blocked := false
			for _, id := range ids {
				j := s.jobs[id].State
				switch {
				case state.Job.Terminal(j) && j != state.JobUnblocked:
				case j == state.JobBlocked:
					blocked = true
				case j == state.JobPending || j == state.JobWaiting:
				default:
					t.Fatalf("job %d is %s with nothing left to run", id, j)
				}
			}
			for _, id := range ids {
				if j := s.jobs[id].State; (j == state.JobPending || j == state.JobWaiting) && !behindBlock(s, id) {
					t.Fatalf("job %d is %s, though nothing it depends on is blocked", id, j)
				}
			}
			if blocked {
				if b := s.build.State; b != state.BuildBlocked && b != state.BuildFailed {
					t.Fatalf("a build with a blocked job is %s", b)
				}
			}
			for s.build.State == state.BuildBlocked {
				for _, id := range ids {
					s.apply(id, state.JobUnblock)
				}
				settle()
			}
			if len(ids) == 0 {
				if s.build.State != state.BuildNotRun {
					t.Fatalf("a build without jobs is %s, want not_run", s.build.State)
				}
				return
			}
			failed := false
			for _, id := range ids {
				j := s.jobs[id]
				st := dag.StatusOf(j.State, s.exits[id])
				if s.build.State != state.BuildFailed && !state.Job.Terminal(j.State) {
					t.Fatalf("job %d is %s once every block was unblocked", id, j.State)
				}
				if st == dag.Failed || st == dag.Broken || st == dag.NotRun || st == dag.Canceled {
					failed = true
				}
			}
			want := state.BuildPassed
			if failed {
				want = state.BuildFailed
			}
			if s.build.State != want {
				t.Fatalf("the build is %s, want %s", s.build.State, want)
			}
		})
	})
})
