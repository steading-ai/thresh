package dag_test

import (
	"errors"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// graphOf builds the graph of a pipeline, leaving out the steps whose
// keys are in omit, as if their if were false.
func graphOf(yaml string, omit ...string) *dag.Graph {
	GinkgoHelper()
	p, err := pipeline.Parse(strings.NewReader(yaml))
	Expect(err).NotTo(HaveOccurred())
	Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
	g, err := pipeline.Graph(p, func(st *pipeline.Step) bool {
		for _, k := range omit {
			if st.Key == k {
				return false
			}
		}
		return true
	})
	Expect(err).NotTo(HaveOccurred())
	return g
}

// id returns the ID of the step with key that an upload hasn't removed.
func id(g *dag.Graph, key string) dag.ID {
	GinkgoHelper()
	for _, n := range g.Nodes {
		if n.Key == key && !n.Removed {
			return n.ID
		}
	}
	Fail("no step has key " + key)
	return dag.None
}

// statuses gives each keyed step one job with the status named.
func statuses(g *dag.Graph, by map[string]dag.Status) dag.States {
	GinkgoHelper()
	s := dag.States{}
	for k, st := range by {
		s[id(g, k)] = []dag.Status{st}
	}
	return s
}

func evaluate(g *dag.Graph, by map[string]dag.Status) *dag.Evaluation {
	GinkgoHelper()
	e, err := dag.Evaluate(g, statuses(g, by))
	Expect(err).NotTo(HaveOccurred())
	return e
}

// sim drives a graph's jobs through the real job and build machines, one
// job per step, as the reactor will: after each change it evaluates the
// rules and carries out what they decide.
type sim struct {
	g     *dag.Graph
	jobs  map[dag.ID]state.Versioned[state.JobState]
	exits map[dag.ID]dag.Exit
	build state.Versioned[state.BuildState]
}

func newSim(g *dag.Graph) *sim {
	s := &sim{g: g, jobs: map[dag.ID]state.Versioned[state.JobState]{}, exits: map[dag.ID]dag.Exit{}}
	for _, n := range g.Nodes {
		if n.Kind.HasJobs() {
			s.jobs[n.ID], _ = state.Job.Create()
		}
	}
	s.build, _ = state.Build.Create()
	return s
}

func (s *sim) states() dag.States {
	out := dag.States{}
	for id, j := range s.jobs {
		out[id] = []dag.Status{dag.StatusOf(j.State, s.exits[id])}
	}
	return out
}

// apply sends a job an event, dropping one its state refuses, as a stale
// or repeated event is dropped.
func (s *sim) apply(id dag.ID, e state.JobEvent) {
	next, _, err := state.Job.Apply(s.jobs[id], e)
	var illegal *state.ErrIllegalTransition
	if errors.As(err, &illegal) {
		return
	}
	Expect(err).NotTo(HaveOccurred())
	s.jobs[id] = next
}

// must sends a job an event the rules decided, which its state must
// accept.
func (s *sim) must(id dag.ID, e state.JobEvent) {
	GinkgoHelper()
	next, _, err := state.Job.Apply(s.jobs[id], e)
	Expect(err).NotTo(HaveOccurred(), "the rules decided %s for node %d", e, id)
	s.jobs[id] = next
}

// react evaluates the rules and carries out their decisions, cancels and
// build events.
func (s *sim) react() {
	GinkgoHelper()
	e, err := dag.Evaluate(s.g, s.states())
	Expect(err).NotTo(HaveOccurred())
	for id, d := range e.Decisions {
		s.must(id, d.Event())
	}
	for _, id := range e.Cancel {
		s.must(id, state.JobCancel)
	}
	e, err = dag.Evaluate(s.g, s.states())
	Expect(err).NotTo(HaveOccurred())
	bs, err := e.Build(s.build.State)
	Expect(err).NotTo(HaveOccurred())
	for _, ev := range bs.Events {
		next, _, err := state.Build.Apply(s.build, ev)
		Expect(err).NotTo(HaveOccurred())
		s.build = next
	}
}

// run takes a runnable job through an agent to a finish with exit, a
// triggering one through its child build to a finish with exit, and a
// canceling one to canceled.
func (s *sim) run(id dag.ID, exit dag.Exit) {
	GinkgoHelper()
	switch s.jobs[id].State {
	case state.JobRunnable:
		for _, e := range []state.JobEvent{state.JobReserve, state.JobAcquire, state.JobStart} {
			s.apply(id, e)
		}
		s.exits[id] = exit
		s.apply(id, state.JobFinish)
	case state.JobTriggering:
		s.apply(id, state.JobChildCreated)
		s.exits[id] = exit
		s.apply(id, state.JobChildEnded)
	case state.JobCanceling:
		s.apply(id, state.JobFinish)
	}
}

func (s *sim) state(key string) state.JobState {
	GinkgoHelper()
	return s.jobs[id(s.g, key)].State
}
