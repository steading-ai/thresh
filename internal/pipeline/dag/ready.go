package dag

import (
	"slices"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Status is where a job stands, as the rules see it.
type Status string

// The statuses.
const (
	// Unstarted is a pending or waiting job, whose next state the rules
	// decide.
	Unstarted Status = "unstarted"
	// Active is a job the rules have released and that hasn't ended.
	Active Status = "active"
	// Blocked is a block or input step's job waiting to be unblocked.
	Blocked    Status = "blocked"
	Passed     Status = "passed"
	SoftFailed Status = "soft_failed"
	// Failed is a job that ran and failed, timed out, was lost, or expired
	// before it ran.
	Failed Status = "failed"
	// Broken is a job whose step can't run.
	Broken Status = "broken"
	// NotRun is a job a failed or canceled dependency stopped.
	NotRun   Status = "not_run"
	Canceled Status = "canceled"
)

// Exit is how a finished job's command ended.
type Exit int

// The exits.
const (
	ExitPassed Exit = iota
	ExitFailed
	// ExitSoftFailed is a non-zero exit the step's soft_fail allows,
	// which counts as passed (soft_fail.md).
	ExitSoftFailed
)

// StatusOf returns the status of a job in state s; exit matters only to a
// finished job.
func StatusOf(s state.JobState, exit Exit) Status {
	switch s {
	case state.JobPending, state.JobWaiting:
		return Unstarted
	case state.JobBlocked:
		return Blocked
	case state.JobUnblocked:
		return Passed
	case state.JobFinished:
		switch exit {
		case ExitPassed:
			return Passed
		case ExitSoftFailed:
			return SoftFailed
		}
		return Failed
	case state.JobTimedOut, state.JobLost, state.JobExpired:
		return Failed
	case state.JobCanceled:
		return Canceled
	case state.JobSkipped:
		return NotRun
	case state.JobBroken:
		return Broken
	}
	return Active
}

// States holds the statuses of each node's jobs. A node with jobs that has
// no entry has one unstarted job.
type States map[ID][]Status

// Decision is what happens next to a node's unstarted jobs.
type Decision string

// The decisions.
const (
	// Waiting: a dependency hasn't finished.
	Waiting Decision = "waiting"
	// Ready: every dependency is satisfied, so the job may run.
	Ready Decision = "ready"
	// Blocking: every dependency is satisfied and the step is a block or
	// input step, which waits to be unblocked.
	Blocking Decision = "blocking"
	// DependencyFailed: a dependency failed, didn't run or was canceled,
	// and nothing allows it.
	DependencyFailed Decision = "dependency_failed"
)

// Event returns the job event that carries out d. A ready job whose step
// has a concurrency group takes state.JobLimit instead (R15).
func (d Decision) Event() state.JobEvent {
	switch d {
	case Ready:
		return state.JobDependenciesMet
	case Blocking:
		return state.JobBlock
	case DependencyFailed:
		return state.JobDependencyFailed
	}
	return state.JobWait
}

// outcome is how a node turned out, as its dependents see it.
type outcome int

const (
	pending outcome = iota
	passed
	failed
	notRun
	canceled
)

// Evaluation is what the rules decide for a graph's jobs.
type Evaluation struct {
	// Decisions holds a decision for each node with an unstarted job.
	Decisions map[ID]Decision
	// Cancel lists the nodes whose unfinished jobs are canceled because
	// the build is failing and their step sets cancel_on_build_failing
	// (command_step.md, "Fast-fail running jobs"). Such a node has no
	// decision.
	Cancel []ID

	jobs map[ID][]Status
	g    *Graph
}

// Evaluate applies the rules to g's jobs. It decides every node in one
// pass, so a failure stops all the steps downstream of it at once, and a
// job it cancels counts as canceled for the steps after it.
func Evaluate(g *Graph, s States) (*Evaluation, error) {
	order, err := g.sort()
	if err != nil {
		return nil, err
	}
	e := &Evaluation{Decisions: map[ID]Decision{}, jobs: map[ID][]Status{}, g: g}
	// A build is failing once a job has failed; nothing this pass decides
	// can fail one that the jobs given haven't already.
	failing := false
	for _, jobs := range s {
		failing = failing || slices.ContainsFunc(jobs, failure)
	}
	out := make([]outcome, len(g.Nodes))
	for _, id := range order {
		n := &g.Nodes[id]
		switch n.Kind {
		case Group:
			out[id] = aggregate(func(yield func(outcome) bool) {
				for _, m := range n.Members {
					if !yield(out[m]) {
						return
					}
				}
			})
		case Wait:
			out[id] = waitOutcome(n, out)
		default:
			jobs := s[id]
			if len(jobs) == 0 {
				jobs = []Status{Unstarted}
			}
			jobs = append([]Status(nil), jobs...)
			if failing && n.CancelOnBuildFailing && unfinished(jobs) {
				e.Cancel = append(e.Cancel, id)
				for j := range jobs {
					if jobs[j] == Unstarted {
						jobs[j] = Canceled
					}
				}
			}
			if i := indexOf(jobs, Unstarted); i >= 0 {
				d := decide(n, out)
				e.Decisions[id] = d
				for j := i; j < len(jobs); j++ {
					if jobs[j] == Unstarted {
						jobs[j] = after(d)
					}
				}
			}
			e.jobs[id] = jobs
			out[id] = jobOutcome(jobs)
		}
	}
	return e, nil
}

func indexOf(jobs []Status, s Status) int {
	for i, j := range jobs {
		if j == s {
			return i
		}
	}
	return -1
}

// after is an unstarted job's status once d is carried out.
func after(d Decision) Status {
	switch d {
	case Ready:
		return Active
	case Blocking:
		return Blocked
	case DependencyFailed:
		return NotRun
	}
	return Unstarted
}

// decide applies depends_on.md's rules to a step's dependencies: a passed
// dependency is satisfied; a failed one, or one that didn't run, is
// satisfied only if the edge allows failure; a canceled one never is.
func decide(n *Node, out []outcome) Decision {
	stopped := false
	for _, e := range n.Deps {
		switch out[e.To] {
		case pending:
			return Waiting
		case canceled:
			stopped = true
		case failed, notRun:
			if !e.AllowFailure {
				stopped = true
			}
		}
	}
	switch {
	case stopped:
		return DependencyFailed
	case n.Kind == Block || n.Kind == Input:
		return Blocking
	}
	return Ready
}

// waitOutcome derives a wait step's outcome from its dependencies. With
// continue_on_failure it passes a dependency that failed, but not one that
// was canceled or didn't run (step_types/wait_step.md, "Continuing on
// failure").
func waitOutcome(n *Node, out []outcome) outcome {
	stopped := false
	for _, e := range n.Deps {
		switch out[e.To] {
		case pending:
			return pending
		case canceled:
			stopped = true
		case failed:
			if !e.AllowFailure && !n.ContinueOnFailure {
				stopped = true
			}
		case notRun:
			if !e.AllowFailure {
				stopped = true
			}
		}
	}
	if stopped {
		return notRun
	}
	return passed
}

// jobOutcome is a node's outcome from its jobs': pending until every job
// ends, then the worst of them.
func jobOutcome(jobs []Status) outcome {
	return aggregate(func(yield func(outcome) bool) {
		for _, j := range jobs {
			var o outcome
			switch j {
			case Passed, SoftFailed:
				o = passed
			case Failed, Broken:
				o = failed
			case NotRun:
				o = notRun
			case Canceled:
				o = canceled
			default:
				o = pending
			}
			if !yield(o) {
				return
			}
		}
	})
}

// aggregate is pending if any outcome is, and otherwise the worst: canceled,
// then failed, then not run, then passed. No outcomes pass.
func aggregate(outcomes func(func(outcome) bool)) outcome {
	worst := passed
	for o := range outcomes {
		if o == pending {
			return pending
		}
		if rank(o) > rank(worst) {
			worst = o
		}
	}
	return worst
}

func rank(o outcome) int {
	switch o {
	case canceled:
		return 3
	case failed:
		return 2
	case notRun:
		return 1
	}
	return 0
}

func unfinished(jobs []Status) bool {
	for _, j := range jobs {
		if j == Unstarted || j == Active {
			return true
		}
	}
	return false
}
