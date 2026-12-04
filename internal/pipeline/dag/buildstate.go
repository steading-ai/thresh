package dag

import (
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// failure reports whether a job's status fails the build. A soft-failed
// job doesn't (soft_fail.md); a canceled one does.
func failure(s Status) bool {
	return s == Failed || s == Broken || s == NotRun || s == Canceled
}

// BuildState is the build state the jobs imply.
type BuildState struct {
	State state.BuildState
	// Events are the build events that bring the build there, in order.
	Events []state.BuildEvent
	// BlockedState is a blocked build's blocked_state: the most severe of
	// its blocked steps', failed then running then passed
	// (step_types/block_step.md).
	BlockedState string
}

// Build derives the state of a build now in cur from the jobs, after the
// decisions are carried out (_build_states.md):
//   - a build whose jobs are unfinished stays scheduled or running, and is
//     failing once a job fails;
//   - a build none of whose jobs is active, with some blocked, is blocked,
//     or failed if a job failed, leaving the blocked jobs and those waiting
//     on them as they are;
//   - a build whose jobs have all ended has passed, or failed if any job
//     failed, even one a dependent allowed (depends_on.md, "Allowing
//     dependency failures").
//
// A failing build stays failing until its jobs end, unless its jobs no
// longer show a failure: it recovers to running and moves on from there.
//
// A build being created schedules, or doesn't run if it has no jobs. A
// canceling build settles once no job is unfinished or blocked. A build
// that has ended stays as it is.
func (e *Evaluation) Build(cur state.BuildState) (BuildState, error) {
	// A job still waiting once no job is active waits, through its
	// dependencies, on a blocked one: Evaluate has decided every job whose
	// dependencies have ended.
	var jobs, active, waiting, blocked int
	fails := false
	severity := ""
	for id, statuses := range e.jobs {
		for _, j := range statuses {
			jobs++
			switch {
			case j == Active || j == Stopping:
				active++
			case unstarted(j):
				waiting++
			case j == Blocked:
				blocked++
				severity = worse(severity, e.g.Nodes[id].BlockedState)
			case failure(j):
				fails = true
			}
		}
	}
	var events []state.BuildEvent
	add := func(ev state.BuildEvent) { events = append(events, ev) }
	switch cur {
	case state.BuildCreating:
		if jobs == 0 {
			add(state.BuildNotRunEvent)
			break
		}
		add(state.BuildSchedule)
		events = append(events, progress(state.BuildScheduled, active, blocked, fails)...)
	case state.BuildCanceling:
		if active == 0 && waiting == 0 && blocked == 0 {
			add(state.BuildJobsSettled)
		}
	case state.BuildBlocked:
		switch {
		case active == 0 && blocked > 0 && !fails:
		case active == 0 && fails:
			add(state.BuildAllDone)
		default:
			add(state.BuildUnblock)
			events = append(events, progress(state.BuildRunning, active, blocked, fails)...)
		}
	case state.BuildFailing:
		if fails {
			events = append(events, progress(cur, active, blocked, fails)...)
			break
		}
		add(state.BuildRecovered)
		events = append(events, progress(state.BuildRunning, active, blocked, fails)...)
	case state.BuildScheduled, state.BuildRunning:
		events = append(events, progress(cur, active, blocked, fails)...)
	}
	next := cur
	for _, ev := range events {
		var err error
		if next, _, err = state.Build.Next(next, ev); err != nil {
			return BuildState{}, fmt.Errorf("dag: deriving the build state from %s: %w", cur, err)
		}
	}
	bs := BuildState{State: next, Events: events}
	if next == state.BuildBlocked {
		bs.BlockedState = severity
		if bs.BlockedState == "" {
			bs.BlockedState = "passed"
		}
	}
	return bs, nil
}

// progress returns the events that move a scheduled, running or failing
// build on.
func progress(cur state.BuildState, active, blocked int, fails bool) []state.BuildEvent {
	switch {
	case active > 0:
		if fails && cur != state.BuildFailing {
			return []state.BuildEvent{state.BuildJobFailed}
		}
		return nil
	case fails:
		return []state.BuildEvent{state.BuildAllDone}
	case blocked > 0:
		return []state.BuildEvent{state.BuildBlock}
	}
	return []state.BuildEvent{state.BuildAllPassed}
}

func worse(a, b string) string {
	order := map[string]int{"": 0, "passed": 1, "running": 2, "failed": 3}
	if order[b] > order[a] {
		return b
	}
	return a
}
