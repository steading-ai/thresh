package build

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

var (
	// ErrStale reports a plan computed from versions that are no longer
	// the items'.
	ErrStale = errors.New("build: stale versions")
	// ErrNotFound reports a build, or its graph or a job it names, that
	// doesn't exist.
	ErrNotFound = errors.New("build: not found")
)

// Job is what the evaluation reads of a job's latest attempt.
type Job struct {
	ID string
	// BuildID and StepID are the build and the step it is a job of.
	BuildID string
	StepID  string
	State   state.JobState
	Version state.Version
	// Attempt counts its step's attempts from 1.
	Attempt uint64
	// ExitStatus is a finished job's exit status, as the agent reported
	// it, and Signal and SignalReason its signal and signal reason, empty
	// for none.
	ExitStatus   string
	Signal       string
	SignalReason string
	// AutoRetries counts, for each of its step's automatic retry rules,
	// the retries that rule has made of the step's job before this
	// attempt.
	AutoRetries []int
	// SoftFail is the job's soft_fail, which a matrix combination may set
	// apart from its step's.
	SoftFail *pipeline.SoftFail
	// Unplaced is a job no queue matched yet (internal/domain/targeting):
	// it waits when its dependencies are met, until a queue matches.
	Unplaced bool
	// UploadOrder is the job's place among its build's jobs in the order
	// they were created.
	UploadOrder uint64
	// Priority is the job's priority: its step's, or else its pipeline's.
	Priority int
	// QueueID and PipelineID are where the job runs, and ScheduledAt is
	// its scheduled_at as stored, which orders it among its queue's
	// runnable jobs. CreatedAt is when this attempt was created, from
	// which its expiry runs. A job entering the runnable indexes needs
	// them.
	QueueID     string
	PipelineID  string
	ScheduledAt string
	CreatedAt   time.Time
}

// View is what the reactor's handlers read of a build's change.
type View struct {
	ID         string
	PipelineID string
	State      state.BuildState
	Version    state.Version
	// Cancel is the cancellation recorded on the build, if any.
	Cancel Cancel
	// ParentJob is the trigger step's job that created it, empty for a
	// build nothing triggered.
	ParentJob string
	// Source is how it was created, such as SourceWebhook.
	Source string
	// Commit is the commit it builds.
	Commit string
	// Branch is the branch it builds, and Number its number in its
	// pipeline.
	Branch string
	Number uint64
}

// Snapshot is a build as the evaluation reads it, strongly consistent.
type Snapshot struct {
	BuildID string
	State   state.BuildState
	Version state.Version
	// BlockedState is the build's stored blocked_state.
	BlockedState string
	// CreatedAt is when the build was created, which its lifetime counts
	// from; zero when unknown.
	CreatedAt time.Time
	Graph     *dag.Graph
	// GraphVersion is the version of the stored graph, which a retry
	// moves on when it names a new latest attempt.
	GraphVersion state.Version
	// Jobs are each node's jobs' latest attempts.
	Jobs map[dag.ID][]Job
	// Limited holds the nodes whose steps have a concurrency group, whose
	// ready jobs take state.JobLimit (R15).
	Limited map[dag.ID]bool
	// Retry holds the retry attribute of the nodes whose steps have one.
	Retry map[dag.ID]*pipeline.Retry
}

// JobChange is one job transition a plan writes.
type JobChange struct {
	ID string
	// Job is the job as the snapshot read it.
	Job         Job
	From        state.Versioned[state.JobState]
	To          state.JobState
	BecameReady bool
}

// Plan is what one evaluation writes: its job transitions and the build's
// new state, each conditioned on the version the snapshot read.
type Plan struct {
	BuildID      string
	Build        state.Versioned[state.BuildState]
	GraphVersion state.Version
	// State and BlockedState are the build's state after the plan, and
	// WasBlockedState its blocked_state before.
	State           state.BuildState
	BlockedState    string
	WasBlockedState string
	Jobs            []JobChange
	// Cancel is the cancellation the plan carries out, recorded on each
	// job it moves to canceling or canceled and on the build when the plan
	// moves it to canceling or canceled; nil for an evaluation.
	Cancel *Cancel
	// MetaData is the build meta-data the plan sets, each value under its
	// key, such as an unblocked step's fields.
	MetaData map[string]string
	// Retries are the new attempts the plan creates, each its node's
	// latest in place of the job it retries.
	Retries []Retry
	// Receipt is the idempotency receipt of the call the plan carries
	// out, committed with it; nil for none. A plan that changes nothing
	// else commits it while the build is at the plan's version.
	Receipt idempotency.Write
	// CreatedAt is when the build was created, which a lifetime the plan
	// arms counts from; zero to count from the write.
	CreatedAt time.Time
}

// Receipt returns the idempotency receipt to commit with a write whose
// outcome is T.
type Receipt[T any] = receipt.Func[T]

// Cancel is who canceled and why.
type Cancel struct {
	Reason string
	Actor  string
}

// Empty reports whether the plan changes nothing.
func (p Plan) Empty() bool {
	return len(p.Jobs) == 0 && p.State == p.Build.State && p.BlockedState == p.WasBlockedState && len(p.MetaData) == 0 && len(p.Retries) == 0
}

// Store reads builds and writes plans. Write fails with ErrStale when a
// version it conditions on has moved.
type Store interface {
	Snapshot(ctx context.Context, buildID string) (Snapshot, error)
	Write(ctx context.Context, p Plan) error
}

// Evaluator re-evaluates a build's steps when something they depend on
// changes, such as one of its jobs ending, as docs/dependencies.md states
// the rules.
type Evaluator struct {
	Store Store
	// Attempts bounds the re-reads after lost races; 10 when zero.
	Attempts int
	// NewID names a retry's new job; a ULID when nil.
	NewID func() string
}

// Evaluate re-evaluates buildID: it reads the build, decides every job the
// rules now settle and the build's state, and writes them in one plan. A
// plan that loses a race to another write is read and decided again, and
// so is one that retried jobs, whose new attempts the rules then settle.
func (e *Evaluator) Evaluate(ctx context.Context, buildID string) error {
	attempts := e.Attempts
	if attempts == 0 {
		attempts = 10
	}
	for stale := 0; stale < attempts; {
		s, err := e.Store.Snapshot(ctx, buildID)
		if err != nil {
			return err
		}
		p, err := Decide(s)
		if err != nil {
			return err
		}
		if p.Empty() {
			return nil
		}
		for i := range p.Retries {
			p.Retries[i].ID = newID(e.NewID)
		}
		err = e.Store.Write(ctx, p)
		switch {
		case errors.Is(err, ErrStale):
			stale++
		case err != nil:
			return err
		case len(p.Retries) == 0:
			return nil
		}
	}
	return fmt.Errorf("build %s: %w after %d attempts", buildID, ErrStale, attempts)
}

// newID names a new job by gen, or a ULID when gen is nil.
func newID(gen func() string) string {
	if gen != nil {
		return gen()
	}
	return ids.ULID(time.Now())
}

// live reports whether a build in s releases work.
func live(s state.BuildState) bool { return slices.Contains(LiveStates(), s) }

// LiveStates are the states of a build that hasn't ended or begun to
// cancel: one whose steps the rules still release.
func LiveStates() []state.BuildState {
	return []state.BuildState{state.BuildScheduled, state.BuildRunning, state.BuildFailing, state.BuildBlocked}
}

// Decide plans what the rules decide for s:
//   - a job whose outcome its step's automatic retry rules retry is
//     retried first, and the plan does nothing else, so no decision is
//     made from an outcome a retry supersedes;
//   - each node's decision applies to its pending and waiting jobs, and a
//     Defer to its pending ones alone, so every event is one the job
//     machine accepts;
//   - a ready job whose step has a concurrency group is limited instead;
//   - a ready job that is unplaced waits instead, and stays waiting;
//   - cancel_on_build_failing cancels the node's unfinished jobs;
//   - a step an upload removed has its unfinished jobs canceled;
//   - a build that ends failed cancels the jobs left blocked, or waiting
//     behind them, so no job of an ended build stays unfinished.
//
// A canceling build is only settled, once its jobs have ended through its
// CancelJobs effect, and an ended build is left as it is.
func Decide(s Snapshot) (Plan, error) {
	p := Plan{
		BuildID: s.BuildID, Build: state.Versioned[state.BuildState]{State: s.State, Version: s.Version}, GraphVersion: s.GraphVersion, State: s.State,
		BlockedState: s.BlockedState, WasBlockedState: s.BlockedState,
	}
	if !live(s.State) && s.State != state.BuildCanceling {
		return p, nil
	}
	if live(s.State) {
		if p.Retries = automatic(s); len(p.Retries) > 0 {
			return p, nil
		}
	}
	states := dag.States{}
	for id, jobs := range s.Jobs {
		for _, j := range jobs {
			states[id] = append(states[id], Status(j))
		}
	}
	// A canceling build is evaluated too, though its decisions are
	// ignored: Build derives the state from the evaluation.
	ev, err := dag.Evaluate(s.Graph, states)
	if err != nil {
		return Plan{}, err
	}
	if live(s.State) {
		for id, d := range ev.Decisions {
			for _, j := range s.Jobs[id] {
				if j.State != state.JobPending && (d == dag.Defer || j.State != state.JobWaiting) {
					continue
				}
				event := d.Event()
				switch {
				case d == dag.Ready && j.Unplaced && j.State == state.JobWaiting:
					continue
				case d == dag.Ready && j.Unplaced:
					event = state.JobWait
				case d == dag.Ready && s.Limited[id]:
					event = state.JobLimit
				}
				if err := p.Add(j, event); err != nil {
					return Plan{}, err
				}
			}
		}
		for _, id := range ev.Dropped {
			for _, j := range s.Jobs[id] {
				if Cancelable(j.State) {
					if err := p.Add(j, state.JobCancel); err != nil {
						return Plan{}, err
					}
				}
			}
		}
		for _, id := range ev.Cancel {
			for _, j := range s.Jobs[id] {
				if Cancelable(j.State) {
					if err := p.Add(j, state.JobCancel); err != nil {
						return Plan{}, err
					}
				}
			}
		}
	}
	bs, err := ev.Build(s.State)
	if err != nil {
		return Plan{}, err
	}
	p.State, p.BlockedState = bs.State, bs.BlockedState
	if p.State == state.BuildScheduled && started(s.Jobs) {
		if p.State, _, err = state.Build.Next(p.State, state.BuildStart); err != nil {
			return Plan{}, err
		}
	}
	if state.Build.Terminal(p.State) && !state.Build.Terminal(s.State) {
		decided := map[string]bool{}
		for _, c := range p.Jobs {
			decided[c.ID] = true
		}
		for _, jobs := range s.Jobs {
			for _, j := range jobs {
				if !decided[j.ID] && Cancelable(j.State) {
					if err := p.Add(j, state.JobCancel); err != nil {
						return Plan{}, err
					}
				}
			}
		}
	}
	return p, nil
}

// Cancelable reports whether a job in s takes a cancel: one that hasn't
// ended and isn't being stopped already.
func Cancelable(s state.JobState) bool {
	return !state.Job.Terminal(s) && s != state.JobCanceling && s != state.JobTimingOut
}

// Add adds j's transition on event to the plan.
func (p *Plan) Add(j Job, event state.JobEvent) error {
	from := state.Versioned[state.JobState]{State: j.State, Version: j.Version}
	to, _, err := state.Job.Next(j.State, event)
	if err != nil {
		return fmt.Errorf("build %s: job %s: %w", p.BuildID, j.ID, err)
	}
	p.Jobs = append(p.Jobs, JobChange{
		ID: j.ID, Job: j, From: from, To: to, BecameReady: to == state.JobRunnable,
	})
	return nil
}

// Status maps a job to the status the rules read: its exit status, read
// against its soft_fail, decides a finished job's.
func Status(j Job) dag.Status {
	exit := dag.ExitFailed
	if code, err := strconv.Atoi(j.ExitStatus); err == nil {
		switch {
		case code == 0:
			exit = dag.ExitPassed
		case j.SoftFail.Allows(code):
			exit = dag.ExitSoftFailed
		}
	}
	return dag.StatusOf(j.State, exit)
}

// started reports whether a job of jobs has begun its work: a command
// job running or run, or a trigger step's job creating or having created
// its child build. That moves a scheduled build to running, as
// Buildkite's build starts when its first job does
// (https://buildkite.com/docs/pipelines/configure/defining-steps, started_at).
func started(jobs map[dag.ID][]Job) bool {
	for _, js := range jobs {
		for _, j := range js {
			switch j.State {
			case state.JobRunning, state.JobFinished, state.JobTimingOut, state.JobTimedOut, state.JobTriggering, state.JobTriggered:
				return true
			}
		}
	}
	return false
}
