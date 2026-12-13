package build

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/pipeline/retry"
)

// Retry is a new attempt of job Of, the Index-th job of node Node, named
// ID. Rule is the automatic retry rule that made it, or -1 for a manual
// retry, which Reason and Actor describe.
type Retry struct {
	Node  dag.ID
	Index int
	Of    Job
	ID    string
	Rule  int
	// Reason and Actor are why and by whom a manual retry was made.
	Reason string
	Actor  string
}

// MaxRetries bounds the retries one plan makes, so its write, three items
// each, fits in one transaction; an evaluation makes the rest in its next
// plan.
const MaxRetries = 30

// automatic lists the retries the automatic rules make of s's latest
// attempts, in node order: those whose outcome a rule retries. A canceled
// job is never retried automatically (pipelines/configure/retry.md).
func automatic(s Snapshot) []Retry {
	var out []Retry
	for _, id := range slices.Sorted(maps.Keys(s.Jobs)) {
		r := s.Retry[id]
		if r == nil || len(r.Automatic) == 0 {
			continue
		}
		for i, j := range s.Jobs[id] {
			o, ok := outcome(j)
			if !ok {
				continue
			}
			if d := retry.Decide(r.Automatic, o, j.AutoRetries); d.Retry && len(out) < MaxRetries {
				out = append(out, Retry{Node: id, Index: i, Of: j, Rule: d.Rule})
			}
		}
	}
	return out
}

// outcome is the outcome the automatic rules read of a job that ended in
// a state they may retry: one that failed, timed out or was lost. A lost
// job, and one whose termination grace ended it, has the exit status -1,
// and a job that timed out has the signal reason cancel when its agent
// reported none, as Buildkite's cancel reason covers timeouts
// (pipelines/configure/retry.md, "signal_reason").
func outcome(j Job) (retry.Outcome, bool) {
	o := retry.Outcome{ExitStatus: cmp.Or(j.ExitStatus, "-1"), Signal: j.Signal, SignalReason: j.SignalReason}
	switch j.State {
	case state.JobFinished:
		return o, o.ExitStatus != "0"
	case state.JobTimedOut:
		o.SignalReason = cmp.Or(o.SignalReason, "cancel")
		return o, true
	case state.JobLost:
		return o, true
	}
	return retry.Outcome{}, false
}

// The errors of a manual retry.
var (
	// ErrNotRetriable reports a job its step doesn't let anyone retry, or
	// one that hasn't ended in a state a retry follows.
	ErrNotRetriable = errors.New("the job can't be retried")
	// ErrSuperseded reports a job a later attempt has already retried.
	ErrSuperseded = errors.New("the job has been retried already")
	// ErrLifetimeReached reports a job whose build has reached its
	// maximum lifetime, which is ErrBuildEnded too.
	ErrLifetimeReached = fmt.Errorf("%w: it has reached its maximum lifetime", ErrBuildEnded)
)

// Retrier retries jobs on request (pipelines/configure/retry.md "Manual
// retry attributes").
type Retrier struct {
	Store JobStore
	// Attempts bounds the re-reads after lost races; 10 when zero.
	Attempts int
	// NewID names the new job; a ULID when nil.
	NewID func() string
	// Lifetime is the deployment's build lifetime, after whose end since
	// a build's creation its jobs aren't retried; zero for none.
	Lifetime time.Duration
	// Now is the clock the lifetime is read against; time.Now when nil.
	Now func() time.Time
}

// Retry makes a new attempt of job jobID, the latest of its step's, which
// has ended, recording reason and actor on it. A build that ended passed
// or failed is reopened, running again until the evaluation its retry
// starts decides it anew, as Buildkite returns it to a state that isn't
// terminal (pipelines/configure/defining_steps.md "Build timestamps").
// Each job of the build a failed dependency skipped is reopened too, for
// that evaluation to decide again.
// It refuses a job of a build that is being canceled or ended otherwise,
// or that has reached its lifetime (ErrLifetimeReached), one whose step's
// retry.manual doesn't allow it, with the step's reason, and a passed job
// unless permit_on_passed allows it. It commits rcpt's receipt for the
// new job's ID with it, and returns that ID.
func (r *Retrier) Retry(ctx context.Context, jobID, reason, actor string, rcpt Receipt[string]) (string, error) {
	j, err := r.Store.Job(ctx, jobID)
	if err != nil {
		return "", err
	}
	attempts := cmp.Or(r.Attempts, 10)
	for range attempts {
		s, err := r.Store.Snapshot(ctx, j.BuildID)
		if err != nil {
			return "", err
		}
		p := Plan{
			BuildID: s.BuildID, Build: state.Versioned[state.BuildState]{State: s.State, Version: s.Version}, GraphVersion: s.GraphVersion,
			State: s.State, BlockedState: s.BlockedState, WasBlockedState: s.BlockedState, CreatedAt: s.CreatedAt,
		}
		if r.Lifetime > 0 && !s.CreatedAt.IsZero() && !r.now().Before(s.CreatedAt.Add(r.Lifetime)) {
			return "", fmt.Errorf("retry job %s: %w", jobID, ErrLifetimeReached)
		}
		rt, err := manual(s, jobID)
		if err != nil {
			return "", err
		}
		if reopenable(s.State) {
			// A running build is blocked on nothing until its evaluation
			// finds a block step waiting again.
			p.State, p.BlockedState = state.BuildRunning, ""
		}
		for _, id := range slices.Sorted(maps.Keys(s.Jobs)) {
			for _, j := range s.Jobs[id] {
				if j.State == state.JobSkipped {
					if err := p.Add(j, state.JobReopen); err != nil {
						return "", err
					}
				}
			}
		}
		rt.ID, rt.Reason, rt.Actor = newID(r.NewID), reason, actor
		p.Retries = []Retry{rt}
		if p.Receipt, err = receipt.For(rcpt, rt.ID); err != nil {
			return "", err
		}
		err = r.Store.Write(ctx, p)
		if errors.Is(err, ErrStale) {
			continue
		}
		// The new attempt is pending until the build's evaluation, which
		// its insert starts, releases it.
		return rt.ID, err
	}
	return "", fmt.Errorf("retry job %s: %w after %d attempts", jobID, ErrStale, attempts)
}

func (r *Retrier) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

// reopenable reports whether a build in s is reopened by a retry.
func reopenable(s state.BuildState) bool {
	to, _, err := state.Build.Next(s, state.BuildReopen)
	return err == nil && to == state.BuildRunning
}

// manual decides a manual retry of job jobID in s.
func manual(s Snapshot, jobID string) (Retry, error) {
	if !live(s.State) && !reopenable(s.State) {
		return Retry{}, ErrBuildEnded
	}
	for _, id := range slices.Sorted(maps.Keys(s.Jobs)) {
		for i, j := range s.Jobs[id] {
			if j.ID != jobID {
				continue
			}
			if err := manuallyRetriable(s.Retry[id], j); err != nil {
				return Retry{}, fmt.Errorf("job %s: %w", jobID, err)
			}
			return Retry{Node: id, Index: i, Of: j, Rule: -1}, nil
		}
	}
	return Retry{}, fmt.Errorf("job %s: %w", jobID, ErrSuperseded)
}

// manuallyRetriable reports why j can't be retried by hand under its
// step's retry attribute r, if it can't.
func manuallyRetriable(r *pipeline.Retry, j Job) error {
	switch j.State {
	case state.JobFinished, state.JobCanceled, state.JobTimedOut, state.JobLost, state.JobExpired:
	default:
		return fmt.Errorf("%w: it is %s", ErrNotRetriable, j.State)
	}
	m := pipeline.ManualRetry{Allowed: true}
	if r != nil && r.Manual != nil {
		m = *r.Manual
	}
	switch {
	case !m.Allowed && m.Reason != "":
		return fmt.Errorf("%w: %s", ErrNotRetriable, m.Reason)
	case !m.Allowed:
		return fmt.Errorf("%w: its step's retry.manual doesn't allow it", ErrNotRetriable)
	case j.State == state.JobFinished && j.ExitStatus == "0" && !m.PermitOnPassed:
		return fmt.Errorf("%w: it passed, and its step's retry.manual doesn't permit_on_passed", ErrNotRetriable)
	}
	return nil
}
