package job

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Timeouts are the default and maximum timeouts, in whole minutes, of the
// command steps of an organization or a pipeline; 0 for none
// (pipelines/configure/build_timeouts.md).
type Timeouts struct {
	DefaultMinutes int
	MaximumMinutes int
}

// EffectiveTimeout is the timeout, in minutes, of a command step whose own
// timeout_in_minutes is step: the step's, else its pipeline's default,
// else the organization's, cut to the lower of the pipeline's and the
// organization's maximums; 0 for none. The organization's are the
// operator's, so a pipeline can lower its jobs' timeouts but never lift
// one past the operator's maximum (R13).
func EffectiveTimeout(step int, pipeline, org Timeouts) int {
	t := step
	if t <= 0 {
		t = pipeline.DefaultMinutes
	}
	if t <= 0 {
		t = org.DefaultMinutes
	}
	for _, maximum := range []int{pipeline.MaximumMinutes, org.MaximumMinutes} {
		if maximum > 0 && (t <= 0 || t > maximum) {
			t = maximum
		}
	}
	return max(t, 0)
}

// timeoutDue is when a job started at started, with a timeout of minutes,
// times out; zero for a job with none.
func (s *Service) timeoutDue(started time.Time, minutes int) time.Time {
	if minutes <= 0 {
		return time.Time{}
	}
	return started.Add(time.Duration(minutes) * cmp.Or(s.Minute, time.Minute))
}

// MaxTimeoutMinutes is the longest timeout a job may be given, a year,
// which keeps its deadline far from the range of a time.Duration.
const MaxTimeoutMinutes = 365 * 24 * 60

// ErrTimeout is returned for a timeout a job can't take: one of less than
// a minute, since a timeout can't be removed, or of more than
// MaxTimeoutMinutes.
var ErrTimeout = fmt.Errorf("job: a timeout must be a whole number of minutes, at least 1 and at most %d", MaxTimeoutMinutes)

// Timeout is the consequence of job jobID's job_timeout deadline: a
// running job moves to timing_out, which job.state reports, so its agent
// stops it and finishes it timed out, and which arms its termination
// grace for an agent that never does (R1, R2). A job in any other state,
// or gone, is left as it is: a job canceled or finished before its
// deadline has nothing left to time out.
func (s *Service) Timeout(ctx context.Context, jobID string) error {
	for range attempts {
		j, err := s.Store.Job(ctx, jobID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if j.State != state.JobRunning {
			return nil
		}
		err = s.transition(ctx, j, state.JobTimeout, Fields{})
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: timeout %s: %w", jobID, ErrStale)
}

// Rearm sets the timeout of job jobID, which envID's agent owns, to
// minutes from its start, cut to the maximums it was acquired under and
// the organization's now, as buildkite-agent job update timeout does
// (pipelines/configure/build_timeouts.md "Updating timeouts during a
// job"). A running job's deadline is armed again at the new time, which
// moves its epoch on, so the timer of the old one is dropped when it
// arrives; an acquired job's is armed at the new time when it starts. A
// job in any other state is refused.
func (s *Service) Rearm(ctx context.Context, envID, jobID string, minutes int) error {
	if minutes < 1 || minutes > MaxTimeoutMinutes {
		return ErrTimeout
	}
	for range attempts {
		j, err := s.owned(ctx, envID, jobID)
		if err != nil {
			return err
		}
		if j.State != state.JobAcquired && j.State != state.JobRunning {
			return ErrRefused
		}
		capped := EffectiveTimeout(minutes, Timeouts{MaximumMinutes: j.TimeoutCapMinutes}, Timeouts{MaximumMinutes: s.Org.Timeouts.MaximumMinutes})
		var due time.Time
		if j.State == state.JobRunning {
			due = s.timeoutDue(j.StartReceivedAt, capped)
		}
		err = s.Store.Retime(ctx, j, capped, due)
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: rearm %s: %w", jobID, ErrStale)
}
