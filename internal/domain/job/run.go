package job

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Service runs the use cases.
type Service struct {
	Store  Store
	Tokens Tokens
	Org    Org
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// Minute is how long one minute of a job's timeout lasts; time.Minute
	// when zero. A development stack shortens it so a spec can see a job
	// time out without waiting real minutes (docs/development.md).
	Minute time.Duration
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Acquire gives envID's agent jobID and its payload. A repeat by the
// owner after its job is acquired answers the same job with a new job
// token (R9, Q-014-09); the token of an earlier answer, which its agent
// may never have seen, stays valid until the job's outcome. Acquire spends
// the environment's acquisition token (docs/security.md "Acquisition
// token").
func (s *Service) Acquire(ctx context.Context, envID, jobID string) (Payload, error) {
	for range attempts {
		j, err := s.Store.Job(ctx, jobID)
		if errors.Is(err, ErrNotFound) {
			return Payload{}, ErrNotAcquirable
		}
		if err != nil {
			return Payload{}, err
		}
		env, err := s.Store.Env(ctx, envID)
		if errors.Is(err, ErrNotFound) {
			return Payload{}, ErrNotAcquirable
		}
		if err != nil {
			return Payload{}, err
		}
		if j.EnvID != env.ID || env.JobID != j.ID {
			return Payload{}, ErrNotAcquirable
		}
		switch j.State {
		case state.JobPending, state.JobWaiting, state.JobBlocked, state.JobLimiting, state.JobLimited, state.JobRunnable:
			return Payload{}, ErrLocked
		case state.JobAcquired, state.JobRunning, state.JobTimingOut:
			return s.payload(ctx, j, env)
		case state.JobCanceling:
			// A job canceled before it started is the cancelled job 006
			// refuses; one canceled while running still answers its owner.
			if j.StartedAt == "" {
				return Payload{}, ErrNotAcquirable
			}
			return s.payload(ctx, j, env)
		case state.JobProvisioning:
		default:
			return Payload{}, ErrNotAcquirable
		}
		if env.State != state.EnvBound {
			return Payload{}, ErrNotAcquirable
		}
		// Read what the payload needs before acquiring, so a job missing
		// its context isn't left acquired.
		c, err := s.Store.Context(ctx, j, env)
		if err != nil {
			return Payload{}, err
		}
		j.TimeoutMinutes = EffectiveTimeout(c.Step.TimeoutInMinutes, c.Pipeline.Timeouts, s.Org.Timeouts)
		j.TimeoutCapMinutes = EffectiveTimeout(0, Timeouts{MaximumMinutes: c.Pipeline.Timeouts.MaximumMinutes}, Timeouts{MaximumMinutes: s.Org.Timeouts.MaximumMinutes})
		// Likewise build the payload once, so a job that has none, such as
		// one on a queue with workload identity on a deployment without a
		// credential endpoint, isn't left acquired.
		if _, err := NewPayload(s.Org, j, c, ""); err != nil {
			return Payload{}, err
		}
		err = s.Store.Acquire(ctx, j, Fields{AcquiredAt: s.now(), TimeoutMinutes: j.TimeoutMinutes, TimeoutCapMinutes: j.TimeoutCapMinutes})
		if errors.Is(err, ErrStale) {
			continue
		}
		if err != nil {
			return Payload{}, err
		}
		return s.issue(ctx, j, env, c)
	}
	return Payload{}, fmt.Errorf("job: acquire %s: %w", jobID, ErrStale)
}

func (s *Service) payload(ctx context.Context, j Job, env Env) (Payload, error) {
	c, err := s.Store.Context(ctx, j, env)
	if err != nil {
		return Payload{}, err
	}
	return s.issue(ctx, j, env, c)
}

// issue spends env's acquisition token and issues j's job token, once the
// payload is known to build, and returns the payload. Its check covers a
// repeat acquire, which reaches it without Acquire's check.
func (s *Service) issue(ctx context.Context, j Job, env Env, c Context) (Payload, error) {
	if _, err := NewPayload(s.Org, j, c, ""); err != nil {
		return Payload{}, err
	}
	if err := s.Tokens.SpendAcquisitions(ctx, env.ID); err != nil {
		return Payload{}, err
	}
	token, err := s.Tokens.IssueJob(ctx, env.ID, j.ID)
	if err != nil {
		return Payload{}, err
	}
	return NewPayload(s.Org, j, c, token)
}

// owned reads jobID and checks envID owns it.
func (s *Service) owned(ctx context.Context, envID, jobID string) (Job, error) {
	j, err := s.Store.Job(ctx, jobID)
	if errors.Is(err, ErrNotFound) {
		return Job{}, ErrNotOwner
	}
	if err != nil {
		return Job{}, err
	}
	if j.EnvID == "" || j.EnvID != envID {
		return Job{}, ErrNotOwner
	}
	return j, nil
}

// Start records that the agent started jobID at startedAt. A repeat with
// the same startedAt is accepted again in any later state (R8). A first
// start for a canceling job is refused and ends the job canceled, since
// the agent then abandons it without finishing.
func (s *Service) Start(ctx context.Context, envID, jobID, startedAt string) error {
	for range attempts {
		j, err := s.owned(ctx, envID, jobID)
		if err != nil {
			return err
		}
		switch {
		case j.StartedAt != "":
			if j.StartedAt == startedAt {
				return nil
			}
			return ErrRefused
		case j.State == state.JobAcquired:
			// The timeout counts from the accepted start.
			now := s.now()
			err = s.transition(ctx, j, state.JobStart, Fields{StartedAt: startedAt, StartReceivedAt: now, TimeoutDue: s.timeoutDue(now, j.TimeoutMinutes)})
		case j.State == state.JobCanceling:
			err = s.transition(ctx, j, state.JobStartRefused, Fields{})
			if err == nil {
				return ErrRefused
			}
		default:
			return ErrRefused
		}
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: start %s: %w", jobID, ErrStale)
}

// State is the job's state as the agent reads it: the four states it acts
// on, and running for every other (docs/specs/007-job-execution-lifecycle.md
// "Job state response").
func (s *Service) State(ctx context.Context, envID, jobID string) (state.JobState, error) {
	j, err := s.owned(ctx, envID, jobID)
	if err != nil {
		return "", err
	}
	switch j.State {
	case state.JobCanceling, state.JobCanceled, state.JobTimingOut, state.JobTimedOut:
		return j.State, nil
	}
	return state.JobRunning, nil
}

// Finish accepts the agent's finish, the only thing that completes a job
// (R2). A job that promised a failure records it in place of a finish
// that would improve on it. A repeat identical to the accepted finish is
// accepted again (R8); any other finish of an ended job is refused.
func (s *Service) Finish(ctx context.Context, envID, jobID string, sent Finish) error {
	for range attempts {
		j, err := s.owned(ctx, envID, jobID)
		if err != nil {
			return err
		}
		f, err := s.kept(ctx, j, sent)
		if err != nil {
			return err
		}
		switch j.State {
		case state.JobRunning, state.JobCanceling, state.JobTimingOut:
		default:
			if j.Finish != nil && *j.Finish == f {
				return nil
			}
			return ErrRefused
		}
		err = s.transition(ctx, j, state.JobFinish, Fields{Finish: &f, FinishReceivedAt: s.now()})
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: finish %s: %w", jobID, ErrStale)
}

// TerminationGrace ends job jobID once its termination grace has passed
// without the agent finishing it: a canceling job ends canceled and a
// timing-out one timed out, each with exit status -1, and its end drains
// its environment, which the control plane terminates (R1). The exit
// status is recorded as the job's finish, with no finished_at, so a
// finish the agent sends after it is refused. A job in any other state,
// or gone, is left as it is.
func (s *Service) TerminationGrace(ctx context.Context, jobID string) error {
	for range attempts {
		j, err := s.Store.Job(ctx, jobID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if j.State != state.JobCanceling && j.State != state.JobTimingOut {
			return nil
		}
		err = s.transition(ctx, j, state.JobTerminationGrace, Fields{Finish: &Finish{ExitStatus: GraceExitStatus}, FinishReceivedAt: s.now()})
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: termination grace %s: %w", jobID, ErrStale)
}

// GraceExitStatus is the exit status of a job its termination grace
// ended.
const GraceExitStatus = "-1"

// transition applies e to j and records f.
func (s *Service) transition(ctx context.Context, j Job, e state.JobEvent, f Fields) error {
	to, _, err := state.Job.Next(j.State, e)
	if err != nil {
		return err
	}
	return s.Store.Transition(ctx, j, to, f)
}
