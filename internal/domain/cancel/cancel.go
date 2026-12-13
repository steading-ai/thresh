// Package cancel holds the use cases that cancel a job, a step's jobs or a
// build (R22), following Buildkite's canceling rules
// (pipelines/configure/canceling_builds.md).
//
// A job that hasn't reached an agent is canceled at once. A job an agent
// holds moves to canceling, which arms its termination grace: the agent
// reads canceling from job.state, stops the job and finishes it, which
// ends it canceled, and if no finish arrives in time, the termination
// grace deadline ends it canceled with exit -1. Either way the job's end
// drains its environment, which the control plane then terminates (R1), so
// a cancel never waits on the agent.
//
// A build cancel moves the build to canceling; its CancelJobs effect,
// which the reactor carries out with CancelJobs, cancels its jobs, and the
// build is canceled once all of them have ended.
//
// Every cancel is written as a build plan (build.Store.Write), so a
// runnable job leaves the runnable indexes and its queue's counts in the
// same write, and a cancel that loses a race with another write of the
// build reads it again and decides again.
package cancel

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Store reads builds and jobs and writes plans: items.Builds. Job returns
// an error wrapping build.ErrNotFound when there is no such job.
type Store interface {
	build.Store
	Job(ctx context.Context, id string) (build.Job, error)
}

// Service cancels builds, steps and jobs.
type Service struct {
	Store Store
	// Attempts bounds the re-reads after lost races; 10 when zero.
	Attempts int
}

// CancelJob cancels job id. A job that has ended, or is already being
// stopped, is left as it is, and the call succeeds.
func (s *Service) CancelJob(ctx context.Context, id string, by build.Cancel) error {
	j, err := s.Store.Job(ctx, id)
	if err != nil {
		return err
	}
	if !build.Cancelable(j.State) {
		return nil
	}
	return s.write(ctx, j.BuildID, func(snap build.Snapshot) (build.Plan, error) {
		return plan(snap, by, func(bj build.Job) bool { return bj.ID == id })
	})
}

// CancelStep cancels every job of step stepID in build buildID that
// hasn't ended.
func (s *Service) CancelStep(ctx context.Context, buildID, stepID string, by build.Cancel) error {
	return s.write(ctx, buildID, func(snap build.Snapshot) (build.Plan, error) {
		return plan(snap, by, func(bj build.Job) bool { return bj.StepID == stepID })
	})
}

// CancelBuild moves build buildID to canceling, whose CancelJobs effect
// cancels its jobs, or, while it is still being created, straight to
// canceled with its jobs. A build that has ended, or is already canceling, is
// left as it is, and the call succeeds. rcpt's receipt for the build's
// state after the call is committed with it.
func (s *Service) CancelBuild(ctx context.Context, buildID string, by build.Cancel, rcpt build.Receipt[state.BuildState]) error {
	return s.write(ctx, buildID, func(snap build.Snapshot) (build.Plan, error) {
		p, err := cancelBuild(snap, by)
		if err != nil {
			return build.Plan{}, err
		}
		if rcpt != nil {
			if p.Receipt, err = rcpt(p.State); err != nil {
				return build.Plan{}, err
			}
		}
		return p, nil
	})
}

// cancelBuild is the plan that cancels the build of snap.
func cancelBuild(snap build.Snapshot, by build.Cancel) (build.Plan, error) {
	if state.Build.Terminal(snap.State) || snap.State == state.BuildCanceling {
		return base(snap, by), nil
	}
	to, _, err := state.Build.Next(snap.State, state.BuildCancel)
	if err != nil {
		return build.Plan{}, fmt.Errorf("cancel build %s: %w", snap.BuildID, err)
	}
	// A build canceled outright has no CancelJobs effect, so the plan
	// cancels its jobs itself.
	p := base(snap, by)
	if state.Build.Terminal(to) {
		if p, err = plan(snap, by, func(build.Job) bool { return true }); err != nil {
			return build.Plan{}, err
		}
	}
	p.State = to
	return p, nil
}

// lifetimeCancel is what a build canceled by its lifetime records as its
// cancellation, and on each job its CancelJobs effect cancels.
var lifetimeCancel = build.Cancel{Reason: "the build's lifetime passed"}

// Expire is build buildID's lifetime deadline (state.BuildLifetimeTimer)
// having passed: the build moves to canceling, whose CancelJobs effect
// cancels its jobs, as a cancel does (docs/state-machines.md). A build
// the lifetime doesn't apply to, one that has ended or is canceling, or
// one that is gone, is left as it is.
func (s *Service) Expire(ctx context.Context, buildID string) error {
	err := s.write(ctx, buildID, func(snap build.Snapshot) (build.Plan, error) {
		to, _, err := state.Build.Next(snap.State, state.BuildLifetime)
		if err != nil {
			return base(snap, build.Cancel{}), nil
		}
		p := base(snap, lifetimeCancel)
		p.State = to
		return p, nil
	})
	if errors.Is(err, build.ErrNotFound) {
		return nil
	}
	return err
}

// CancelJobs is a canceling build's CancelJobs effect: it cancels every
// job of build buildID that hasn't ended, recording by, the build's own
// cancellation, on each. It changes nothing for a build that isn't
// canceling.
func (s *Service) CancelJobs(ctx context.Context, buildID string, by build.Cancel) error {
	return s.write(ctx, buildID, func(snap build.Snapshot) (build.Plan, error) {
		if snap.State != state.BuildCanceling {
			return base(snap, by), nil
		}
		return plan(snap, by, func(build.Job) bool { return true })
	})
}

// write decides a plan from the build's snapshot and writes it, deciding
// again from a fresh read when another write got to the build first.
func (s *Service) write(ctx context.Context, buildID string, decide func(build.Snapshot) (build.Plan, error)) error {
	attempts := s.Attempts
	if attempts == 0 {
		attempts = 10
	}
	for range attempts {
		snap, err := s.Store.Snapshot(ctx, buildID)
		if err != nil {
			return err
		}
		p, err := decide(snap)
		if err != nil {
			return err
		}
		if p.Empty() && p.Receipt == nil {
			return nil
		}
		err = s.Store.Write(ctx, p)
		if !errors.Is(err, build.ErrStale) {
			return err
		}
	}
	return fmt.Errorf("cancel build %s: %w after %d attempts", buildID, build.ErrStale, attempts)
}

// base is a plan that leaves snap as it is.
func base(snap build.Snapshot, by build.Cancel) build.Plan {
	p := build.Plan{
		BuildID: snap.BuildID, Build: state.Versioned[state.BuildState]{State: snap.State, Version: snap.Version},
		GraphVersion: snap.GraphVersion, State: snap.State, BlockedState: snap.BlockedState, WasBlockedState: snap.BlockedState,
	}
	if by != (build.Cancel{}) {
		p.Cancel = &by
	}
	return p
}

// plan cancels each job of snap that match selects and takes a cancel.
func plan(snap build.Snapshot, by build.Cancel, match func(build.Job) bool) (build.Plan, error) {
	p := base(snap, by)
	for _, jobs := range snap.Jobs {
		for _, j := range jobs {
			if !match(j) || !build.Cancelable(j.State) {
				continue
			}
			if err := p.Add(j, state.JobCancel); err != nil {
				return build.Plan{}, err
			}
		}
	}
	return p, nil
}
