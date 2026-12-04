// Package recovery resolves abandoned jobs and lost environments (R21,
// docs/adr/0002-execution-model.md, "The lost rule"): a job its agent
// accepted and never started, one whose agent stopped heartbeating, one
// whose environment ended before a finish was accepted, and an
// environment whose agent never acquired its job. Each is found by a
// deadline (docs/adr/0003-events-and-deadlines.md) or by its
// environment's end. A job that ran, or was acquired, is lost with exit
// status -1, its environment is terminated, and its tokens are revoked,
// through the effects of the job's and the environment's transitions; the
// retry rules then decide whether it is tried again in a new environment
// (internal/domain/build). A job whose environment never acquired it goes
// back to runnable instead, until provision.GiveUpAfter environments have
// ended so, and is then lost.
package recovery

import (
	"context"
	"errors"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Jobs ends jobs lost: job.Service.
type Jobs interface {
	// Lose ends job jobID lost by e while envID holds it, or whatever
	// holds it when envID is empty, and leaves a job in a state e doesn't
	// take as it is.
	Lose(ctx context.Context, jobID, envID string, e state.JobEvent) error
}

// Envs applies environment deadlines: provision.Provisioner.
type Envs interface {
	// Expire applies e, a deadline that fired, to environment id.
	Expire(ctx context.Context, id string, e state.EnvEvent) error
}

// Store reads environments: the provisioner's store.
type Store interface {
	// Env returns an error wrapping provision.ErrNotFound when there is
	// none.
	Env(ctx context.Context, id string) (provision.Env, error)
}

// Service applies the recovery deadlines' consequences.
type Service struct {
	Jobs  Jobs
	Envs  Envs
	Store Store
}

// AcceptedNotStarted loses job jobID, whose agent accepted it and never
// started it.
func (s *Service) AcceptedNotStarted(ctx context.Context, jobID string) error {
	return s.Jobs.Lose(ctx, jobID, "", state.JobAcceptedNotStarted)
}

// HeartbeatLoss loses the job of environment envID, whose agent stopped
// heartbeating, and drains the environment.
func (s *Service) HeartbeatLoss(ctx context.Context, envID string) error {
	env, err := s.Store.Env(ctx, envID)
	if errors.Is(err, provision.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if env.JobID != "" {
		if err := s.Jobs.Lose(ctx, env.JobID, envID, state.JobHeartbeatLoss); err != nil {
			return err
		}
	}
	return s.Envs.Expire(ctx, envID, state.EnvHeartbeatLoss)
}

// AcquireWindow drains environment envID, whose agent didn't acquire its
// job in time, having never registered or never asked for it. Its job,
// still provisioning, goes back to runnable when the environment ends, or
// is given up lost once provision.GiveUpAfter environments have ended so.
func (s *Service) AcquireWindow(ctx context.Context, envID string) error {
	return s.Envs.Expire(ctx, envID, state.EnvAcquireWindow)
}

// TeardownGrace records that environment envID has been draining for its
// teardown grace, whose CallTerminate effect the reactor carries out
// (provision.Provisioner.TerminateDraining).
func (s *Service) TeardownGrace(ctx context.Context, envID string) error {
	return s.Envs.Expire(ctx, envID, state.EnvTeardownGrace)
}

// EnvGone loses the job environment envID holds acquired or running, the
// environment having started draining or ended for a reason other than
// the job's own outcome: its agent exited, the backend lost or terminated
// it, or a deadline drained it. A job that already has an outcome, such as
// the one whose end drained the environment, is left as it is.
func (s *Service) EnvGone(ctx context.Context, envID string) error {
	env, err := s.Store.Env(ctx, envID)
	if errors.Is(err, provision.ErrNotFound) {
		return nil
	}
	if err != nil || env.JobID == "" {
		return err
	}
	return s.Jobs.Lose(ctx, env.JobID, envID, state.JobEnvLost)
}
