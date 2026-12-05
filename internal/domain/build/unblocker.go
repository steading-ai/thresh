package build

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// JobStore reads builds, plans and jobs: items.Builds. Job returns an
// error wrapping ErrNotFound when there is no such job.
type JobStore interface {
	Store
	Job(ctx context.Context, id string) (Job, error)
}

// Unblocker unblocks block and input steps' jobs on the store.
type Unblocker struct {
	Store JobStore
	// Attempts bounds the re-reads after lost races; 10 when zero.
	Attempts int
}

// Unblock unblocks job jobID with values for its step's fields, as
// Unblock decides, and sets the build meta-data they make in the same
// write, with rcpt's receipt for the job's ID. The job's end
// re-evaluates its build, which releases the steps that waited for it.
func (u *Unblocker) Unblock(ctx context.Context, jobID string, values map[string]string, rcpt Receipt[string]) error {
	j, err := u.Store.Job(ctx, jobID)
	if err != nil {
		return err
	}
	attempts := u.Attempts
	if attempts == 0 {
		attempts = 10
	}
	for range attempts {
		s, err := u.Store.Snapshot(ctx, j.BuildID)
		if err != nil {
			return err
		}
		p, err := unblockPlan(s, jobID, values)
		if err != nil {
			return err
		}
		if p.Receipt, err = receipt.For(rcpt, jobID); err != nil {
			return err
		}
		err = u.Store.Write(ctx, p)
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("unblock %s: %w after %d attempts", jobID, ErrStale, attempts)
}

// unblockPlan is the plan that unblocks job jobID of s.
func unblockPlan(s Snapshot, jobID string, values map[string]string) (Plan, error) {
	for id, jobs := range s.Jobs {
		for _, j := range jobs {
			if j.ID != jobID {
				continue
			}
			ub, err := Unblock(s.State, state.Versioned[state.JobState]{State: j.State, Version: j.Version}, s.Graph.Nodes[id], values)
			if err != nil {
				return Plan{}, err
			}
			return Plan{
				BuildID: s.BuildID, Build: state.Versioned[state.BuildState]{State: s.State, Version: s.Version},
				GraphVersion: s.GraphVersion, State: s.State, BlockedState: s.BlockedState, WasBlockedState: s.BlockedState,
				Jobs:     []JobChange{{ID: j.ID, Job: j, From: state.Versioned[state.JobState]{State: j.State, Version: j.Version}, To: ub.Job.State}},
				MetaData: ub.MetaData,
			}, nil
		}
	}
	return Plan{}, fmt.Errorf("job %s isn't its build's latest attempt: %w", jobID, ErrNotBlocked)
}
