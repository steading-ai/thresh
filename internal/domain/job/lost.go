package job

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// LostExitStatus is the exit status of a job that became lost: its agent
// stopped reporting, or its environment ended, before a finish was
// accepted (docs/adr/0002-execution-model.md, "The lost rule").
const LostExitStatus = "-1"

// Lose ends job jobID lost by e, a deadline that fired or its
// environment's end, recording the exit status -1 and no signal reason.
// When envID isn't empty, only a job envID holds is lost, so a late event
// of an environment the job no longer runs in changes nothing. A job in a
// state e doesn't take, such as one whose finish was accepted, is left as
// it is: the write is conditioned on the state and version Lose read.
func (s *Service) Lose(ctx context.Context, jobID, envID string, e state.JobEvent) error {
	for range attempts {
		j, err := s.Store.Job(ctx, jobID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if envID != "" && j.EnvID != envID {
			return nil
		}
		if _, _, err := state.Job.Next(j.State, e); err != nil {
			return nil
		}
		err = s.transition(ctx, j, e, Fields{Finish: &Finish{ExitStatus: LostExitStatus}, FinishReceivedAt: s.now()})
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: lose %s: %w", jobID, ErrStale)
}
