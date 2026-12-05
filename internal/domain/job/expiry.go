package job

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Expire is the consequence of job jobID's job_expiry deadline: a job
// still runnable, which no environment has acquired since its creation,
// is expired, which fails its build as Buildkite's scheduled job
// expiration does (pipelines/configure/build_timeouts.md "Scheduled job
// expiration", R15). A job in any other state, or gone, is left as it
// is: one being provisioned may yet be acquired, and if it returns to
// runnable instead its requeue arms the expiry again at the same due
// time. A runnable job holds no capacity, so expiring it releases none.
func (s *Service) Expire(ctx context.Context, jobID string) error {
	for range attempts {
		j, err := s.Store.Job(ctx, jobID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if j.State != state.JobRunnable {
			return nil
		}
		err = s.transition(ctx, j, state.JobExpire, Fields{})
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: expire %s: %w", jobID, ErrStale)
}
