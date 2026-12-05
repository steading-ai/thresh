package job

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Promise is a failure a running job promised
// (docs/specs/007-job-execution-lifecycle.md "job.promise_failure"): an
// exit status its finish can't improve on.
type Promise struct {
	ExitStatus int
	Reason     string
}

var (
	// ErrInvalid means a request carried a value the operation doesn't
	// take.
	ErrInvalid = errors.New("job: invalid value")
	// ErrConflict means the job promised another exit status already.
	ErrConflict = errors.New("job: another exit status is promised")
)

// MaxPromiseReason is the longest reason a promise keeps, in bytes.
const MaxPromiseReason = 1024

// PromiseFailure records that job jobID, which envID owns, will fail with
// exit status p.ExitStatus, 1 to 255 (Q-007-10). Promising the status it
// promised already succeeds again, in any state, so a retry after a lost
// answer succeeds; another status is ErrConflict. A first promise of a
// job that isn't running is ErrRefused.
func (s *Service) PromiseFailure(ctx context.Context, envID, jobID string, p Promise) error {
	if p.ExitStatus < 1 || p.ExitStatus > 255 {
		return fmt.Errorf("%w: exit_status %d isn't 1 to 255", ErrInvalid, p.ExitStatus)
	}
	if len(p.Reason) > MaxPromiseReason {
		return fmt.Errorf("%w: the reason is %d bytes; at most %d", ErrInvalid, len(p.Reason), MaxPromiseReason)
	}
	for range attempts {
		j, err := s.owned(ctx, envID, jobID)
		if err != nil {
			return err
		}
		if j.Promise != nil {
			if j.Promise.ExitStatus == p.ExitStatus {
				return nil
			}
			return fmt.Errorf("%w: %d", ErrConflict, j.Promise.ExitStatus)
		}
		if j.State != state.JobRunning {
			return ErrRefused
		}
		err = s.Store.Promise(ctx, j, p)
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("job: promise %s: %w", jobID, ErrStale)
}

// kept is the finish job j records for f: f, unless j promised a failure
// that f would improve on. A finish that passed, or that failed with a
// status its step's soft_fail allows while the promised one isn't, records
// the promised status (Q-007-10).
func (s *Service) kept(ctx context.Context, j Job, f Finish) (Finish, error) {
	if j.Promise == nil {
		return f, nil
	}
	promised := strconv.Itoa(j.Promise.ExitStatus)
	code, err := strconv.Atoi(f.ExitStatus)
	if err != nil || code == j.Promise.ExitStatus {
		return f, nil
	}
	if code == 0 {
		f.ExitStatus = promised
		return f, nil
	}
	env, err := s.Store.Env(ctx, j.EnvID)
	if err != nil {
		return Finish{}, err
	}
	c, err := s.Store.Context(ctx, j, env)
	if err != nil {
		return Finish{}, err
	}
	if sf := c.Step.SoftFail; sf.Allows(code) && !sf.Allows(j.Promise.ExitStatus) {
		f.ExitStatus = promised
	}
	return f, nil
}
