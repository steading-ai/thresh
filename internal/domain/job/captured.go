package job

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// CapturedError is an error report a job or its agent sent
// (docs/specs/007-job-execution-lifecycle.md "job.errors.capture"),
// already redacted by the agent's bootstrap. It is stored, and read
// through the native API; it is never logged.
type CapturedError struct {
	// Key is the report's idempotency_key, which identifies it within its
	// job.
	Key     string
	Code    string
	Message string
	// Timestamp is when the reporter says the error happened, in UTC;
	// zero when it didn't say.
	Timestamp time.Time
	// ReceivedAt is when Thresh received it.
	ReceivedAt time.Time
}

// The bounds of a captured error (Q-007-06).
const (
	// ErrorQuota is the most reports one job stores.
	ErrorQuota = 100
	// MaxErrorKey and MaxErrorCode are the longest idempotency_key and
	// code taken, in bytes, and MaxErrorMessage the longest message.
	MaxErrorKey     = 128
	MaxErrorCode    = 255
	MaxErrorMessage = 8 << 10
)

// ErrQuota means the job stored as many reports as it may.
var ErrQuota = errors.New("job: captured error quota is full")

// CaptureError stores report e of job jobID, which envID owns, in any
// state. A report whose key the job stored already succeeds without
// storing it again; one past the job's ErrorQuota is ErrQuota, after
// which the bootstrap stops sending them. A report that isn't one is
// ErrInvalid.
func (s *Service) CaptureError(ctx context.Context, envID, jobID string, e CapturedError) error {
	if err := capturable(e); err != nil {
		return err
	}
	if _, err := s.owned(ctx, envID, jobID); err != nil {
		return err
	}
	e.ReceivedAt = s.now()
	if !e.Timestamp.IsZero() {
		e.Timestamp = e.Timestamp.UTC()
	}
	return s.Store.CaptureError(ctx, jobID, e, ErrorQuota)
}

func capturable(e CapturedError) error {
	switch {
	case e.Key == "" || len(e.Key) > MaxErrorKey:
		return fmt.Errorf("%w: idempotency_key must be 1 to %d bytes", ErrInvalid, MaxErrorKey)
	case strings.TrimSpace(e.Code) == "" || len(e.Code) > MaxErrorCode || strings.ContainsRune(e.Code, 0):
		return fmt.Errorf("%w: code must be 1 to %d bytes, without NUL", ErrInvalid, MaxErrorCode)
	case strings.TrimSpace(e.Message) == "" || len(e.Message) > MaxErrorMessage || strings.ContainsRune(e.Message, 0):
		return fmt.Errorf("%w: message must be 1 to %d bytes, without NUL", ErrInvalid, MaxErrorMessage)
	}
	return nil
}

// CapturedErrors returns the reports job jobID stored, oldest first, and
// by key among those received in the same millisecond.
func (s *Service) CapturedErrors(ctx context.Context, jobID string) ([]CapturedError, error) {
	return s.Store.CapturedErrors(ctx, jobID)
}
