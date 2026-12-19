package agenthost

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/aws/smithy-go"

	"github.com/steading-ai/thresh/test/load/report"
)

// Retrier calls the native API and Parameter Store on the suite's
// behalf, retrying a call that was throttled or failed in a way another
// attempt can change, with exponential backoff and jitter, and records
// each retry for the report. A deployment with little Lambda concurrency
// throttles under load, and the suite must outlast that, not fail on it.
type Retrier struct {
	// Budget bounds the time one call spends retrying; Base is the first
	// backoff, which doubles up to Max.
	Budget, Base, Max time.Duration
	// Wait waits d or until ctx is done; a timer when nil.
	Wait func(ctx context.Context, d time.Duration) error
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	mu      sync.Mutex
	retries []report.Retry
}

// NewRetrier returns a retrier that gives a call 5 minutes, backing off
// from 500 ms to 30 seconds.
func NewRetrier() *Retrier {
	return &Retrier{Budget: 5 * time.Minute, Base: 500 * time.Millisecond, Max: 30 * time.Second}
}

func (r *Retrier) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Retrier) wait(ctx context.Context, d time.Duration) error {
	if r.Wait != nil {
		return r.Wait(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Do calls f until it succeeds, fails in a way a retry can't change, or
// the budget or ctx runs out, and returns f's last error. call names it
// in the record.
func (r *Retrier) Do(ctx context.Context, call string, f func(context.Context) error) error {
	deadline := r.now().Add(r.Budget)
	backoff := r.Base
	for {
		err := f(ctx)
		if err == nil {
			return nil
		}
		reason := Reason(err)
		if reason == "" || ctx.Err() != nil || !r.now().Before(deadline) {
			return err
		}
		r.mu.Lock()
		r.retries = append(r.retries, report.Retry{At: r.now(), Retried: report.Retried{Call: call, Reason: reason}})
		r.mu.Unlock()
		// Equal jitter, half the backoff and a random part of the other
		// half, so the agents' and the suite's retries don't fall in
		// step. Once ctx is done the call's own last error is returned.
		if r.wait(ctx, backoff/2+rand.N(backoff/2+1)) != nil {
			return err
		}
		backoff = min(2*backoff, r.Max)
	}
}

// Retries are the retries made so far, in order.
func (r *Retrier) Retries() []report.Retry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]report.Retry(nil), r.retries...)
}

// retryable are the Connect codes another attempt can change: what a
// gateway's 429 and 5xx answers and a throttled or failed Lambda become
// (https://connectrpc.com/docs/protocol/#http-to-error-code), and a
// transaction conflict's abort.
var retryable = []connect.Code{connect.CodeUnavailable, connect.CodeResourceExhausted, connect.CodeUnknown, connect.CodeInternal, connect.CodeDeadlineExceeded, connect.CodeAborted}

// throttles are the AWS error codes that say a request was throttled.
var throttles = []string{"ThrottlingException", "Throttling", "TooManyRequestsException", "RequestLimitExceeded", "TooManyUpdates"}

// Reason is why err may be retried, its Connect code or AWS error code,
// or "" when it can't be. An AWS error is retried when it is a throttle
// or AWS's own fault.
func Reason(err error) string {
	var ce *connect.Error
	if errors.As(err, &ce) {
		for _, c := range retryable {
			if ce.Code() == c {
				return c.String()
			}
		}
		return ""
	}
	var api smithy.APIError
	if errors.As(err, &api) && (slices.Contains(throttles, api.ErrorCode()) || api.ErrorFault() == smithy.FaultServer) {
		return api.ErrorCode()
	}
	return ""
}
