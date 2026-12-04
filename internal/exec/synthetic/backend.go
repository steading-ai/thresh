package synthetic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/exec"
)

// Name is the backend's name, which a queue template gives to run its
// environments on it (exec.Template.Backend).
const Name = "synthetic"

// BackendOptions configure a Backend.
type BackendOptions struct {
	// URL is the load driver's control API, such as
	// http://thresh-load:8090.
	URL string
	// Client sends the control API's requests; one with a timeout past
	// Longest when nil.
	Client *http.Client
	// Limits is the driver's rate-limit hint, which its Provision
	// enforces; DefaultLimits when zero.
	Limits exec.Limits
	// Log receives the backend's records.
	Log *slog.Logger
}

// Backend is the synthetic execution backend: it provisions environments
// on a load driver through its control API, and passes the driver's
// lifecycle events to its sink. It passes internal/exec/contract.
type Backend struct {
	o      BackendOptions
	sink   exec.Sink
	cancel context.CancelFunc
	done   chan struct{}
}

var _ exec.Backend = (*Backend)(nil)

// NewBackend returns a backend that takes the driver's events, for every
// environment the driver runs, until Close.
func NewBackend(o BackendOptions, sink exec.Sink) *Backend {
	if o.Client == nil {
		o.Client = &http.Client{Timeout: Longest + 10*time.Second}
	}
	if o.Limits == (exec.Limits{}) {
		o.Limits = DefaultLimits
	}
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	o.URL = strings.TrimSuffix(o.URL, "/")
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{o: o, sink: sink, cancel: cancel, done: make(chan struct{})}
	go b.poll(ctx)
	return b
}

// Close stops taking the driver's events.
func (b *Backend) Close() {
	b.cancel()
	<-b.done
}

// poll takes the driver's events and emits them in order. While the
// driver can't be reached, as in a stack that doesn't run it, it backs
// off to maxBackoff and logs only when it starts and stops failing.
func (b *Backend) poll(ctx context.Context) {
	defer close(b.done)
	backoff, failing := time.Second, false
	for ctx.Err() == nil {
		var evs []exec.Event
		status, err := b.do(ctx, http.MethodGet, pathEvents, nil, &evs)
		if err == nil && status != http.StatusOK {
			err = fmt.Errorf("answered %d", status)
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !failing {
				b.o.Log.Warn("can't take the load driver's events; retrying quietly", "url", b.o.URL, "error", err.Error())
				failing = true
			}
			wait(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		if failing {
			b.o.Log.Info("taking the load driver's events again", "url", b.o.URL)
			backoff, failing = time.Second, false
		}
		for _, ev := range evs {
			b.sink.Emit(ev)
		}
	}
}

// maxBackoff is the longest the backend waits between attempts to reach
// a driver that doesn't answer.
const maxBackoff = 30 * time.Second

func wait(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// Provision implements exec.Backend.
func (b *Backend) Provision(ctx context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	body, err := json.Marshal(spec)
	if err != nil {
		return exec.Handle{}, err
	}
	var h exec.Handle
	var c capacityBody
	status, err := b.do(ctx, http.MethodPost, pathEnvironments, body, func(status int) any {
		if status == http.StatusTooManyRequests {
			return &c
		}
		return &h
	})
	switch {
	case err != nil:
		// The driver unreachable is no capacity for now, not a spec it
		// can never accept.
		return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: time.Second, Reason: "load driver: " + err.Error()}
	case status == http.StatusTooManyRequests:
		return exec.Handle{}, &exec.CapacityError{Retryable: c.Retryable, RetryAfter: time.Duration(c.RetryAfterMS) * time.Millisecond, Reason: c.Reason}
	case status != http.StatusOK:
		return exec.Handle{}, fmt.Errorf("synthetic: the load driver refused environment %s with %d", spec.ID, status)
	}
	return h, nil
}

// Terminate implements exec.Backend.
func (b *Backend) Terminate(ctx context.Context, envID string) error {
	status, err := b.do(ctx, http.MethodDelete, pathEnvironments+"/"+url.PathEscape(envID), nil, nil)
	if err != nil {
		return fmt.Errorf("synthetic: terminating %s: %w", envID, err)
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("synthetic: terminating %s: the load driver answered %d", envID, status)
	}
	return nil
}

// Describe implements exec.Backend.
func (b *Backend) Describe(ctx context.Context, envID string) (exec.Handle, error) {
	var h exec.Handle
	status, err := b.do(ctx, http.MethodGet, pathEnvironments+"/"+url.PathEscape(envID), nil, &h)
	switch {
	case err != nil:
		return exec.Handle{}, fmt.Errorf("synthetic: describing %s: %w", envID, err)
	case status == http.StatusNotFound:
		return exec.Handle{}, exec.ErrUnknown
	case status != http.StatusOK:
		return exec.Handle{}, fmt.Errorf("synthetic: describing %s: the load driver answered %d", envID, status)
	}
	return h, nil
}

// Limits implements exec.Backend.
func (b *Backend) Limits() exec.Limits { return b.o.Limits }

// do sends a control API request and decodes a 2xx or 429 answer into
// out, a value or a func choosing one by status.
func (b *Backend) do(ctx context.Context, method, path string, body []byte, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	r, err := http.NewRequestWithContext(ctx, method, b.o.URL+path, rd)
	if err != nil {
		return 0, err
	}
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	res, err := b.o.Client.Do(r)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if err != nil {
		return res.StatusCode, err
	}
	if choose, ok := out.(func(int) any); ok {
		out = choose(res.StatusCode)
	}
	if out == nil || (res.StatusCode/100 != 2 && res.StatusCode != http.StatusTooManyRequests) {
		return res.StatusCode, nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return res.StatusCode, errors.Join(errors.New("synthetic: decoding the load driver's answer"), err)
	}
	return res.StatusCode, nil
}
