// Package fake is an in-memory execution backend with scripted failures,
// for specs of the code that drives backends. It passes
// internal/exec/contract.
package fake

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/exec"
)

// Script makes one environment misbehave.
type Script struct {
	// ProvisionErr is returned by Provision, which then starts nothing.
	ProvisionErr error
	// FailReason, when set, makes the environment fail to launch.
	FailReason string
	// StayBooting keeps the environment launched and never running.
	StayBooting bool
}

// Options configure a Backend.
type Options struct {
	// Limits is the rate-limit hint Provision enforces; 2 per second with
	// a burst of 10 when zero.
	Limits exec.Limits
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

type state int

const (
	booting state = iota
	running
	ended // exited, lost or failed
	terminated
)

type env struct {
	handle exec.Handle
	state  state
}

// Backend is the fake. It emits each event synchronously, inside the call
// that causes it, so its sink must not call back into it.
type Backend struct {
	sink   exec.Sink
	limits exec.Limits
	bucket *exec.Bucket
	now    func() time.Time

	mu      sync.Mutex
	envs    map[string]*env
	scripts map[string]Script
}

var _ exec.Backend = (*Backend)(nil)

// New returns a Backend that reports events to sink.
func New(sink exec.Sink, o Options) *Backend {
	if o.Limits == (exec.Limits{}) {
		o.Limits = exec.Limits{Rate: 2, Burst: 10}
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Backend{
		sink:    sink,
		limits:  o.Limits,
		bucket:  exec.NewBucket(o.Limits, o.Now),
		now:     o.Now,
		envs:    map[string]*env{},
		scripts: map[string]Script{},
	}
}

// Script makes the environment envID behave as s when it is provisioned.
func (b *Backend) Script(envID string, s Script) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.scripts[envID] = s
}

// Provision implements exec.Backend.
func (b *Backend) Provision(_ context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e, ok := b.envs[spec.ID]; ok {
		return e.handle, nil
	}
	s := b.scripts[spec.ID]
	if s.ProvisionErr != nil {
		return exec.Handle{}, s.ProvisionErr
	}
	if ok, wait := b.bucket.Take(); !ok {
		return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: wait, Reason: "rate limited"}
	}
	e := &env{handle: exec.Handle{EnvID: spec.ID}}
	b.envs[spec.ID] = e
	if s.FailReason != "" {
		e.state = ended
		b.emit(exec.Event{EnvID: spec.ID, Kind: exec.Failed, Reason: s.FailReason})
		return e.handle, nil
	}
	e.handle.Ref = "fake-" + spec.ID
	b.emit(exec.Event{EnvID: spec.ID, Kind: exec.Launched, Ref: e.handle.Ref})
	if !s.StayBooting {
		e.state = running
		b.emit(exec.Event{EnvID: spec.ID, Kind: exec.Running})
	}
	return e.handle, nil
}

// Terminate implements exec.Backend.
func (b *Backend) Terminate(_ context.Context, envID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.envs[envID]
	if !ok || e.state == terminated {
		return nil
	}
	e.state = terminated
	b.emit(exec.Event{EnvID: envID, Kind: exec.Terminated})
	return nil
}

// Describe implements exec.Backend.
func (b *Backend) Describe(_ context.Context, envID string) (exec.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.envs[envID]
	if !ok {
		return exec.Handle{}, exec.ErrUnknown
	}
	return e.handle, nil
}

// Limits implements exec.Backend.
func (b *Backend) Limits() exec.Limits { return b.limits }

// Exit makes a launched environment's agent exit with code.
func (b *Backend) Exit(envID string, code int) error {
	return b.end(envID, exec.Event{Kind: exec.Exited, Code: code})
}

// Lose makes the backend lose a launched environment, for reason.
func (b *Backend) Lose(envID, reason string) error {
	return b.end(envID, exec.Event{Kind: exec.Lost, Reason: reason})
}

// Interrupt gives notice that a launched environment will be reclaimed at
// noticeAt.
func (b *Backend) Interrupt(envID string, noticeAt time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.live(envID)
	if err != nil {
		return err
	}
	b.emit(exec.Event{EnvID: e.handle.EnvID, Kind: exec.Interrupted, NoticeAt: noticeAt})
	return nil
}

// Live returns the IDs of environments not yet terminated.
func (b *Backend) Live() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var ids []string
	for id, e := range b.envs {
		if e.state != terminated {
			ids = append(ids, id)
		}
	}
	return ids
}

func (b *Backend) end(envID string, ev exec.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.live(envID)
	if err != nil {
		return err
	}
	e.state = ended
	ev.EnvID = envID
	b.emit(ev)
	return nil
}

// live returns a launched environment that hasn't ended.
func (b *Backend) live(envID string) (*env, error) {
	e, ok := b.envs[envID]
	switch {
	case !ok:
		return nil, fmt.Errorf("fake: %s: %w", envID, exec.ErrUnknown)
	case e.state == ended || e.state == terminated:
		return nil, fmt.Errorf("fake: %s has ended", envID)
	}
	return e, nil
}

func (b *Backend) emit(e exec.Event) {
	e.At = b.now()
	b.sink.Emit(e)
}

// Clock is a manual clock for Options.Now.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

// NewClock returns a Clock reading t.
func NewClock(t time.Time) *Clock { return &Clock{t: t} }

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}
