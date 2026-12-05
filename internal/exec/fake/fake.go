// Package fake is an in-memory execution backend with scripted failures,
// for specs of the code that drives backends. It passes
// internal/exec/contract.
package fake

import (
	"context"
	"fmt"
	"slices"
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
	// DropTerminated terminates the environment without reporting it, as
	// when the backend's report is lost.
	DropTerminated bool
}

// Options configure a Backend.
type Options struct {
	// Limits is the rate-limit hint Provision enforces; DefaultLimits when
	// zero.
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

// Backend is the fake. It queues each event in the call that causes it and
// delivers the queue to its sink in order from its own goroutine, so a sink
// may call back into it. Flush waits for the queue to empty; Close stops
// delivery.
type Backend struct {
	sink   exec.Sink
	limits exec.Limits
	bucket *exec.Bucket
	now    func() time.Time

	mu      sync.Mutex
	envs    map[string]*env
	scripts map[string]Script
	queue   []exec.Event
	wake    chan struct{}
	idle    *sync.Cond
	busy    bool
	closed  bool
}

var _ exec.Backend = (*Backend)(nil)

// DefaultLimits is the rate-limit hint of a Backend configured with none.
var DefaultLimits = exec.Limits{Rate: 2, Burst: 10}

// New returns a Backend that reports events to sink.
func New(sink exec.Sink, o Options) *Backend {
	if o.Limits == (exec.Limits{}) {
		o.Limits = DefaultLimits
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	o.Limits.Burst = max(o.Limits.Burst, 1)
	b := &Backend{
		sink:    sink,
		limits:  o.Limits,
		bucket:  exec.NewBucket(o.Limits, o.Now),
		now:     o.Now,
		envs:    map[string]*env{},
		scripts: map[string]Script{},
		wake:    make(chan struct{}, 1),
	}
	b.idle = sync.NewCond(&b.mu)
	go b.deliver()
	return b
}

// deliver hands queued events to the sink, one at a time, in order.
func (b *Backend) deliver() {
	for range b.wake {
		for {
			b.mu.Lock()
			if len(b.queue) == 0 || b.closed {
				b.busy = false
				b.idle.Broadcast()
				b.mu.Unlock()
				break
			}
			e := b.queue[0]
			b.queue = b.queue[1:]
			b.busy = true
			b.mu.Unlock()
			b.sink.Emit(e)
		}
	}
}

// Flush waits until every event queued so far has reached the sink. A sink
// must not call it.
func (b *Backend) Flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for (len(b.queue) > 0 || b.busy) && !b.closed {
		b.idle.Wait()
	}
}

// Close stops delivering events; those still queued are dropped.
func (b *Backend) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.wake)
		b.idle.Broadcast()
	}
}

// Script makes the environment envID behave as s when it is provisioned.
// It has no effect on an environment already provisioned.
func (b *Backend) Script(envID string, s Script) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.scripts[envID] = s
}

// Provision implements exec.Backend. A repeat for an environment it has,
// even a terminated one, returns the same Handle and starts nothing.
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
		if wait < 0 {
			return exec.Handle{}, &exec.CapacityError{Reason: "rate limit admits no requests"}
		}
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
	if !b.scripts[envID].DropTerminated {
		b.emit(exec.Event{EnvID: envID, Kind: exec.Terminated})
	}
	return nil
}

// Describe implements exec.Backend. A terminated environment is gone, and
// so unknown.
func (b *Backend) Describe(_ context.Context, envID string) (exec.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.envs[envID]
	if !ok || e.state == terminated {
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

// Live returns the IDs of environments not yet terminated, sorted.
func (b *Backend) Live() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var ids []string
	for id, e := range b.envs {
		if e.state != terminated {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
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

// emit queues e for the sink; the caller holds b.mu.
func (b *Backend) emit(e exec.Event) {
	if b.closed {
		return
	}
	e.At = b.now()
	b.queue = append(b.queue, e)
	b.busy = true
	select {
	case b.wake <- struct{}{}:
	default:
	}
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
