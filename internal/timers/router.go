package timers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// MaxDelay is the longest deadline an SQS delay can hold
// (docs/adr/0003-events-and-deadlines.md, "Timers").
const MaxDelay = 15 * time.Minute

// IsSchedulerKind reports whether kind uses Scheduler at any distance:
// those kinds are long and usually end disarmed, so Disarm must be able
// to cancel them (docs/adr/0003-events-and-deadlines.md, the table of
// deadlines). Reconcile, the reconciler's final pass, does too, since a
// one-time schedule armed again replaces itself, so however many checks
// disarm the reconciler, one final pass runs.
func IsSchedulerKind(kind Kind) bool {
	if kind == Reconcile {
		return true
	}
	switch state.TimerKind(kind) {
	case state.JobTimeoutTimer, state.JobExpiryTimer, state.EnvLifetimeTimer, state.BuildLifetimeTimer:
		return true
	}
	return false
}

// Mechanism is how a deadline is armed.
type Mechanism int

// The mechanisms.
const (
	SQSDelay Mechanism = iota
	Scheduler
)

// Route picks the mechanism for a deadline of kind due at, seen at now:
// Scheduler for a Scheduler kind or a deadline beyond MaxDelay, and an SQS
// delay otherwise.
func Route(kind Kind, at, now time.Time) Mechanism {
	if IsSchedulerKind(kind) || at.Sub(now) > MaxDelay {
		return Scheduler
	}
	return SQSDelay
}

// Router arms each deadline through the mechanism Route picks.
type Router struct {
	Scheduler Timers
	Delay     Timers
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ Timers = (*Router)(nil)

func (r *Router) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

// Arm implements Timers.
func (r *Router) Arm(ctx context.Context, kind Kind, entityID string, epoch int64, at time.Time) error {
	if Route(kind, at, r.now()) == Scheduler {
		return r.Scheduler.Arm(ctx, kind, entityID, epoch, at)
	}
	return r.Delay.Arm(ctx, kind, entityID, epoch, at)
}

// Disarm implements Timers. Only a Scheduler kind's schedule is deleted:
// an SQS delay can't be cancelled, and an SQS kind armed beyond MaxDelay
// fires at an epoch the Dispatcher then ignores.
func (r *Router) Disarm(ctx context.Context, kind Kind, entityID string) error {
	if IsSchedulerKind(kind) {
		return r.Scheduler.Disarm(ctx, kind, entityID)
	}
	return r.Delay.Disarm(ctx, kind, entityID)
}

// Handler applies one kind of deadline. Epoch reads the entity's current
// epoch for the kind; Fire applies the deadline's consequence in a write
// conditioned on that epoch, which also moves the epoch on, so a second
// delivery finds it changed.
type Handler struct {
	Epoch func(ctx context.Context, entity string) (int64, error)
	Fire  func(ctx context.Context, f Fired) error
}

// Dispatcher hands Fired messages to the handlers registered for their
// kinds.
type Dispatcher struct {
	handlers   map[Kind]Handler
	Reconciler *Reconciler
	Log        *slog.Logger
}

// Register sets the handler for kind. A handler needs both Epoch and
// Fire.
func (d *Dispatcher) Register(kind Kind, h Handler) {
	if h.Epoch == nil || h.Fire == nil {
		panic(fmt.Sprintf("timers: the handler for %s needs Epoch and Fire", kind))
	}
	if d.handlers == nil {
		d.handlers = map[Kind]Handler{}
	}
	d.handlers[kind] = h
}

// ErrNoHandler is a Fired message of a kind nothing registered.
var ErrNoHandler = errors.New("timers: no handler for this kind")

// Dispatch applies f. A message whose epoch the entity has moved past is
// stale, from an SQS delay that couldn't be cancelled or a deadline
// already applied, and is dropped.
func (d *Dispatcher) Dispatch(ctx context.Context, f Fired) error {
	if f.Kind == Reconcile {
		if d.Reconciler == nil {
			return fmt.Errorf("%w: %s", ErrNoHandler, f.Kind)
		}
		_, err := d.Reconciler.Pass(ctx)
		return err
	}
	h, ok := d.handlers[f.Kind]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNoHandler, f.Kind)
	}
	cur, err := h.Epoch(ctx, f.Entity)
	if err != nil {
		return err
	}
	if cur != f.Epoch {
		return nil
	}
	return h.Fire(ctx, f)
}

// HandleSQS is the timers Lambda's entry point for its queue. A message
// that fails to decode or apply is reported in BatchItemFailures, so only
// it is delivered again.
func (d *Dispatcher) HandleSQS(ctx context.Context, ev events.SQSEvent) (events.SQSEventResponse, error) {
	var resp events.SQSEventResponse
	for _, m := range ev.Records {
		var f Fired
		err := json.Unmarshal([]byte(m.Body), &f)
		if ms, perr := strconv.ParseInt(m.Attributes["SentTimestamp"], 10, 64); perr == nil {
			f.Sent = time.UnixMilli(ms).UTC()
		}
		if err == nil {
			err = d.Dispatch(ctx, f)
		}
		if err != nil {
			if d.Log != nil {
				d.Log.ErrorContext(ctx, "fired deadline failed", "message", m.MessageId, "err", err)
			}
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: m.MessageId})
		}
	}
	return resp, nil
}
