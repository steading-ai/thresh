// Package timers notices deadlines without polling
// (docs/adr/0003-events-and-deadlines.md, "Timers" and "Reconciler"). A
// deadline is data on the item it guards: a kind, an epoch and a due time.
// Arm asks for a Fired message at the due time, through EventBridge
// Scheduler or an SQS delay; the Dispatcher hands a Fired message to the
// handler registered for its kind only while the epoch still matches the
// item's; and the Reconciler's bounded sweep catches whatever a timer
// missed.
package timers

import (
	"context"
	"time"
)

// Kind names a deadline, as internal/domain/state's TimerKind does.
type Kind string

// Reconcile is the kind of the reconciler's own schedule: its Fired
// message runs a reconciler pass rather than a deadline's handler.
const Reconcile Kind = "reconcile"

// Timers arms and disarms deadlines. Arm is idempotent: arming the same
// kind and entity again replaces what fires, and an older epoch that still
// fires is ignored by the Dispatcher. Disarm is best effort, for the same
// reason.
type Timers interface {
	Arm(ctx context.Context, kind Kind, entityID string, epoch int64, at time.Time) error
	Disarm(ctx context.Context, kind Kind, entityID string) error
}

// Fired is the message a timer delivers when its deadline is due.
type Fired struct {
	Kind   Kind   `json:"kind"`
	Entity string `json:"entity,omitempty"`
	Epoch  int64  `json:"epoch,omitempty"`
	// Sent is when the timers queue took the message, SQS's
	// SentTimestamp, which every delivery of it shares; zero when unknown.
	Sent time.Time `json:"-"`
}
