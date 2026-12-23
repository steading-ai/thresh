package state

import (
	"fmt"
	"time"
)

// Entity names the kind of item a deadline guards.
type Entity string

// The entities deadlines guard.
const (
	EntityBuild       Entity = "build"
	EntityJob         Entity = "job"
	EntityEnvironment Entity = "environment"
)

// Entity is the kind of item a deadline of kind k guards, whose
// deadline.<kind>.epoch and deadline.<kind>.due attributes it is
// (docs/adr/0003-events-and-deadlines.md, the deadline table). A machine's
// transition may arm or disarm a deadline of another entity, as a job's
// acquire disarms its environment's acquire window.
func (k TimerKind) Entity() Entity {
	switch k {
	case HeartbeatLossTimer, AcquireWindowTimer, TeardownGraceTimer, EnvLifetimeTimer, LaunchRetryTimer:
		return EntityEnvironment
	case AcceptedNotStartedTimer, TerminationGraceTimer, JobTimeoutTimer, JobExpiryTimer:
		return EntityJob
	case BuildLifetimeTimer:
		return EntityBuild
	}
	panic(fmt.Sprintf("state: unknown deadline kind %q", string(k)))
}

// EpochAttribute is the attribute holding the deadline's epoch on the item
// it guards: one attribute whose name holds dots, not a nested path.
func (k TimerKind) EpochAttribute() string { return "deadline." + string(k) + ".epoch" }

// DueAttribute is the attribute holding the deadline's due time while it
// is armed.
func (k TimerKind) DueAttribute() string { return "deadline." + string(k) + ".due" }

// OwnDuration reports whether a deadline of kind k takes its duration
// from the item it guards rather than from configuration: a job's timeout
// comes from its step, and an environment's launch retry from the
// backend's refusal. The writer that arms one gives its due time.
func (k TimerKind) OwnDuration() bool { return k == JobTimeoutTimer || k == LaunchRetryTimer }

// FromCreation reports whether a deadline of kind k falls due its
// configured duration after the item's creation rather than after the
// transition that arms it: a job's expiry counts from the job's creation,
// as Buildkite's scheduled job expiration does, and a build's lifetime
// from the build's, which a reopened build arms again
// (docs/adr/0003-events-and-deadlines.md, the deadline table). The writer
// of the transition that arms one gives the creation time.
func (k TimerKind) FromCreation() bool { return k == JobExpiryTimer || k == BuildLifetimeTimer }

// TimerKinds lists every deadline kind.
func TimerKinds() []TimerKind {
	return []TimerKind{
		HeartbeatLossTimer, AcquireWindowTimer, AcceptedNotStartedTimer, TerminationGraceTimer,
		TeardownGraceTimer, JobTimeoutTimer, JobExpiryTimer, EnvLifetimeTimer, BuildLifetimeTimer, LaunchRetryTimer,
	}
}

// Timers are the deadlines one move arms and disarms.
type Timers struct {
	Arm, Disarm []TimerKind
	// Entity is the entity whose machine made the move; Held is only
	// about its kinds.
	Entity Entity
	// Held are the kinds of Entity the item may still hold armed after
	// the move, besides those it arms: those some path to the move's
	// origin arms and doesn't disarm since, and that the move doesn't
	// disarm. A writer that knows only the move doesn't know their due
	// times.
	Held []TimerKind
}

// timersOf collects effects' ArmTimer and DisarmTimer kinds.
func timersOf(effects []Effect) Timers {
	var t Timers
	for _, e := range effects {
		switch e := e.(type) {
		case ArmTimer:
			t.Arm = append(t.Arm, e.Kind)
		case DisarmTimer:
			t.Disarm = append(t.Disarm, e.Kind)
		}
	}
	return t
}

// Timers is what a move from one state to another arms and disarms,
// whichever event made it; a writer that knows only the two states uses
// it. newMachine refuses a table whose events disagree about one pair. A
// move that keeps the state arms and disarms nothing.
func (m *Machine[S, E]) Timers(from, to S) Timers {
	return m.timers[[2]string{string(from), string(to)}]
}

// CreateTimers is what creating an entity in the initial state arms.
func (m *Machine[S, E]) CreateTimers() Timers {
	t := timersOf(m.initialEffects)
	t.Entity = Entity(m.name)
	return t
}

// Deadline is one deadline's attributes on the item it guards. Due is
// zero while the deadline is disarmed.
type Deadline struct {
	Epoch int64
	Due   time.Time
}

// DueLayout is how an item holds a due time: RFC 3339 in UTC with three
// fractional digits (docs/data-model.md "Timestamps").
const DueLayout = "2006-01-02T15:04:05.000Z"
