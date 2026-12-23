package state

import (
	"fmt"
	"time"
)

// Effect is something the caller must do because of a transition. Effects
// are values: the machines decide them, and the store, reactor and timers
// carry them out.
type Effect interface {
	fmt.Stringer
	effect()
}

// TimerKind names a deadline (docs/adr/0003-events-and-deadlines.md).
type TimerKind string

// The deadlines.
const (
	HeartbeatLossTimer      TimerKind = "heartbeat_loss"
	AcquireWindowTimer      TimerKind = "acquire_window"
	AcceptedNotStartedTimer TimerKind = "accepted_not_started"
	TerminationGraceTimer   TimerKind = "termination_grace"
	TeardownGraceTimer      TimerKind = "teardown_grace"
	JobTimeoutTimer         TimerKind = "job_timeout"
	JobExpiryTimer          TimerKind = "job_expiry"
	EnvLifetimeTimer        TimerKind = "env_lifetime"
	BuildLifetimeTimer      TimerKind = "build_lifetime"
	LaunchRetryTimer        TimerKind = "launch_retry"
)

type (
	// TerminateEnv drains the job's environment, if it has one.
	TerminateEnv struct{}
	// CallTerminate calls the backend's Terminate for this environment.
	CallTerminate struct{}
	// RevokeJobToken revokes the job's job token.
	RevokeJobToken struct{}
	// RevokeAgentToken revokes the environment's agent access token.
	RevokeAgentToken struct{}
	// ReleaseCapacity returns the environment's capacity reservation.
	ReleaseCapacity struct{}
	// ReleaseConcurrency returns the job's concurrency-group slot, if it
	// holds one.
	ReleaseConcurrency struct{}
	// ArmRetryEvaluation asks the retry rules whether the job gets a new
	// attempt.
	ArmRetryEvaluation struct{}
	// NotifyBuild tells the job's build that a job reached a terminal
	// state.
	NotifyBuild struct{}
	// CancelJobs cancels the build's unfinished jobs.
	CancelJobs struct{}
	// PublishBuildFinished announces the build's outcome.
	PublishBuildFinished struct{}
	// RecordInterruption records the backend's interruption notice.
	RecordInterruption struct{}
	// ArmTimer arms a deadline. At is left zero by the machines, because
	// when a deadline falls depends on configuration; the caller fills it.
	ArmTimer struct {
		Kind TimerKind
		At   time.Time
	}
	// DisarmTimer disarms a deadline.
	DisarmTimer struct{ Kind TimerKind }
)

func (TerminateEnv) effect()         {}
func (CallTerminate) effect()        {}
func (RevokeJobToken) effect()       {}
func (RevokeAgentToken) effect()     {}
func (ReleaseCapacity) effect()      {}
func (ReleaseConcurrency) effect()   {}
func (ArmRetryEvaluation) effect()   {}
func (NotifyBuild) effect()          {}
func (CancelJobs) effect()           {}
func (PublishBuildFinished) effect() {}
func (RecordInterruption) effect()   {}
func (ArmTimer) effect()             {}
func (DisarmTimer) effect()          {}

func (TerminateEnv) String() string         { return "TerminateEnv" }
func (CallTerminate) String() string        { return "CallTerminate" }
func (RevokeJobToken) String() string       { return "RevokeJobToken" }
func (RevokeAgentToken) String() string     { return "RevokeAgentToken" }
func (ReleaseCapacity) String() string      { return "ReleaseCapacity" }
func (ReleaseConcurrency) String() string   { return "ReleaseConcurrency" }
func (ArmRetryEvaluation) String() string   { return "ArmRetryEvaluation" }
func (NotifyBuild) String() string          { return "NotifyBuild" }
func (CancelJobs) String() string           { return "CancelJobs" }
func (PublishBuildFinished) String() string { return "PublishBuildFinished" }
func (RecordInterruption) String() string   { return "RecordInterruption" }
func (t ArmTimer) String() string           { return "ArmTimer(" + string(t.Kind) + ")" }
func (t DisarmTimer) String() string        { return "DisarmTimer(" + string(t.Kind) + ")" }

// effects joins effect lists into a new slice.
func effects(lists ...[]Effect) []Effect {
	var out []Effect
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}
