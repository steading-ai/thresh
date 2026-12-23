package exec

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Backend provisions and terminates execution environments, one per job
// attempt (docs/adr/0002-execution-model.md "The execution contract").
// internal/exec/contract is the normative test of what a Backend promises.
//
// A Backend knows nothing about builds, jobs or logs: it starts the agent
// an EnvSpec describes and reports what happens to the environment through
// the Sink it was built with.
type Backend interface {
	// Provision starts the environment spec describes and returns once the
	// backend has accepted the request, not once the environment runs.
	// It is idempotent by spec.ID: a repeat for an environment the backend
	// already knows returns the same Handle and starts nothing.
	//
	// A backend without capacity, or one throttled by its own limits or
	// its provider's, returns a *CapacityError and starts nothing.
	// An environment it accepts but can't start, such as one whose image
	// won't pull, is reported as a Failed event; any other error is for a
	// spec the backend can never accept.
	Provision(ctx context.Context, spec EnvSpec) (Handle, error)
	// Terminate stops an environment. It is idempotent: it succeeds for an
	// environment already terminating, terminated or unknown.
	Terminate(ctx context.Context, envID string) error
	// Describe returns the environment's handle, or ErrUnknown when the
	// backend doesn't know it, as it doesn't once it has reported the
	// environment terminated. The control plane ends an environment whose
	// terminated report it never received by that answer.
	Describe(ctx context.Context, envID string) (Handle, error)
	// Limits is the backend's rate-limit hint, the rate Provision accepts
	// requests at before it returns a *CapacityError.
	Limits() Limits
}

// ErrUnknown is Describe's error for an environment the backend doesn't
// know.
var ErrUnknown = errors.New("exec: unknown environment")

// EnvSpec is what any backend needs to start one environment, and nothing
// backend-specific.
type EnvSpec struct {
	// ID is the environment's ULID and the backend's idempotency key.
	ID string
	// JobID is the job attempt the environment exists for.
	JobID string
	// Queue is the key of the queue whose template the environment came
	// from, which the environment gives its agent as --queue.
	Queue string
	// Template is the queue's environment template.
	Template Template
	// Endpoint is the edge's /v3 URL the agent talks to.
	Endpoint string
	// BootstrapCredential refers to the acquisition token: a secret ARN or
	// parameter name the environment resolves with its own role. It is
	// never the token, so the token never reaches a backend API or a log.
	BootstrapCredential string
	// Env is extra environment variables for the agent.
	Env map[string]string
	// Deadline is when the environment must be gone whatever happens.
	Deadline time.Time
	// Attempt counts the earlier launches of the environment the backend
	// refused for now: a backend whose own idempotency key would answer a
	// new attempt with an earlier refusal keys each attempt apart, while
	// the same attempt delivered again keeps its key.
	Attempt int
}

// Template is what a queue's environments run on.
type Template struct {
	// Backend names the backend the queue's environments run on; empty
	// for the deployment's default. Router dispatches on it.
	Backend string
	// Image is a container image digest or an AMI ID.
	Image     string
	Resources Resources
}

// Resources size an environment.
type Resources struct {
	// MilliCPU is thousandths of a vCPU.
	MilliCPU int
	// MemoryMiB and DiskMiB are mebibytes; DiskMiB is ephemeral disk.
	MemoryMiB int
	DiskMiB   int
	// Arch is the CPU architecture, such as amd64 or arm64.
	Arch string
}

// Handle identifies an environment to the backend that runs it.
type Handle struct {
	EnvID string
	// Ref is the backend's own name for it: a container ID, an instance ID
	// or a task ARN. It is empty until the backend has one.
	Ref string
}

// Limits is a backend's rate-limit hint: a token bucket of Burst requests
// refilling at Rate per second.
type Limits struct {
	Rate  float64
	Burst int
}

// CapacityError is Provision's error when the backend can't start an
// environment now. The scheduler treats it as "try again later", never as
// a failed attempt.
type CapacityError struct {
	// Retryable is false when no amount of waiting will make room, such
	// as a template larger than any quota.
	Retryable bool
	// RetryAfter is how long to wait before trying again.
	RetryAfter time.Duration
	Reason     string
}

func (e *CapacityError) Error() string {
	if e.Retryable {
		return fmt.Sprintf("exec: no capacity, retry after %s: %s", e.RetryAfter, e.Reason)
	}
	return "exec: no capacity: " + e.Reason
}

// EventKind is what happened to an environment.
type EventKind string

// The lifecycle events a backend reports.
const (
	// Launched: the backend created the environment; Event.Ref names it.
	Launched EventKind = "launched"
	// Running: the environment is running the agent's entry point.
	Running EventKind = "running"
	// Exited: the agent or the environment exited with Event.Code.
	Exited EventKind = "exited"
	// Lost: the backend no longer knows the environment, for
	// Event.Reason.
	Lost EventKind = "lost"
	// Interrupted: the backend will reclaim the environment at
	// Event.NoticeAt. It changes no state.
	Interrupted EventKind = "interrupted"
	// Failed: the environment could not be started, for Event.Reason.
	Failed EventKind = "failed"
	// Terminated: the environment is gone after Terminate. It is the last
	// event for the environment.
	Terminated EventKind = "terminated"
)

// Event is one lifecycle event of one environment. Events can arrive late,
// twice or out of order at the control plane, which drops a stale one.
type Event struct {
	EnvID string
	Kind  EventKind
	At    time.Time
	// Ref is the backend's name for the environment, set on Launched.
	Ref string
	// Code is the exit code, set on Exited.
	Code int
	// Reason says why: set on Lost and Failed, and on Exited when the
	// backend knows more than the code, such as running out of memory.
	Reason string
	// NoticeAt is when the backend will reclaim the environment, set on
	// Interrupted.
	NoticeAt time.Time
}

// Sink receives a backend's events. Emit must not block on the backend
// that calls it.
type Sink interface {
	Emit(Event)
}

// SinkFunc adapts a function to a Sink.
type SinkFunc func(Event)

// Emit calls f.
func (f SinkFunc) Emit(e Event) { f(e) }
