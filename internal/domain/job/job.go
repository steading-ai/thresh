// Package job holds the use cases that take a job attempt from
// acquisition to its outcome: acquire, start, state and finish
// (docs/specs/006-job-acquisition.md,
// docs/specs/007-job-execution-lifecycle.md), and the job payload the agent
// runs. The package records state; the effects of a job's transitions are
// the reactor's (docs/adr/0003-events-and-deadlines.md).
package job

import (
	"context"
	"errors"
	"time"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Job is what the use cases read and write of a job attempt.
type Job struct {
	ID         string
	BuildID    string
	StepID     string
	PipelineID string
	QueueID    string
	EnvID      string
	// Attempt counts from 1.
	Attempt  uint64
	Priority int32
	State    state.JobState
	Version  state.Version
	// StartedAt is the started_at the agent reported on its accepted
	// start.
	StartedAt string
	// Finish is its accepted finish.
	Finish *Finish
}

// Finish is a job.finish request (docs/specs/007-job-execution-lifecycle.md
// "Finish request"). Two finishes are the same finish when they are equal.
type Finish struct {
	ExitStatus        string
	Signal            string
	SignalReason      string
	FinishedAt        string
	ChunksFailedCount int
}

// Env is what the use cases read of an environment.
type Env struct {
	ID      string
	JobID   string
	State   state.EnvState
	AgentID string
}

// Pipeline is what the payload needs of a pipeline.
type Pipeline struct {
	ID            string
	Slug          string
	Repository    string
	Provider      string
	DefaultBranch string
}

// Build is what the payload needs of a build.
type Build struct {
	ID      string
	Number  uint64
	Commit  string
	Branch  string
	Message string
}

// Context is what a job's payload is built from besides the job.
type Context struct {
	Pipeline Pipeline
	Build    Build
	Step     pipeline.Step
	// Queue is the queue the job was placed on (internal/domain/targeting).
	Queue     config.Queue
	AgentName string
}

// Fields is what a transition records besides the state. Times are the
// server's receive times; StartedAt and Finish are as the agent reported
// them (Q-007-09).
type Fields struct {
	AcquiredAt time.Time
	// StartedAt and StartReceivedAt are set by an accepted start.
	StartedAt       string
	StartReceivedAt time.Time
	// Finish and FinishReceivedAt are set by an accepted finish.
	Finish           *Finish
	FinishReceivedAt time.Time
}

// Store reads and writes jobs. Every write is conditioned on the job's
// version and fails with ErrStale when the job moved.
type Store interface {
	// Job, Env and Context return an error wrapping ErrNotFound when
	// something they read is missing.
	Job(ctx context.Context, id string) (Job, error)
	Env(ctx context.Context, id string) (Env, error)
	Context(ctx context.Context, j Job, env Env) (Context, error)
	// Acquire moves j to acquired, also conditioned on j's environment
	// being bound, and fails with ErrStale when either moved.
	Acquire(ctx context.Context, j Job, f Fields) error
	// Transition moves j to state to and records f.
	Transition(ctx context.Context, j Job, to state.JobState, f Fields) error
}

// Tokens issues job tokens and spends acquisition tokens: creds.Service.
type Tokens interface {
	IssueJob(ctx context.Context, envID, jobID string) (string, error)
	SpendAcquisitions(ctx context.Context, envID string) error
}

// The use cases' errors.
var (
	ErrNotFound = errors.New("job: not found")
	ErrStale    = errors.New("job: changed")
	// ErrLocked: the job isn't runnable yet; the agent should retry
	// acquire (423).
	ErrLocked = errors.New("job: waiting for its dependencies")
	// ErrNotAcquirable: canceled, ended, or another environment's (422).
	ErrNotAcquirable = errors.New("job: can't be acquired")
	// ErrNotOwner: the credential's environment doesn't own the job.
	ErrNotOwner = errors.New("job: not this environment's job")
	// ErrRefused: the job no longer takes the call, such as a start for
	// a canceled job, or a finish that differs from the accepted one
	// (422).
	ErrRefused = errors.New("job: refused")
)

// attempts bounds the rereads when a job moves under a use case.
const attempts = 5
