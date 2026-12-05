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
	// start, and StartReceivedAt when the server received it.
	StartedAt       string
	StartReceivedAt time.Time
	// TimeoutMinutes is its effective timeout, set when it is acquired;
	// 0 for none. TimeoutCapMinutes is the lower of its pipeline's and the
	// organization's maximums then, which caps a Rearm; 0 for none.
	TimeoutMinutes    int
	TimeoutCapMinutes int
	// Finish is its accepted finish.
	Finish *Finish
	// Promise is the failure it promised, nil for none.
	Promise *Promise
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
	Timeouts      Timeouts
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
	// AcquiredAt, TimeoutMinutes and TimeoutCapMinutes are set by an
	// accepted acquire.
	AcquiredAt        time.Time
	TimeoutMinutes    int
	TimeoutCapMinutes int
	// StartedAt and StartReceivedAt are set by an accepted start.
	StartedAt       string
	StartReceivedAt time.Time
	// TimeoutDue is when a job that starts with a timeout times out: the
	// due time of the job_timeout deadline the start arms.
	TimeoutDue time.Time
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
	// Retime sets j's timeout to minutes and, when due isn't zero, arms
	// its job_timeout deadline again at due, leaving its state as it is.
	Retime(ctx context.Context, j Job, minutes int, due time.Time) error
	// Promise records p as j's promised failure, leaving its state as it
	// is.
	Promise(ctx context.Context, j Job, p Promise) error
	// CaptureError stores e as one of job jobID's reports. It isn't
	// conditioned on the job's version: it succeeds without storing e
	// when the job has a report with e's key, and fails with ErrQuota when
	// the job has quota reports.
	CaptureError(ctx context.Context, jobID string, e CapturedError, quota int) error
	// CapturedErrors returns job jobID's reports, oldest first.
	CapturedErrors(ctx context.Context, jobID string) ([]CapturedError, error)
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
