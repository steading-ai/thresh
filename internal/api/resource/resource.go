// Package resource converts the domain's builds and jobs to the native
// API's messages, in one place for every service that returns them.
package resource

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Time is t as a timestamp, or nil for the zero time.
func Time(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// Build is b, a build of pipeline slug.
func Build(b observe.Build, slug string) *threshv1.Build {
	return &threshv1.Build{
		BuildId: b.ID, PipelineSlug: slug, Number: int64(b.Number), State: BuildState(b.State),
		Commit: b.Commit, Branch: b.Branch, Message: b.Message, Env: b.Env, CreatedAt: Time(b.CreatedAt),
		StartedAt: Time(b.StartedAt), FinishedAt: Time(b.FinishedAt),
	}
}

// Job is j.
func Job(j observe.Job) *threshv1.Job {
	out := &threshv1.Job{
		JobId: j.ID, BuildId: j.BuildID, StepKey: j.StepKey, Label: j.Label, Type: JobType(j.Type), State: JobState(j.State),
		Attempt: int32(j.Attempt), RetryOf: j.RetryOf, QueueId: j.QueueID, EnvironmentId: j.EnvID,
		StartedAt: Time(j.StartedAt), FinishedAt: Time(j.FinishedAt), WaitReason: j.WaitReason,
		TriggeredBuildId: j.TriggeredBuild, TriggerError: j.TriggerError,
	}
	if j.ExitStatus != nil {
		n := int32(*j.ExitStatus)
		out.ExitStatus = &n
	}
	return out
}

// BuildState is s, or unspecified for a state the API doesn't name.
func BuildState(s state.BuildState) threshv1.BuildState {
	return threshv1.BuildState(threshv1.BuildState_value["BUILD_STATE_"+strings.ToUpper(string(s))])
}

// BuildStateOf is the domain's state s names, or empty for unspecified.
func BuildStateOf(s threshv1.BuildState) state.BuildState {
	if s == threshv1.BuildState_BUILD_STATE_UNSPECIFIED {
		return ""
	}
	return state.BuildState(strings.ToLower(strings.TrimPrefix(s.String(), "BUILD_STATE_")))
}

// JobState is s, or unspecified for a state the API doesn't name.
func JobState(s state.JobState) threshv1.JobState {
	return threshv1.JobState(threshv1.JobState_value["JOB_STATE_"+strings.ToUpper(string(s))])
}

// JobStateOf is the domain's state s names, or empty for unspecified.
func JobStateOf(s threshv1.JobState) state.JobState {
	if s == threshv1.JobState_JOB_STATE_UNSPECIFIED {
		return ""
	}
	return state.JobState(strings.ToLower(strings.TrimPrefix(s.String(), "JOB_STATE_")))
}

// JobType is the type of a job of a step of kind, as internal/pipeline
// names it; an input step's job is a block job.
func JobType(kind string) threshv1.JobType {
	switch kind {
	case "command":
		return threshv1.JobType_JOB_TYPE_COMMAND
	case "wait":
		return threshv1.JobType_JOB_TYPE_WAIT
	case "block", "input":
		return threshv1.JobType_JOB_TYPE_BLOCK
	case "trigger":
		return threshv1.JobType_JOB_TYPE_TRIGGER
	}
	return threshv1.JobType_JOB_TYPE_UNSPECIFIED
}
