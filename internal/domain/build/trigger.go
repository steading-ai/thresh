package build

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// SourceTrigger is the source of a build a trigger step created, as
// Buildkite names it (build.source).
const SourceTrigger = "trigger_job"

// SourceWebhook is the source of a build a GitHub webhook delivery
// submitted, as Buildkite names it (build.source).
const SourceWebhook = "webhook"

// DefaultTriggerDepth is how many triggered builds deep a chain may go
// when the deployment sets no limit: a pipeline that triggers itself
// stops there.
const DefaultTriggerDepth = 10

// The variables a triggered build's environment carries
// (pipelines/configure/environment_variables.md).
const (
	EnvTriggeredFromBuildID           = "BUILDKITE_TRIGGERED_FROM_BUILD_ID"
	EnvTriggeredFromBuildNumber       = "BUILDKITE_TRIGGERED_FROM_BUILD_NUMBER"
	EnvTriggeredFromBuildPipelineSlug = "BUILDKITE_TRIGGERED_FROM_BUILD_PIPELINE_SLUG"
)

// EnvPullRequest is the variable that names the pull request a build is
// for, or is "false" for one no pull request started
// (pipelines/configure/environment_variables.md).
const EnvPullRequest = "BUILDKITE_PULL_REQUEST"

// PullRequest reports whether a build submitted with env is for a pull
// request: whether its EnvPullRequest is set and not "false".
func PullRequest(env map[string]string) bool {
	pr := env[EnvPullRequest]
	return pr != "" && pr != "false"
}

// Origin is the branch of the build that began a chain of triggered
// builds, and whether a pull request started that build: a build's own for
// one nothing triggered, and its parent's origin for a triggered build. A
// trigger step names any branch, commit and environment for the build it
// creates, so a triggered build's own branch says nothing of what code
// began it; its origin does, and nothing a job sets changes it.
type Origin struct {
	Branch      string
	PullRequest bool
}

// Parent is the trigger step's job that created a build, and how deep the
// build is in its chain of triggered builds: 1 for a build a submitted
// build triggered.
type Parent struct {
	BuildID string
	JobID   string
	Depth   int
}

// TriggerJob is what triggering reads of a trigger step's job.
type TriggerJob struct {
	ID      string
	State   state.JobState
	Version state.Version
	// Trigger is its step's trigger attributes, and Label its step's
	// label.
	Trigger pipeline.Trigger
	Label   string
	// Build is the build it is a job of.
	Build TriggerBuild
}

// TriggerBuild is what triggering reads of the build a trigger step is in.
type TriggerBuild struct {
	ID           string
	Number       uint64
	PipelineSlug string
	Message      string
	// Depth is how deep the build is in its chain of triggered builds; 0
	// for one nothing triggered.
	Depth int
	// Origin is the origin of the build's chain, which its child takes.
	Origin Origin
}

// TriggerStore reads trigger steps' jobs and writes their outcomes. Each
// write is conditioned on the job's state and version, and fails with
// ErrStale when the job has moved on.
type TriggerStore interface {
	SubmitStore
	// TriggerJob returns job id, or ErrNotFound.
	TriggerJob(ctx context.Context, id string) (TriggerJob, error)
	// CreateChild writes child in one transaction with j's move on ev,
	// state.JobChildCreated or state.JobChildCreatedAsync, which finishes
	// it with exit status 0, recording child's ID on j, and takes child's
	// pipeline's next build number.
	CreateChild(ctx context.Context, child NewBuild, j TriggerJob, ev state.JobEvent) error
	// FailTrigger moves j from triggering to finished with exit status 1,
	// recording reason.
	FailTrigger(ctx context.Context, j TriggerJob, reason string) error
	// ResolveTrigger moves job id from triggered to finished, with exit
	// status 0 when passed and 1 otherwise, reading it first. A job that
	// isn't triggered is left as it is.
	ResolveTrigger(ctx context.Context, id string, passed bool) error
	// ChildOf returns the child build job id created, empty for none, or
	// ErrNotFound.
	ChildOf(ctx context.Context, id string) (string, error)
}

// Triggerer runs trigger steps: it creates each one's child build, and
// resolves a synchronous one when its child ends
// (pipelines/configure/step_types/trigger_step.md).
type Triggerer struct {
	Store TriggerStore
	// Submitter prepares child builds, as for a submission.
	Submitter *Submitter
	// MaxDepth is the deepest chain of triggered builds a trigger may
	// create; DefaultTriggerDepth when zero.
	MaxDepth int
}

// staleAttempts bounds how often Trigger and Resolve read a job again
// after another write moved its version on.
const staleAttempts = 3

// Trigger creates the child build of trigger job id, which is triggering:
// a synchronous step's job waits for it, triggered, and an asynchronous
// one finishes, passed. A target that doesn't exist or won't build, a
// child the store refuses, such as one whose graph is too large to store,
// or a chain at the depth limit, finishes the job failed instead, which
// fails the step when it runs rather than at upload. A job that isn't
// triggering is left as it is, so a redelivered event creates no second
// child. A write another write got to first is decided again from a
// fresh read.
func (t *Triggerer) Trigger(ctx context.Context, id string) error {
	for range staleAttempts {
		if err := t.trigger(ctx, id); !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("trigger job %s: %w", id, ErrStale)
}

func (t *Triggerer) trigger(ctx context.Context, id string) error {
	j, err := t.Store.TriggerJob(ctx, id)
	if err != nil {
		return err
	}
	if j.State != state.JobTriggering {
		return nil
	}
	limit := t.MaxDepth
	if limit == 0 {
		limit = DefaultTriggerDepth
	}
	depth := j.Build.Depth + 1
	if depth > limit {
		return t.fail(ctx, j, fmt.Sprintf("the trigger depth limit of %d builds is reached", limit))
	}
	s, err := submission(j)
	if err != nil {
		return t.fail(ctx, j, err.Error())
	}
	child, _, err := t.Submitter.prepare(ctx, s)
	switch {
	case errors.Is(err, config.ErrNotFound):
		return t.fail(ctx, j, fmt.Sprintf("pipeline %q doesn't exist", j.Trigger.Pipeline))
	case refused(err):
		return t.wontBuild(ctx, j, err)
	case err != nil:
		return err
	}
	child.Source = SourceTrigger
	child.Parent = &Parent{BuildID: j.Build.ID, JobID: j.ID, Depth: depth}
	child.Origin = j.Build.Origin
	ev := state.JobChildCreated
	if j.Trigger.Async {
		ev = state.JobChildCreatedAsync
	}
	err = t.Store.CreateChild(ctx, child, j, ev)
	if refused(err) {
		return t.wontBuild(ctx, j, err)
	}
	return err
}

// Resolve finishes the synchronous trigger step's job parentJobID with
// its child build's outcome: passed when the child passed, failed
// otherwise. An asynchronous step's job has finished already and is left
// as it is. A write another write got to first is decided again from a
// fresh read.
func (t *Triggerer) Resolve(ctx context.Context, parentJobID string, child state.BuildState) error {
	for range staleAttempts {
		if err := t.Store.ResolveTrigger(ctx, parentJobID, child == state.BuildPassed); !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("resolve trigger job %s: %w", parentJobID, ErrStale)
}

// Child returns the child build trigger job id created, empty for none.
func (t *Triggerer) Child(ctx context.Context, id string) (string, error) {
	return t.Store.ChildOf(ctx, id)
}

// fail finishes j failed with reason.
func (t *Triggerer) fail(ctx context.Context, j TriggerJob, reason string) error {
	return t.Store.FailTrigger(ctx, j, reason)
}

// wontBuild finishes j failed with the refusal err of its child.
func (t *Triggerer) wontBuild(ctx context.Context, j TriggerJob, err error) error {
	return t.fail(ctx, j, fmt.Sprintf("pipeline %q won't build: %v", j.Trigger.Pipeline, err))
}

// refused reports an error that the target pipeline's steps cause, which
// no retry changes.
func refused(err error) bool {
	var perrs pipeline.Errors
	return errors.As(err, &perrs) || errors.Is(err, ErrUnsupported)
}

// submission is the child build j's trigger attributes describe: the
// target pipeline's steps, with the build attributes given, the step's
// label as the message, or the parent's for a step without one, and HEAD
// by default, and the variables that name the parent.
func submission(j TriggerJob) (Submission, error) {
	s := Submission{PipelineSlug: j.Trigger.Pipeline, Message: cmp.Or(j.Label, j.Build.Message), Commit: "HEAD", Env: map[string]string{}}
	b := j.Trigger.Build
	for _, f := range []struct {
		name string
		to   *string
	}{{"message", &s.Message}, {"commit", &s.Commit}, {"branch", &s.Branch}} {
		v, ok := b[f.name]
		if !ok {
			continue
		}
		str, ok := v.(string)
		if !ok {
			return Submission{}, fmt.Errorf("build.%s is a %T, not a string", f.name, v)
		}
		*f.to = str
	}
	for _, f := range []struct {
		name string
		to   *map[string]string
	}{{"env", &s.Env}, {"meta_data", &s.MetaData}} {
		v, ok := b[f.name]
		if !ok {
			continue
		}
		m, err := scalars(f.name, v)
		if err != nil {
			return Submission{}, err
		}
		if *f.to == nil {
			*f.to = map[string]string{}
		}
		maps.Copy(*f.to, m)
	}
	s.Env[EnvTriggeredFromBuildID] = j.Build.ID
	s.Env[EnvTriggeredFromBuildNumber] = strconv.FormatUint(j.Build.Number, 10)
	s.Env[EnvTriggeredFromBuildPipelineSlug] = j.Build.PipelineSlug
	return s, nil
}

// scalars reads a trigger's build attribute name, a map of scalars, as
// strings, as Buildkite's YAML gives env and meta-data values.
func scalars(name string, v any) (map[string]string, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("build.%s is a %T, not a map", name, v)
	}
	out := make(map[string]string, len(m))
	for k, x := range m {
		switch x := x.(type) {
		case string:
			out[k] = x
		case bool, int, int64, float64:
			out[k] = fmt.Sprint(x)
		default:
			return nil, fmt.Errorf("build.%s.%s is a %T, not a scalar", name, k, x)
		}
	}
	return out, nil
}
