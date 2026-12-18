package build

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// MaxSubmittedSteps is the most steps with a job a submission holds: its
// build, its graph, its pipeline's build number, its idempotency receipt
// and its activity shard take submitActions of a transaction's 100
// actions, and each such step its step item, its job and, when no queue
// matches it, the job's unplaced marker. Its meta-data entries take one
// action each, from what the steps leave.
const MaxSubmittedSteps = (maxSubmitActions - submitActions) / 3

// submitActions are the actions a submission's transaction takes besides
// its steps' and its meta-data's.
const submitActions = 5

// MaxEnvBytes bounds a submission's environment, its keys' and values'
// bytes together: each step's item holds a copy, under DynamoDB's item
// size limit.
const MaxEnvBytes = 16 << 10

// MaxStepBytes bounds a submitted or uploaded step's definition as its
// step item holds it, JSON with its environment inherited: the item holds
// little else, so it stays under DynamoDB's 400 KB item size limit
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html#limits-items).
const MaxStepBytes = 256 << 10

// MaxMessageBytes bounds a submission's message, which its build item
// holds beside its environment, under the same limit.
const MaxMessageBytes = 64 << 10

// MaxRefBytes bounds a submission's commit and branch, which its build
// item holds too.
const MaxRefBytes = 1 << 10

// maxSubmitActions is the most actions a submission's transaction takes.
const maxSubmitActions = 100

// UploadStep is the pipeline a submission with no YAML runs: the step
// that uploads the pipeline from the repository, as Buildkite's YAML
// steps editor holds it (pipelines/configure/defining_steps.md).
const UploadStep = `steps:
  - label: ":pipeline: Pipeline upload"
    command: buildkite-agent pipeline upload
`

// ErrUnsupported is a submitted pipeline that uses what submission doesn't
// accept yet.
var ErrUnsupported = errors.New("unsupported")

// Unsupported names the step a submission refused, and why.
type Unsupported struct {
	Path   string
	Reason string
}

func (e *Unsupported) Error() string { return fmt.Sprintf("%s: %s", e.Path, e.Reason) }

// Is makes an *Unsupported match ErrUnsupported.
func (e *Unsupported) Is(target error) bool { return target == ErrUnsupported }

// Submission is a build to create from a pipeline's YAML.
type Submission struct {
	PipelineSlug string
	Commit       string
	Branch       string
	Message      string
	// YAML is the pipeline to run; empty runs UploadStep.
	YAML string
	// Env is the build's environment, which every job receives under its
	// pipeline's and its step's.
	Env map[string]string
	// MetaData is the build's meta-data.
	MetaData map[string]string
	// Receipt is the idempotency receipt of the call, committed with the
	// build; nil for none.
	Receipt Receipt[Created]
	// Source is SourceWebhook for a build a GitHub webhook delivery
	// submitted, whose state is reported back to GitHub; empty for the
	// native API and the development route.
	Source string
}

// Created is a build as a submission creates it, with its number.
type Created struct {
	Build  NewBuild
	Number uint64
}

// Submitted is the build a submission created.
type Submitted struct {
	BuildID string
	Number  uint64
	JobIDs  []string
}

// NewBuild is everything a submission creates, which the store writes in
// one transaction.
type NewBuild struct {
	ID         string
	PipelineID string
	Commit     string
	Branch     string
	Message    string
	CreatedAt  time.Time
	Env        map[string]string
	MetaData   map[string]string
	// State is the build's state: scheduled, since its pipeline is
	// parsed already.
	State state.Versioned[state.BuildState]
	// Source is how it was created: SourceTrigger for a trigger step's
	// child build, Submission.Source for a submission.
	Source string
	// Parent is the trigger step's job that created it, nil for none.
	Parent *Parent
	// Origin is the origin of its chain of triggered builds.
	Origin Origin
	Graph  *dag.Graph
	Steps  []NewStep
	Jobs   []NewJob
}

// NewStep is a build's step, which acquire reads its job's payload from.
type NewStep struct {
	ID   string
	Step *pipeline.Step
}

// NewJob is the first attempt of a step's job, created in the job
// machine's initial state; Node is the ID of its step's graph node.
type NewJob struct {
	ID        string
	StepID    string
	Node      dag.ID
	State     state.Versioned[state.JobState]
	ClusterID string
	Placement targeting.Placement
	Priority  int
	// UploadOrder is its position in the build, from 1.
	UploadOrder uint64
}

// SubmitStore reads what a submission resolves and writes what it creates.
type SubmitStore interface {
	// PipelineSlugged returns the pipeline slug names, or
	// config.ErrNotFound.
	PipelineSlugged(ctx context.Context, slug string) (config.Pipeline, error)
	// Cluster returns the queues of cluster id that jobs are placed on.
	Cluster(ctx context.Context, id string) (targeting.Cluster, error)
	// Create writes b and takes the next build number of its pipeline, in
	// one transaction with the receipt receipt returns for the number, and
	// returns the number.
	Create(ctx context.Context, b NewBuild, receipt func(number uint64) (idempotency.Write, error)) (uint64, error)
}

// Submitter creates builds from submitted pipelines (R30): the
// development route and BuildService.SubmitBuild use it, and so does a
// trigger step's child build. It accepts command, block, input and
// trigger steps, each with one job, and wait steps.
type Submitter struct {
	Store SubmitStore
	NewID func() string
	Now   func() time.Time
}

// Submit creates the build s describes, scheduled, with each step's job
// waiting for the DAG to release it. A submission without YAML runs its
// pipeline's steps, or without those the default upload step. A pipeline
// that doesn't parse, isn't valid, or uses what Submit doesn't accept is
// refused with an error that matches pipeline.Errors or ErrUnsupported.
func (u *Submitter) Submit(ctx context.Context, s Submission) (Submitted, error) {
	b, out, err := u.prepare(ctx, s)
	if err != nil {
		return Submitted{}, err
	}
	if out.Number, err = u.Store.Create(ctx, b, func(n uint64) (idempotency.Write, error) {
		return receipt.For(s.Receipt, Created{Build: b, Number: n})
	}); err != nil {
		return Submitted{}, err
	}
	return out, nil
}

// prepare resolves s into the build it creates, with its jobs' IDs.
func (u *Submitter) prepare(ctx context.Context, s Submission) (NewBuild, Submitted, error) {
	pl, err := u.Store.PipelineSlugged(ctx, s.PipelineSlug)
	if err != nil {
		return NewBuild{}, Submitted{}, fmt.Errorf("pipeline %q: %w", s.PipelineSlug, err)
	}
	yaml := s.YAML
	if strings.TrimSpace(yaml) == "" {
		yaml = cmp.Or(strings.TrimSpace(pl.Steps), UploadStep)
	}
	p, err := pipeline.Parse(strings.NewReader(yaml))
	if err != nil {
		return NewBuild{}, Submitted{}, err
	}
	if err := supported(p, len(s.MetaData)); err != nil {
		return NewBuild{}, Submitted{}, err
	}
	if n := envBytes(s.Env); n > MaxEnvBytes {
		return NewBuild{}, Submitted{}, &Unsupported{Path: "env", Reason: fmt.Sprintf("%d bytes; submission takes at most %d", n, MaxEnvBytes)}
	}
	if n := len(s.Message); n > MaxMessageBytes {
		return NewBuild{}, Submitted{}, &Unsupported{Path: "message", Reason: fmt.Sprintf("%d bytes; submission takes at most %d", n, MaxMessageBytes)}
	}
	for _, ref := range []struct{ path, value string }{{"commit", s.Commit}, {"branch", s.Branch}} {
		if n := len(ref.value); n > MaxRefBytes {
			return NewBuild{}, Submitted{}, &Unsupported{Path: ref.path, Reason: fmt.Sprintf("%d bytes; submission takes at most %d", n, MaxRefBytes)}
		}
	}
	if err := pipeline.Validate(p, pipeline.Build{}); err != nil {
		return NewBuild{}, Submitted{}, err
	}
	pipeline.InheritSecrets(p)
	inheritEnv(p, s.Env)
	if err := stepSizes(p); err != nil {
		return NewBuild{}, Submitted{}, err
	}
	g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
	if err != nil {
		return NewBuild{}, Submitted{}, err
	}
	cluster, err := u.Store.Cluster(ctx, pl.ClusterID)
	if err != nil {
		return NewBuild{}, Submitted{}, err
	}
	pipelineAgents, err := p.Agents()
	if err != nil {
		return NewBuild{}, Submitted{}, err
	}
	created, _ := state.Build.Create()
	scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
	if err != nil {
		return NewBuild{}, Submitted{}, err
	}
	b := NewBuild{
		ID: u.NewID(), PipelineID: pl.ID, Commit: s.Commit, Branch: cmp.Or(s.Branch, pl.DefaultBranch), Message: s.Message,
		CreatedAt: u.now(), State: scheduled, Graph: g, Env: s.Env, MetaData: s.MetaData, Source: s.Source,
	}
	b.Origin = Origin{Branch: b.Branch, PullRequest: PullRequest(s.Env)}
	initial, _ := state.Job.Create()
	out := Submitted{BuildID: b.ID}
	order := uint64(0)
	for i, st := range p.Steps {
		if st.Kind == pipeline.KindWait {
			continue
		}
		order++
		step := NewStep{ID: u.NewID(), Step: st}
		priority := st.Priority
		if priority == 0 {
			priority = pl.Priority
		}
		j := NewJob{
			ID: u.NewID(), StepID: step.ID, Node: dag.ID(i), State: initial, ClusterID: pl.ClusterID,
			Priority: priority, UploadOrder: order,
		}
		// A trigger step's job runs on no queue.
		if st.Kind != pipeline.KindTrigger {
			j.Placement = targeting.Place(cluster, st.Agents, pipelineAgents)
		}
		b.Steps = append(b.Steps, step)
		b.Jobs = append(b.Jobs, j)
		out.JobIDs = append(out.JobIDs, j.ID)
	}
	return b, out, nil
}

func (u *Submitter) now() time.Time {
	if u.Now == nil {
		return time.Now()
	}
	return u.Now()
}

// supported refuses a pipeline with anything but command, block, input and
// trigger steps of one job each and wait steps, or with more steps and meta-data
// entries than one transaction creates.
func supported(p *pipeline.Pipeline, metaData int) error {
	jobs := 0
	for _, st := range p.Steps {
		if st.Kind != pipeline.KindWait {
			jobs++
		}
	}
	switch {
	case jobs == 0:
		return &Unsupported{Path: "steps", Reason: "a build needs at least one step with a job"}
	case jobs > MaxSubmittedSteps:
		return &Unsupported{Path: "steps", Reason: fmt.Sprintf("%d steps with a job; submission takes at most %d", jobs, MaxSubmittedSteps)}
	case metaData > maxSubmitActions-submitActions-3*jobs:
		return &Unsupported{Path: "meta_data", Reason: fmt.Sprintf("%d entries; a build of %d steps with a job takes at most %d", metaData, jobs, maxSubmitActions-submitActions-3*jobs)}
	}
	for i, st := range p.Steps {
		path := fmt.Sprintf("steps[%d]", i)
		switch {
		case st.Kind == pipeline.KindWait:
			continue
		case st.Kind != pipeline.KindCommand && st.Kind != pipeline.KindBlock && st.Kind != pipeline.KindInput && st.Kind != pipeline.KindTrigger:
			return &Unsupported{Path: path, Reason: fmt.Sprintf("a %s step; submission takes command, block, input, trigger and wait steps only", st.Kind)}
		case st.Matrix != nil || st.Parallelism > 1:
			return &Unsupported{Path: path, Reason: "a matrix or parallel step; submission takes one job per step"}
		case st.Skip != nil || len(st.Branches) > 0:
			return &Unsupported{Path: path, Reason: "a skipped or branch-filtered step; submission takes steps that always run"}
		case st.If != "" || len(st.DependsOn) > 0:
			return &Unsupported{Path: path, Reason: "a conditional or dependent step; submission takes independent steps only"}
		}
	}
	return nil
}

// stepSizes refuses a step whose definition, as its step item holds it,
// passes MaxStepBytes.
func stepSizes(p *pipeline.Pipeline) error {
	for i, st := range p.Steps {
		if st.Kind == pipeline.KindWait {
			continue
		}
		if err := stepSize(fmt.Sprintf("steps[%d]", i), st); err != nil {
			return err
		}
	}
	return nil
}

// stepSize refuses st, at path, when its definition, as its step item
// holds it, passes MaxStepBytes.
func stepSize(path string, st *pipeline.Step) error {
	def, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if len(def) > MaxStepBytes {
		return &Unsupported{Path: path, Reason: fmt.Sprintf("%d bytes stored; Thresh stores at most %d for a step", len(def), MaxStepBytes)}
	}
	return nil
}

// envBytes is the bytes of env's keys and values.
func envBytes(env map[string]string) int {
	n := 0
	for k, v := range env {
		n += len(k) + len(v)
	}
	return n
}

// inheritEnv gives each step of p p's top-level env and the build's
// environment env, under the step's own: the step's wins over env's,
// which wins over p's (pipelines/configure/environment_variables.md
// "Environment variable precedence").
func inheritEnv(p *pipeline.Pipeline, env map[string]string) {
	if len(env) == 0 && len(p.Env) == 0 {
		return
	}
	base := maps.Clone(p.Env)
	if base == nil {
		base = map[string]string{}
	}
	maps.Copy(base, env)
	inheritSteps(p.Steps, base)
}

// inheritSteps gives each of steps, and each step of a group among them,
// base under its own env.
func inheritSteps(steps []*pipeline.Step, base map[string]string) {
	for _, st := range steps {
		switch {
		case st.Kind == pipeline.KindWait:
			continue
		case st.Group != nil:
			inheritSteps(st.Group.Steps, base)
			continue
		}
		merged := maps.Clone(base)
		maps.Copy(merged, st.Env)
		st.Env = merged
	}
}
