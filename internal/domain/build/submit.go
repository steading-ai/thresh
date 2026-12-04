package build

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// MaxSubmittedSteps is the most steps a submission holds: its build, its
// graph and its pipeline's build number take three of a transaction's 100
// actions, and each step its step item, its job and, when no queue matches
// it, the job's unplaced marker.
const MaxSubmittedSteps = 32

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
	YAML         string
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
	// State is the build's state: scheduled, since its pipeline is
	// parsed already.
	State state.Versioned[state.BuildState]
	Graph *dag.Graph
	Steps []NewStep
	Jobs  []NewJob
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
	// one transaction, and returns the number.
	Create(ctx context.Context, b NewBuild) (uint64, error)
}

// Submitter creates builds from submitted pipelines (R30): the
// development route uses it, as BuildService.SubmitBuild will. It accepts
// command, block and input steps, each with one job.
type Submitter struct {
	Store SubmitStore
	NewID func() string
	Now   func() time.Time
}

// Submit creates the build s describes, scheduled, with each step's job
// waiting for the DAG to release it. A pipeline that doesn't parse, isn't
// valid, or uses what Submit doesn't accept is refused with an error that
// matches pipeline.Errors or ErrUnsupported.
func (u *Submitter) Submit(ctx context.Context, s Submission) (Submitted, error) {
	p, err := pipeline.Parse(strings.NewReader(s.YAML))
	if err != nil {
		return Submitted{}, err
	}
	if err := supported(p); err != nil {
		return Submitted{}, err
	}
	if err := pipeline.Validate(p, pipeline.Build{}); err != nil {
		return Submitted{}, err
	}
	g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
	if err != nil {
		return Submitted{}, err
	}
	pl, err := u.Store.PipelineSlugged(ctx, s.PipelineSlug)
	if err != nil {
		return Submitted{}, fmt.Errorf("pipeline %q: %w", s.PipelineSlug, err)
	}
	cluster, err := u.Store.Cluster(ctx, pl.ClusterID)
	if err != nil {
		return Submitted{}, err
	}
	pipelineAgents, err := p.Agents()
	if err != nil {
		return Submitted{}, err
	}
	created, _ := state.Build.Create()
	scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
	if err != nil {
		return Submitted{}, err
	}
	b := NewBuild{
		ID: u.NewID(), PipelineID: pl.ID, Commit: s.Commit, Branch: s.Branch, Message: s.Message,
		CreatedAt: u.now(), State: scheduled, Graph: g,
	}
	initial, _ := state.Job.Create()
	out := Submitted{BuildID: b.ID}
	for i, st := range p.Steps {
		step := NewStep{ID: u.NewID(), Step: st}
		priority := st.Priority
		if priority == 0 {
			priority = pl.Priority
		}
		j := NewJob{
			ID: u.NewID(), StepID: step.ID, Node: dag.ID(i), State: initial, ClusterID: pl.ClusterID,
			Placement: targeting.Place(cluster, st.Agents, pipelineAgents), Priority: priority, UploadOrder: uint64(i) + 1,
		}
		b.Steps = append(b.Steps, step)
		b.Jobs = append(b.Jobs, j)
		out.JobIDs = append(out.JobIDs, j.ID)
	}
	if out.Number, err = u.Store.Create(ctx, b); err != nil {
		return Submitted{}, err
	}
	return out, nil
}

func (u *Submitter) now() time.Time {
	if u.Now == nil {
		return time.Now()
	}
	return u.Now()
}

// supported refuses a pipeline with anything but command, block and input
// steps of one job each, or with more steps than one transaction creates.
func supported(p *pipeline.Pipeline) error {
	switch {
	case len(p.Steps) == 0:
		return &Unsupported{Path: "steps", Reason: "a build needs at least one step"}
	case len(p.Steps) > MaxSubmittedSteps:
		return &Unsupported{Path: "steps", Reason: fmt.Sprintf("%d steps; submission takes at most %d", len(p.Steps), MaxSubmittedSteps)}
	}
	for i, st := range p.Steps {
		path := fmt.Sprintf("steps[%d]", i)
		switch {
		case st.Kind != pipeline.KindCommand && st.Kind != pipeline.KindBlock && st.Kind != pipeline.KindInput:
			return &Unsupported{Path: path, Reason: fmt.Sprintf("a %s step; submission takes command, block and input steps only", st.Kind)}
		case st.Matrix != nil || st.Parallelism > 1:
			return &Unsupported{Path: path, Reason: "a matrix or parallel step; submission takes one job per step"}
		case st.Skip != nil || len(st.Branches) > 0:
			return &Unsupported{Path: path, Reason: "a skipped or branch-filtered step; submission takes steps that always run"}
		case st.Concurrency != nil && st.Concurrency.Group != "":
			return &Unsupported{Path: path, Reason: "a step in a concurrency group; submission takes none"}
		case st.If != "" || len(st.DependsOn) > 0:
			return &Unsupported{Path: path, Reason: "a conditional or dependent step; submission takes independent steps only"}
		}
	}
	return nil
}
