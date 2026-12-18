package cancel

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/cond"
)

// Earlier is one of a pipeline's builds that a newer build of its branch
// may supersede.
type Earlier struct {
	ID     string
	Number uint64
	State  state.BuildState
	// BlockedState is a blocked build's blocked_state.
	BlockedState string
}

// Branches lists the builds of one branch of b's pipeline, numbered below
// b's, that haven't ended, newest first, from at most the scan builds just
// below b's: items.Builds.
type Branches interface {
	Unfinished(ctx context.Context, b build.View, scan int) ([]Earlier, error)
}

// Pipelines reads a pipeline's settings: items.Config.
type Pipelines interface {
	Pipeline(ctx context.Context, id string) (config.Pipeline, error)
}

// IntermediateScan is how many of a pipeline's builds before a new one
// Supersede looks through: a build of the branch older than that is left
// as it is.
const IntermediateScan = 500

// Intermediate cancels the builds a new build supersedes, under its
// pipeline's skip_queued_branch_builds and cancel_running_branch_builds
// (buildkite/docs pages/pipelines/configure/skipping.md, "Skip queued
// intermediate builds", and canceling_builds.md, "Cancel running
// intermediate builds").
type Intermediate struct {
	Cancel    *Service
	Branches  Branches
	Pipelines Pipelines
}

// Supersede is build b's creation: each earlier build of b's branch in
// b's pipeline that the pipeline's settings say b supersedes is canceled,
// with a reason naming b. A queued build, one not yet running, is
// superseded under SkipQueuedBranchBuilds; a running one, failing or
// blocked with a running blocked_state among them, under
// CancelRunningBranchBuilds; each only on a branch its filter passes. A
// build that has ended or is canceling is left as it is, so a second
// call for b cancels nothing again.
func (i *Intermediate) Supersede(ctx context.Context, b build.View) error {
	if b.Branch == "" || b.Number <= 1 {
		return nil
	}
	p, err := i.Pipelines.Pipeline(ctx, b.PipelineID)
	if errors.Is(err, config.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	skip := p.SkipQueuedBranchBuilds && cond.MatchBranches(strings.Fields(p.SkipQueuedBranchBuildsFilter), b.Branch)
	stop := p.CancelRunningBranchBuilds && cond.MatchBranches(strings.Fields(p.CancelRunningBranchBuildsFilter), b.Branch)
	if !skip && !stop {
		return nil
	}
	earlier, err := i.Branches.Unfinished(ctx, b, IntermediateScan)
	if err != nil {
		return err
	}
	by := build.Cancel{Reason: fmt.Sprintf("build #%d of branch %s superseded it", b.Number, b.Branch)}
	var errs []error
	for _, e := range earlier {
		if (!skip || !Queued(e)) && (!stop || !Running(e)) {
			continue
		}
		if err := i.Cancel.CancelBuild(ctx, e.ID, by, nil); err != nil {
			errs = append(errs, fmt.Errorf("superseding build %s: %w", e.ID, err))
		}
	}
	return errors.Join(errs...)
}

// Queued reports whether e hasn't started: Buildkite's skip applies to
// builds scheduled or still being created.
func Queued(e Earlier) bool {
	return e.State == state.BuildCreating || e.State == state.BuildScheduled
}

// Running reports whether e is running as Buildkite's cancel counts it:
// running, failing, or blocked at a block step whose blocked_state is
// running.
func Running(e Earlier) bool {
	switch e.State {
	case state.BuildRunning, state.BuildFailing:
		return true
	case state.BuildBlocked:
		return e.BlockedState == "running"
	}
	return false
}
