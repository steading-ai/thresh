// Package status reports a webhook build's state to GitHub as a commit
// status on the commit it builds (docs/webhooks.md, "Commit statuses";
// https://docs.github.com/en/rest/commits/statuses).
package status

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// GitHub's commit states.
const (
	Pending = "pending"
	Success = "success"
	Failure = "failure"
	Error   = "error"
)

// Repo is a GitHub repository.
type Repo struct {
	Owner, Name string
}

// Status is one commit status.
type Status struct {
	State       string
	Description string
	// Context names the status among a commit's others: GitHub shows the
	// latest of each context.
	Context string
}

// Poster creates commit statuses: the GitHub adapter.
type Poster interface {
	CreateStatus(ctx context.Context, repo Repo, sha string, s Status) error
}

// Pipelines reads a pipeline by ID: items.Config.
type Pipelines interface {
	Pipeline(ctx context.Context, id string) (config.Pipeline, error)
}

// Service reports webhook builds' states.
type Service struct {
	GitHub    Poster
	Pipelines Pipelines
}

// Of is the commit state and description GitHub shows for a build in s:
// pending until it ends, then success, failure or, for a build canceled,
// skipped or not run, error.
func Of(s state.BuildState) (commitState, description string) {
	switch s {
	case state.BuildPassed:
		return Success, "Passed"
	case state.BuildFailed:
		return Failure, "Failed"
	case state.BuildCanceled:
		return Error, "Canceled"
	case state.BuildSkipped:
		return Error, "Skipped"
	case state.BuildNotRun:
		return Error, "Not run"
	case state.BuildBlocked:
		return Pending, "Blocked"
	case state.BuildRunning, state.BuildFailing, state.BuildCanceling:
		return Pending, "Running"
	}
	return Pending, "Scheduled"
}

// Changed reports whether a webhook build moving from old to cur, or
// created as cur when hadOld is false, changes the commit state GitHub
// shows for it.
func Changed(old build.View, hadOld bool, cur build.View) bool {
	if cur.Source != build.SourceWebhook || cur.Commit == "" {
		return false
	}
	if !hadOld {
		return true
	}
	o, _ := Of(old.State)
	c, _ := Of(cur.State)
	return o != c
}

// Report posts b's state to its pipeline's repository, under the
// context naming its pipeline. A pipeline whose repository isn't on
// github.com is reported nowhere. Posting the same state again only
// repeats what GitHub shows, so a change delivered twice is harmless.
func (s *Service) Report(ctx context.Context, b build.View) error {
	p, err := s.Pipelines.Pipeline(ctx, b.PipelineID)
	if err != nil {
		return fmt.Errorf("status of build %s: %w", b.ID, err)
	}
	repo, ok := GitHubRepo(p.Repository)
	if !ok {
		return nil
	}
	st, desc := Of(b.State)
	return s.GitHub.CreateStatus(ctx, repo, b.Commit, Status{State: st, Description: desc, Context: "thresh/" + p.Slug})
}

// GitHubRepo is the github.com repository raw names, in any form a clone
// URL takes; false for a repository elsewhere.
func GitHubRepo(raw string) (Repo, bool) {
	raw = strings.TrimSpace(raw)
	var host, path string
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
		host, path = u.Hostname(), u.Path
	} else if at, rest, ok := strings.Cut(raw, "@"); ok && !strings.Contains(at, "/") {
		host, path, _ = strings.Cut(rest, ":")
	}
	if !strings.EqualFold(host, "github.com") {
		return Repo{}, false
	}
	owner, name, ok := strings.Cut(strings.TrimSuffix(strings.Trim(path, "/"), ".git"), "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return Repo{}, false
	}
	return Repo{Owner: owner, Name: name}, true
}
