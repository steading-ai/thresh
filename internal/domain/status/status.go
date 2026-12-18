// Package status reports a webhook build's state to GitHub as a commit
// status on the commit it builds (docs/webhooks.md, "Commit statuses";
// https://docs.github.com/en/rest/commits/statuses).
package status

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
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

// ErrRefused marks a status GitHub will never accept however often it is
// posted, such as one for a repository the app isn't installed on, or a
// commit GitHub doesn't know. Every other error may pass on a retry.
var ErrRefused = errors.New("refused by GitHub")

// Poster creates commit statuses: the GitHub adapter. It wraps ErrRefused
// in an error a retry can't cure.
type Poster interface {
	CreateStatus(ctx context.Context, repo Repo, sha string, s Status) error
}

// Pipelines reads a pipeline by ID: items.Config.
type Pipelines interface {
	Pipeline(ctx context.Context, id string) (config.Pipeline, error)
}

// Successors tells whether a newer webhook build of b's pipeline builds
// b's commit: items.Builds.
type Successors interface {
	NewerOfCommit(ctx context.Context, b build.View, scan int) (bool, error)
}

// SuccessorScan is how many of a pipeline's newer builds Report reads for
// one of b's commit.
const SuccessorScan = 100

// Service reports webhook builds' states.
type Service struct {
	GitHub    Poster
	Pipelines Pipelines
	// Builds finds a newer build of the same commit; nil reports every
	// build.
	Builds Successors
	// Log records the statuses GitHub refused; nil discards them.
	Log *slog.Logger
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
// created as cur when hadOld is false, changes the commit state or the
// description GitHub shows for it.
func Changed(old build.View, hadOld bool, cur build.View) bool {
	if cur.Source != build.SourceWebhook || cur.Commit == "" {
		return false
	}
	if !hadOld {
		return true
	}
	os, od := Of(old.State)
	cs, cd := Of(cur.State)
	return os != cs || od != cd
}

// Report posts b's state to its pipeline's repository, under the
// context naming its pipeline. The context belongs to the newest webhook
// build of the commit, so b posts nothing once a newer one builds the same
// commit, as a pull request's build does a branch push's: otherwise the
// older build's end, such as its cancellation as superseded, would hide
// the newer build's state. A pipeline whose repository isn't on
// github.com is reported nowhere, and a status GitHub refuses for good is
// logged and dropped, so its record isn't retried. Posting the same state
// again only repeats what GitHub shows, so a change delivered twice is
// harmless.
func (s *Service) Report(ctx context.Context, b build.View) error {
	p, err := s.Pipelines.Pipeline(ctx, b.PipelineID)
	if err != nil {
		return fmt.Errorf("status of build %s: %w", b.ID, err)
	}
	repo, ok := GitHubRepo(p.Repository)
	if !ok {
		return nil
	}
	if !sha.MatchString(b.Commit) {
		s.log().Warn("status: not a commit GitHub names", "build", b.ID, "commit", b.Commit)
		return nil
	}
	if s.Builds != nil {
		newer, err := s.Builds.NewerOfCommit(ctx, b, SuccessorScan)
		if err != nil {
			return fmt.Errorf("status of build %s: %w", b.ID, err)
		}
		if newer {
			return nil
		}
	}
	st, desc := Of(b.State)
	err = s.GitHub.CreateStatus(ctx, repo, b.Commit, Status{State: st, Description: desc, Context: "thresh/" + p.Slug})
	if errors.Is(err, ErrRefused) {
		s.log().Warn("status: GitHub refused it", "build", b.ID, "repository", repo.Owner+"/"+repo.Name, "commit", b.Commit, "error", err)
		return nil
	}
	return err
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.New(slog.DiscardHandler)
}

// sha is a commit's full or abbreviated hex name.
var sha = regexp.MustCompile(`^[0-9a-fA-F]{4,64}$`)

// segment is a GitHub owner or repository name.
var segment = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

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
	for _, s := range []string{owner, name} {
		if !segment.MatchString(s) || s == "." || s == ".." {
			ok = false
		}
	}
	if !ok {
		return Repo{}, false
	}
	return Repo{Owner: owner, Name: name}, true
}
