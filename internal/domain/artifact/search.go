package artifact

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
)

// Query is an artifacts.search's parameters.
type Query struct {
	// Query matches an artifact's path: `*` and `?` match within one path
	// segment, `**` across segments, and every other character itself.
	Query string
	// Scope, when set, keeps the artifacts of the job it names, or of the
	// step whose key, label or ID it is.
	Scope string
	// State, when set, keeps the artifacts in it.
	State State
	// IncludeRetried keeps the artifacts of attempts a retry replaced.
	IncludeRetried bool
	// IncludeDuplicates keeps every artifact of a path; otherwise only
	// the most recent.
	IncludeDuplicates bool
}

// Found is an artifact a search found, with the URL that downloads it:
// a presigned GET for a finished Buildkite-hosted artifact, the agent's
// own URL for a custom destination, and none otherwise.
type Found struct {
	Artifact
	DownloadURL string
}

// Search returns build buildID's artifacts that q matches, oldest first
// (docs/specs/009-artifacts.md "artifacts.search"). A job reads its own
// build's artifacts and those of the build that triggered its build
// (docs/security.md "Isolation"); every other build is ErrForbidden.
func (s *Service) Search(ctx context.Context, c Caller, buildID string, q Query) ([]Found, error) {
	jobID := c.JobID
	if jobID == "" {
		var err error
		if jobID, err = s.Store.EnvJob(ctx, c.EnvID); err != nil {
			return nil, err
		}
	}
	j, err := s.Store.Job(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if j.BuildID != buildID {
		parent, err := s.Store.ParentBuild(ctx, j.BuildID)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		if parent == "" || parent != buildID {
			return nil, ErrForbidden
		}
	}
	as, err := s.Artifacts(ctx, buildID)
	if err != nil {
		return nil, err
	}
	match, err := Glob(q.Query)
	if err != nil {
		return nil, err
	}
	steps := map[string]bool{}
	if q.Scope != "" {
		all, err := s.Store.Steps(ctx, buildID)
		if err != nil {
			return nil, err
		}
		for _, st := range all {
			if q.Scope == st.ID || q.Scope == st.Key || (st.Label != "" && q.Scope == st.Label) {
				steps[st.ID] = true
			}
		}
	}
	as = slices.DeleteFunc(as, func(a Artifact) bool {
		return (q.State != "" && a.State != q.State) ||
			(q.Query != "" && !match.MatchString(a.Path)) ||
			(q.Scope != "" && a.JobID != q.Scope && !steps[a.StepID])
	})
	if !q.IncludeRetried {
		if as, err = s.latestAttempts(ctx, as); err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(as, func(x, y Artifact) int {
		if c := x.CreatedAt.Compare(y.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(x.ID, y.ID)
	})
	if !q.IncludeDuplicates {
		latest := map[string]int{}
		for i, a := range as {
			latest[a.Path] = i
		}
		var kept []Artifact
		for i, a := range as {
			if latest[a.Path] == i {
				kept = append(kept, a)
			}
		}
		as = kept
	}
	out := make([]Found, 0, len(as))
	for _, a := range as {
		f := Found{Artifact: a}
		switch {
		case !a.Hosted():
			f.DownloadURL = a.URL
		case a.State == Finished:
			if f.DownloadURL, err = s.Storage.GetURL(ctx, a.Key); err != nil {
				return nil, err
			}
		}
		out = append(out, f)
	}
	return out, nil
}

// Artifacts returns every artifact of build buildID, as Aged sees each.
func (s *Service) Artifacts(ctx context.Context, buildID string) ([]Artifact, error) {
	as, err := s.Store.Artifacts(ctx, buildID)
	if err != nil {
		return nil, err
	}
	now := s.now()
	for i := range as {
		as[i] = Aged(as[i], s.Retention, now)
	}
	return as, nil
}

// latestAttempts drops the artifacts of jobs a retry replaced.
func (s *Service) latestAttempts(ctx context.Context, as []Artifact) ([]Artifact, error) {
	var ids []string
	for _, a := range as {
		if !slices.Contains(ids, a.JobID) {
			ids = append(ids, a.JobID)
		}
	}
	if len(ids) == 0 {
		return as, nil
	}
	jobs, err := s.Store.Jobs(ctx, ids)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(as, func(a Artifact) bool { return jobs[a.JobID].RetriedBy != "" }), nil
}

// Glob compiles a path pattern to a regular expression over a path: `*`
// and `?` match within a segment, `**` across segments.
func Glob(q string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(q); i++ {
		switch {
		case strings.HasPrefix(q[i:], "**"):
			b.WriteString(".*")
			i++
		case q[i] == '*':
			b.WriteString("[^/]*")
		case q[i] == '?':
			b.WriteString("[^/]")
		default:
			b.WriteString(regexp.QuoteMeta(q[i : i+1]))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}
