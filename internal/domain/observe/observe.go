// Package observe is what a native API caller reads to follow a build:
// a job's log, its pipeline's events, and its build's artifacts and
// annotations, each only where the caller's token reaches
// (docs/adr/0006-ingress-and-native-api.md "Scopes", R31). It reads
// through the domains that keep them, internal/domain/logs, event,
// artifact and annotation, and decides only what a caller may see and
// when a log or a watch has more to come.
package observe

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
)

var (
	// ErrNotFound means there is no such job, build, pipeline or artifact, or
	// the caller may not see it; the two are answered alike, so a caller
	// can't learn what exists outside its pipelines.
	ErrNotFound = errors.New("observe: not found")
	// ErrInvalid means a request that can't be served as it is.
	ErrInvalid = errors.New("observe: invalid request")
	// ErrBadCursor means a page cursor the store didn't return, which wraps
	// ErrInvalid too.
	ErrBadCursor = fmt.Errorf("%w: a cursor this list didn't return", ErrInvalid)
	// ErrNotDownloadable means an artifact whose upload didn't finish, that
	// expired, or that the job stored somewhere of its own.
	ErrNotDownloadable = errors.New("observe: the artifact has no download")
	// ErrExpired means an artifact past the deployment's artifact
	// retention (artifact.Aged); it is ErrNotDownloadable too.
	ErrExpired = fmt.Errorf("%w: it expired", ErrNotDownloadable)
)

// Viewer is who reads: the pipelines, by slug, a token is restricted to,
// or none for a token that sees them all. Nobody sees nothing.
type Viewer struct {
	Pipelines []string
	Nobody    bool
}

// Sees reports whether v may see pipeline slug and what is in it.
func (v Viewer) Sees(slug string) bool {
	return !v.Nobody && (len(v.Pipelines) == 0 || slices.Contains(v.Pipelines, slug))
}

// Pipeline is a pipeline as a reader names it.
type Pipeline struct {
	ID   string
	Slug string
}

// Build is a build as a reader sees it.
type Build struct {
	ID         string
	PipelineID string
	Number     uint64
	State      state.BuildState
	Commit     string
	Branch     string
	Message    string
	CreatedAt  time.Time
	// StartedAt is when it first moved to running or failing, or ended
	// without doing so, and FinishedAt when it last reached a terminal
	// state; each is zero before then.
	StartedAt  time.Time
	FinishedAt time.Time
	Env        map[string]string
}

// Job is a job as a reader sees it.
type Job struct {
	ID         string
	BuildID    string
	PipelineID string
	// StepKey, Label and Type are its step's key, label and kind:
	// command, wait, block, input or trigger.
	StepKey string
	Label   string
	Type    string
	State   state.JobState
	Attempt uint64
	RetryOf string
	QueueID string
	EnvID   string
	// ExitStatus is the finish's exit status, nil before one is accepted
	// or when it isn't a number.
	ExitStatus *int
	StartedAt  time.Time
	// FinishedAt is when the agent said it finished, and FinishReceivedAt
	// when the finish was accepted; both zero before then.
	FinishedAt       time.Time
	FinishReceivedAt time.Time
	// EndedAt is when the job became terminal; zero before then.
	EndedAt time.Time
	// WaitReason says why a job that hasn't started waits; empty for one
	// that doesn't.
	WaitReason string
	// ConcurrencyGroup is its step's concurrency group, empty for none.
	ConcurrencyGroup string
	// TriggeredBuild is the build a trigger step's job created, and
	// TriggerError why it created none.
	TriggeredBuild string
	TriggerError   string
}

// Store reads builds, jobs and pipelines: items.Observe. Each returns an
// error wrapping ErrNotFound when there is none.
type Store interface {
	Job(ctx context.Context, id string) (Job, error)
	Build(ctx context.Context, id string) (Build, error)
	Pipeline(ctx context.Context, id string) (Pipeline, error)
	PipelineBySlug(ctx context.Context, slug string) (Pipeline, error)
}

// Logs reads job logs: *logs.Service.
type Logs interface {
	Read(ctx context.Context, jobID string, from, limit uint64) (logs.Page, error)
	ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (logs.Page, error)
}

// Events reads pipelines' event logs: *event.Log.
type Events interface {
	Read(ctx context.Context, pipelineID, cursor string, limit int) (event.Page, error)
}

// Artifacts reads a build's artifacts: items.Artifacts.
type Artifacts interface {
	Artifacts(ctx context.Context, buildID string) ([]artifact.Artifact, error)
	Artifact(ctx context.Context, buildID, id string) (artifact.Artifact, error)
}

// Annotations reads a build's annotations, highest priority first:
// *annotation.Service.
type Annotations interface {
	List(ctx context.Context, buildID string) ([]annotation.Annotation, error)
}

// Downloads presigns artifact downloads: adapters/artifacts.Storage.
type Downloads interface {
	GetURL(ctx context.Context, key string) (string, error)
}

// Service is the read use cases.
type Service struct {
	Store     Store
	Logs      Logs
	Events    Events
	Artifacts Artifacts
	// Annotations reads annotations.
	Annotations Annotations
	Downloads   Downloads
	// ArtifactRetention is how long after its creation an artifact in
	// Thresh's storage can be downloaded (artifact.Aged); zero keeps every
	// artifact.
	ArtifactRetention time.Duration
	// DownloadExpiry is how long a download URL works.
	DownloadExpiry time.Duration
	// Settle is how long after a job's finish is accepted every chunk the
	// edge accepted for it is stored (docs/adr/0008-log-storage.md
	// "Compaction").
	Settle time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// pipeline returns the pipeline id names, once v may see it.
func (s *Service) pipeline(ctx context.Context, v Viewer, id string) (Pipeline, error) {
	p, err := s.Store.Pipeline(ctx, id)
	if err != nil {
		return Pipeline{}, err
	}
	if !v.Sees(p.Slug) {
		return Pipeline{}, fmt.Errorf("%w: pipeline %s", ErrNotFound, p.Slug)
	}
	return p, nil
}

// Job returns a job, with why it waits if it does, and its pipeline,
// once v may see them.
func (s *Service) Job(ctx context.Context, v Viewer, id string) (Job, Pipeline, error) {
	if id == "" {
		return Job{}, Pipeline{}, fmt.Errorf("%w: no job_id", ErrInvalid)
	}
	j, err := s.Store.Job(ctx, id)
	if err != nil {
		return Job{}, Pipeline{}, err
	}
	p, err := s.pipeline(ctx, v, j.PipelineID)
	return WithReason(j), p, err
}

// Build returns a build and its pipeline, once v may see them.
func (s *Service) Build(ctx context.Context, v Viewer, id string) (Build, Pipeline, error) {
	if id == "" {
		return Build{}, Pipeline{}, fmt.Errorf("%w: no build_id", ErrInvalid)
	}
	b, err := s.Store.Build(ctx, id)
	if err != nil {
		return Build{}, Pipeline{}, err
	}
	p, err := s.pipeline(ctx, v, b.PipelineID)
	return b, p, err
}

// settled reports whether a job is terminal and every chunk of its log
// that will ever be stored is: the edge takes no chunk once a job ends,
// and one it accepted before is stored within Settle of the end. A job
// whose end time isn't known yet is taken to be still settling.
func (s *Service) settled(j Job) bool {
	if !state.Job.Terminal(j.State) {
		return false
	}
	end := j.EndedAt
	if end.IsZero() {
		end = j.FinishReceivedAt
	}
	return !end.IsZero() && !s.now().Before(end.Add(s.Settle))
}

// LogPage is a read of a job's log.
type LogPage struct {
	logs.Page
	// From is where the read started.
	From uint64
	// Complete is set once the job has ended and the read reached the
	// end of its log.
	Complete bool
}

// ReadLog reads [from, from+limit) of a job's log, or from where the read
// that returned cursor stopped, when cursor is set.
func (s *Service) ReadLog(ctx context.Context, v Viewer, jobID string, from uint64, cursor string, limit uint64) (LogPage, error) {
	j, _, err := s.Job(ctx, v, jobID)
	if err != nil {
		return LogPage{}, err
	}
	var p logs.Page
	if cursor != "" {
		p, err = s.Logs.ReadFrom(ctx, jobID, cursor, limit)
	} else {
		p, err = s.Logs.Read(ctx, jobID, from, limit)
	}
	if errors.Is(err, logs.ErrCursor) {
		return LogPage{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if err != nil {
		return LogPage{}, err
	}
	return s.logPage(j, p), nil
}

func (s *Service) logPage(j Job, p logs.Page) LogPage {
	held := uint64(len(p.Data))
	for _, g := range p.Gaps {
		held += g.End - g.Offset
	}
	return LogPage{Page: p, From: p.Next - held, Complete: (p.Final || s.settled(j)) && p.Next >= p.Length}
}

// Piece is a contiguous run of a log's bytes, and the cursor just past
// it.
type Piece struct {
	Offset uint64
	Data   []byte
	Cursor string
}

// Tail is one step of following a job's log from a cursor: the pieces
// to send, in offset order, the cursor to go on from, and whether the log
// is complete there.
type Tail struct {
	Pieces   []Piece
	Cursor   string
	Complete bool
}

// TailLog reads on from cursor, or from the log's start when it is
// empty, up to limit bytes. It stops at a gap while chunks may still fill
// it (docs/adr/0008-log-storage.md "Read and tail"), and passes over one
// once the log is final, so a follower emits bytes only in order and
// never skips a late chunk.
func (s *Service) TailLog(ctx context.Context, v Viewer, jobID, cursor string, limit uint64) (Tail, error) {
	j, _, err := s.Job(ctx, v, jobID)
	if err != nil {
		return Tail{}, err
	}
	read := func(c string, from, n uint64) (LogPage, error) {
		var p logs.Page
		var err error
		if c != "" {
			p, err = s.Logs.ReadFrom(ctx, jobID, c, n)
		} else {
			p, err = s.Logs.Read(ctx, jobID, from, n)
		}
		if errors.Is(err, logs.ErrCursor) {
			return LogPage{}, fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		return s.logPage(j, p), err
	}
	c, from := cursor, uint64(0)
	for {
		p, err := read(c, from, limit)
		if err != nil {
			return Tail{}, err
		}
		if len(p.Gaps) == 0 {
			t := Tail{Cursor: p.Cursor, Complete: p.Complete}
			if len(p.Data) > 0 {
				t.Pieces = []Piece{{Offset: p.From, Data: p.Data, Cursor: p.Cursor}}
			}
			return t, nil
		}
		g := p.Gaps[0]
		if g.Offset > p.From {
			// The bytes before the gap, read again to end at it, so their
			// cursor is the gap's start.
			q, err := read(c, from, g.Offset-p.From)
			if err != nil {
				return Tail{}, err
			}
			return Tail{Pieces: []Piece{{Offset: q.From, Data: q.Data, Cursor: q.Cursor}}, Cursor: q.Cursor}, nil
		}
		if !p.Final && !s.settled(j) {
			// A chunk may still fill the gap: wait where the tail is.
			return Tail{Cursor: c}, nil
		}
		// Nothing will fill the gap: go on from its end.
		c, from = "", g.End
	}
}

// EventFilter names what a watch follows: a build, a pipeline by slug, or
// both.
type EventFilter struct {
	BuildID      string
	PipelineSlug string
}

// Stream is a resolved watch: the pipeline whose log it reads, and the
// build it keeps, if any.
type Stream struct {
	Pipeline Pipeline
	BuildID  string
}

// Watch resolves a watch's filter, once v may see what it names.
func (s *Service) Watch(ctx context.Context, v Viewer, f EventFilter) (Stream, error) {
	switch {
	case f.BuildID != "":
		_, p, err := s.Build(ctx, v, f.BuildID)
		if err != nil {
			return Stream{}, err
		}
		if f.PipelineSlug != "" && f.PipelineSlug != p.Slug {
			return Stream{}, fmt.Errorf("%w: build %s isn't of pipeline %s", ErrNotFound, f.BuildID, f.PipelineSlug)
		}
		return Stream{Pipeline: p, BuildID: f.BuildID}, nil
	case f.PipelineSlug != "":
		p, err := s.Store.PipelineBySlug(ctx, f.PipelineSlug)
		if err != nil {
			return Stream{}, err
		}
		if !v.Sees(p.Slug) {
			return Stream{}, fmt.Errorf("%w: pipeline %s", ErrNotFound, p.Slug)
		}
		return Stream{Pipeline: p}, nil
	}
	return Stream{}, fmt.Errorf("%w: name a build_id or a pipeline_slug", ErrInvalid)
}

// Change is an event and its subject as of it.
type Change struct {
	Event  event.Event
	Cursor string
	Build  *Build
	Job    *Job
}

// EventPage is a read of a watch: the changes after its cursor and the
// cursor to go on from, past events of other builds too.
type EventPage struct {
	Changes []Change
	Cursor  string
}

// ReadEvents reads at most limit events of a watch's log after cursor.
// Subjects are read as they are now, once a page, and their times kept
// only where the event's state has reached them; a subject that no longer
// exists is shown as the event records it.
func (s *Service) ReadEvents(ctx context.Context, w Stream, cursor string, limit int) (EventPage, error) {
	p, err := s.Events.Read(ctx, w.Pipeline.ID, cursor, limit)
	switch {
	case errors.Is(err, event.ErrCursor):
		return EventPage{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	case err != nil:
		return EventPage{}, err
	}
	out := EventPage{Cursor: p.Cursor}
	builds, jobs := map[string]*Build{}, map[string]*Job{}
	for _, e := range p.Events {
		if w.BuildID != "" && e.BuildID != w.BuildID {
			continue
		}
		c := Change{Event: e, Cursor: event.Encode(w.Pipeline.ID, e.Sequence)}
		switch e.Kind {
		case event.KindBuild:
			if _, ok := builds[e.SubjectID]; !ok {
				b, err := s.Store.Build(ctx, e.SubjectID)
				switch {
				case errors.Is(err, ErrNotFound):
					b = Build{ID: e.SubjectID, PipelineID: e.PipelineID}
				case err != nil:
					return EventPage{}, err
				}
				builds[e.SubjectID] = &b
			}
			b := *builds[e.SubjectID]
			b.State = state.BuildState(e.State)
			buildAsOf(&b, e.OccurredAt)
			c.Build = &b
		case event.KindJob:
			if _, ok := jobs[e.SubjectID]; !ok {
				j, err := s.Store.Job(ctx, e.SubjectID)
				switch {
				case errors.Is(err, ErrNotFound):
					j = Job{ID: e.SubjectID, BuildID: e.BuildID, PipelineID: e.PipelineID}
				case err != nil:
					return EventPage{}, err
				}
				jobs[e.SubjectID] = &j
			}
			j := *jobs[e.SubjectID]
			j.State = state.JobState(e.State)
			asOf(&j)
			c.Job = &j
		}
		out.Changes = append(out.Changes, c)
	}
	return out, nil
}

// buildAsOf makes a build as read now what an event at occurred showed:
// started only if it had started by then, and finished at the event if
// the event ended it.
func buildAsOf(b *Build, occurred time.Time) {
	if b.StartedAt.After(occurred) {
		b.StartedAt = time.Time{}
	}
	b.FinishedAt = time.Time{}
	if state.Build.Terminal(b.State) {
		b.FinishedAt = occurred
	}
}

// asOf clears what a job as read now holds that its state hadn't reached.
func asOf(j *Job) {
	if !state.Job.Terminal(j.State) {
		j.ExitStatus, j.FinishedAt, j.FinishReceivedAt, j.EndedAt = nil, time.Time{}, time.Time{}, time.Time{}
	}
	switch j.State {
	case state.JobRunning, state.JobCanceling, state.JobTimingOut:
	default:
		if !state.Job.Terminal(j.State) {
			j.StartedAt = time.Time{}
		}
	}
}

// ArtifactFilter narrows a build's artifacts.
type ArtifactFilter struct {
	JobID    string
	PathGlob string
}

// ListArtifacts returns a build's artifacts that match f, by path, then
// ID.
func (s *Service) ListArtifacts(ctx context.Context, v Viewer, buildID string, f ArtifactFilter) ([]artifact.Artifact, error) {
	if _, _, err := s.Build(ctx, v, buildID); err != nil {
		return nil, err
	}
	as, err := s.Artifacts.Artifacts(ctx, buildID)
	if err != nil {
		return nil, err
	}
	now := s.now()
	for i := range as {
		as[i] = artifact.Aged(as[i], s.ArtifactRetention, now)
	}
	var match func(string) bool
	if f.PathGlob != "" {
		re, err := artifact.Glob(f.PathGlob)
		if err != nil {
			return nil, fmt.Errorf("%w: path_glob: %w", ErrInvalid, err)
		}
		match = re.MatchString
	}
	as = slices.DeleteFunc(as, func(a artifact.Artifact) bool {
		return (f.JobID != "" && a.JobID != f.JobID) || (match != nil && !match(a.Path))
	})
	slices.SortFunc(as, func(a, b artifact.Artifact) int {
		if c := strings.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return as, nil
}

// ListAnnotations returns a build's annotations, highest priority first;
// with jobID, only that job's job-scoped ones.
func (s *Service) ListAnnotations(ctx context.Context, v Viewer, buildID, jobID string) ([]annotation.Annotation, error) {
	if _, _, err := s.Build(ctx, v, buildID); err != nil {
		return nil, err
	}
	as, err := s.Annotations.List(ctx, buildID)
	if err != nil {
		return nil, err
	}
	if jobID != "" {
		as = slices.DeleteFunc(as, func(a annotation.Annotation) bool { return a.JobID != jobID })
	}
	return as, nil
}

// Download is a presigned URL and when it stops working.
type Download struct {
	URL       string
	ExpiresAt time.Time
}

// DownloadURL presigns a GET of a finished artifact the job uploaded to
// Thresh's storage.
func (s *Service) DownloadURL(ctx context.Context, v Viewer, buildID, artifactID string) (Download, error) {
	if artifactID == "" {
		return Download{}, fmt.Errorf("%w: no artifact_id", ErrInvalid)
	}
	if _, _, err := s.Build(ctx, v, buildID); err != nil {
		return Download{}, err
	}
	a, err := s.Artifacts.Artifact(ctx, buildID, artifactID)
	if errors.Is(err, artifact.ErrNotFound) {
		return Download{}, fmt.Errorf("%w: artifact %s", ErrNotFound, artifactID)
	}
	if err != nil {
		return Download{}, err
	}
	now := s.now()
	a = artifact.Aged(a, s.ArtifactRetention, now)
	if a.State == artifact.Expired {
		return Download{}, fmt.Errorf("%w: artifact %s", ErrExpired, artifactID)
	}
	if a.State != artifact.Finished || a.Key == "" {
		return Download{}, fmt.Errorf("%w: artifact %s is %s", ErrNotDownloadable, artifactID, a.State)
	}
	url, err := s.Downloads.GetURL(ctx, a.Key)
	if err != nil {
		return Download{}, err
	}
	return Download{URL: url, ExpiresAt: now.Add(s.DownloadExpiry)}, nil
}
