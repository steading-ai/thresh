// Package annotation implements build and job annotations: Markdown a
// build's jobs attach to their build, or to a job of it
// (docs/specs/011-build-metadata-annotations-steps.md, annotations.create
// and annotations.remove). The semantics and limits are
// docs/compatibility/decisions.md's Q-011-06 to Q-011-08, and what a
// caller may reach is docs/security.md "Isolation".
package annotation

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"
)

var (
	// ErrForbidden means the job isn't the caller's to reach, or doesn't
	// exist; the two are answered alike, so a denial never reveals
	// whether another build's job exists.
	ErrForbidden = errors.New("annotation: not reachable by this credential")
	// ErrInvalid means a request that breaks a limit or names a value the
	// operation doesn't take.
	ErrInvalid = errors.New("annotation: invalid request")
	// ErrNotFound means the store has no such annotation, job or
	// environment.
	ErrNotFound = errors.New("annotation: not found")
	// ErrConflict means another write changed the annotation between the
	// read and the write that depended on it.
	ErrConflict = errors.New("annotation: changed by another write")
)

// The limits and defaults (docs/compatibility/decisions.md, Q-011-06).
const (
	// MaxBody is the most bytes an annotation's body takes, appends
	// included: the 1 MiB the agent refuses to send in one request.
	MaxBody = 1 << 20
	// MaxContext is the most characters a context takes.
	MaxContext = 100
	// DefaultContext is the context of a create that names none, and the
	// one the agent's remove sends when it is given none.
	DefaultContext = "default"
	// DefaultPriority is a new annotation's priority when the create
	// gives none.
	DefaultPriority = 3
	// MinPriority is the lowest priority.
	MinPriority = 1
	// MaxPriority is the highest priority, shown first.
	MaxPriority = 10
	// attempts is how many times a write rereads after a conflict.
	attempts = 8
)

// Scope is what an annotation belongs to: its build, or a job of it.
type Scope string

// The scopes.
const (
	ScopeBuild Scope = "build"
	ScopeJob   Scope = "job"
)

// Style is how an annotation is presented; empty for none.
type Style string

// The styles.
const (
	StyleSuccess Style = "success"
	StyleInfo    Style = "info"
	StyleWarning Style = "warning"
	StyleError   Style = "error"
)

// Key names an annotation: a build-scoped one by its build and context, a
// job-scoped one by its job too.
type Key struct {
	BuildID string
	// JobID is the job of a job-scoped annotation; empty for a
	// build-scoped one.
	JobID   string
	Context string
}

// Scope is the scope k names.
func (k Key) Scope() Scope {
	if k.JobID == "" {
		return ScopeBuild
	}
	return ScopeJob
}

// Annotation is one stored annotation.
type Annotation struct {
	Key
	Style    Style
	Priority int
	// Body is the Markdown as the job sent it.
	Body      string
	CreatedAt time.Time
	UpdatedAt time.Time
	// Version is the annotation's version: the time it was made, in
	// nanoseconds, plus one for each later write; 0 for one not stored.
	Version uint64
}

// Position is where a sorts in a build's list: highest priority first,
// then oldest first, then by job and context. Positions compare as
// strings in list order.
func (a Annotation) Position() string {
	return fmt.Sprintf("%02d\x00%s\x00%s\x00%s", MaxPriority-a.Priority,
		a.CreatedAt.UTC().Format("2006-01-02T15:04:05.000000000Z"), a.JobID, a.Context)
}

// Job is what the use cases read of a job.
type Job struct {
	ID      string
	BuildID string
}

// Store keeps annotations: items.Annotations.
type Store interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
	// EnvJob returns the job environment envID holds, or an error
	// wrapping ErrNotFound.
	EnvJob(ctx context.Context, envID string) (string, error)
	// Get returns the annotation k names, or an error wrapping
	// ErrNotFound, or ErrConflict when a write changed its body while it
	// was read.
	Get(ctx context.Context, k Key) (Annotation, error)
	// Put stores next in place of prev, which has Version 0 when there was
	// none, or fails wrapping ErrConflict when the stored annotation isn't
	// prev.
	Put(ctx context.Context, next, prev Annotation) error
	// Delete removes prev, or fails wrapping ErrConflict when the stored
	// annotation isn't prev.
	Delete(ctx context.Context, prev Annotation) error
	// List returns every annotation of the build, in no order, or an
	// error wrapping ErrConflict when a write changed a body while it was
	// read.
	List(ctx context.Context, buildID string) ([]Annotation, error)
}

// Caller is the credential a request came with: a job token names its
// job, an agent access token its environment.
type Caller struct {
	JobID string
	EnvID string
}

// Create is an annotations.create request, as the agent sends it: an
// empty field is one the agent omitted.
type Create struct {
	Body     string
	Context  string
	Style    Style
	Append   bool
	Priority int
	Scope    Scope
}

// Service is the annotation use cases.
type Service struct {
	Store Store
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Create creates, replaces or appends to the annotation of the job jobID
// names, or of its build (annotations.create). A request without a body
// changes only the style of an annotation that exists.
func (s *Service) Create(ctx context.Context, c Caller, jobID string, r Create) error {
	if err := r.check(); err != nil {
		return err
	}
	k, err := s.key(ctx, c, jobID, r.Scope, r.Context)
	if err != nil {
		return err
	}
	for range attempts {
		prev, err := s.Store.Get(ctx, k)
		switch {
		case errors.Is(err, ErrConflict):
			continue
		case errors.Is(err, ErrNotFound):
			prev = Annotation{Key: k}
		case err != nil:
			return err
		}
		next, write, err := r.apply(prev, s.now())
		if err != nil || !write {
			return err
		}
		if err := s.Store.Put(ctx, next, prev); !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: annotation %q, %d attempts", ErrConflict, k.Context, attempts)
}

// Remove removes the annotation called name of the job jobID names, or
// of its build (annotations.remove). Removing one that doesn't exist succeeds, so a
// retried remove reports success (Q-011-08).
func (s *Service) Remove(ctx context.Context, c Caller, jobID, name string, scope Scope) error {
	if err := checkScope(scope); err != nil {
		return err
	}
	if err := checkContext(name); err != nil {
		return err
	}
	k, err := s.key(ctx, c, jobID, scope, name)
	if err != nil {
		return err
	}
	for range attempts {
		prev, err := s.Store.Get(ctx, k)
		if errors.Is(err, ErrConflict) {
			continue
		}
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.Store.Delete(ctx, prev); !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: annotation %q, %d attempts", ErrConflict, k.Context, attempts)
}

// List returns the build's annotations in list order: highest priority
// first (Annotation.Position). It decides nothing about who may read
// them.
func (s *Service) List(ctx context.Context, buildID string) ([]Annotation, error) {
	var (
		as  []Annotation
		err error
	)
	for range attempts {
		// A read that races a write may see a body only partly written;
		// the store reports that as ErrConflict, and a reread sees it whole.
		if as, err = s.Store.List(ctx, buildID); !errors.Is(err, ErrConflict) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	slices.SortFunc(as, func(a, b Annotation) int { return cmp.Compare(a.Position(), b.Position()) })
	return as, nil
}

// check validates what a create says before anything is read.
func (r Create) check() error {
	if err := checkScope(r.Scope); err != nil {
		return err
	}
	if err := checkContext(r.Context); err != nil {
		return err
	}
	switch r.Style {
	case "", StyleSuccess, StyleInfo, StyleWarning, StyleError:
	default:
		return fmt.Errorf("%w: style %q, want success, info, warning or error", ErrInvalid, r.Style)
	}
	if r.Priority != 0 && (r.Priority < MinPriority || r.Priority > MaxPriority) {
		return fmt.Errorf("%w: priority %d, want %d to %d", ErrInvalid, r.Priority, MinPriority, MaxPriority)
	}
	if len(r.Body) > MaxBody {
		return fmt.Errorf("%w: a body of %d bytes, over %d", ErrInvalid, len(r.Body), MaxBody)
	}
	return nil
}

// apply returns what the create makes of prev, which has Version 0 when
// there is none, and whether there is anything to write.
func (r Create) apply(prev Annotation, now time.Time) (Annotation, bool, error) {
	next := prev
	switch {
	case r.Body == "" && prev.Version == 0:
		return prev, false, fmt.Errorf("%w: no body, and no annotation %q whose style to change", ErrInvalid, prev.Context)
	case r.Body == "":
		// A style-only update: the agent sends a priority by default,
		// which doesn't change the annotation's.
		if r.Style == "" || r.Style == prev.Style {
			return prev, false, nil
		}
		next.Style = r.Style
	default:
		if prev.Version == 0 {
			next.CreatedAt, next.Priority = now, DefaultPriority
		}
		next.Body = r.Body
		if r.Append {
			next.Body = prev.Body + r.Body
		}
		if len(next.Body) > MaxBody {
			return prev, false, fmt.Errorf("%w: appending makes a body of %d bytes, over %d", ErrInvalid, len(next.Body), MaxBody)
		}
		if r.Style != "" {
			next.Style = r.Style
		}
		if r.Priority != 0 {
			next.Priority = r.Priority
		}
	}
	next.UpdatedAt = now
	next.Version = prev.Version + 1
	if prev.Version == 0 {
		// A new annotation's first version is the time it was made, not 1,
		// so one removed and made again doesn't take a version a writer
		// that read the old one still holds.
		next.Version = uint64(max(now.UnixNano(), 1)) //nolint:gosec // positive
	}
	return next, true, nil
}

func checkScope(s Scope) error {
	switch s {
	case "", ScopeBuild, ScopeJob:
		return nil
	}
	return fmt.Errorf("%w: scope %q, want build or job", ErrInvalid, s)
}

func checkContext(c string) error {
	if n := utf8.RuneCountInString(c); n > MaxContext {
		return fmt.Errorf("%w: a context of %d characters, over %d", ErrInvalid, n, MaxContext)
	}
	return nil
}

// key returns the annotation called name that a request on jobID's path
// names, once the
// caller may reach it: a build-scoped one of the caller's own build,
// through any of its jobs, or a job-scoped one of the caller's own job
// (docs/security.md "Isolation"). A job that doesn't exist is
// ErrForbidden, as one the caller may not reach is.
func (s *Service) key(ctx context.Context, c Caller, jobID string, scope Scope, name string) (Key, error) {
	own := c.JobID
	if own == "" {
		id, err := s.Store.EnvJob(ctx, c.EnvID)
		if err != nil {
			return Key{}, forbidden(err, "environment "+c.EnvID)
		}
		own = id
	}
	ownJob, err := s.Store.Job(ctx, own)
	if err != nil {
		return Key{}, forbidden(err, "job "+own)
	}
	target, err := s.Store.Job(ctx, jobID)
	if err != nil {
		return Key{}, forbidden(err, "job "+jobID)
	}
	if target.BuildID != ownJob.BuildID {
		return Key{}, fmt.Errorf("%w: job %s of another build", ErrForbidden, jobID)
	}
	if name == "" {
		name = DefaultContext
	}
	k := Key{BuildID: target.BuildID, Context: name}
	if scope == ScopeJob {
		if target.ID != ownJob.ID {
			return Key{}, fmt.Errorf("%w: job-scoped annotation of another job, %s", ErrForbidden, jobID)
		}
		k.JobID = target.ID
	}
	return k, nil
}

// forbidden maps a missing job or environment to ErrForbidden.
func forbidden(err error, what string) error {
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrForbidden, what)
	}
	return err
}
