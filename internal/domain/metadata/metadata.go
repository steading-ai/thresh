// Package metadata implements build meta-data: values a build's jobs set
// and read by key (docs/specs/011-build-metadata-annotations-steps.md,
// metadata.set, metadata.set_batch, metadata.get, metadata.exists and
// metadata.keys). Meta-data belongs to a build; a job ID selects its
// build. The limits are docs/compatibility/decisions.md's Q-011-01 and
// Q-011-02, and what a caller may reach is docs/security.md
// "Isolation".
package metadata

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

var (
	// ErrForbidden means the job or build isn't the caller's to reach, or
	// doesn't exist; the two are answered alike, so a denial never
	// reveals whether another build's identifier exists.
	ErrForbidden = errors.New("metadata: not reachable by this credential")
	// ErrInvalid means a key or value breaks a limit.
	ErrInvalid = errors.New("metadata: invalid key or value")
	// ErrNotFound means the build has no value for the key, or the store has
	// no such job.
	ErrNotFound = errors.New("metadata: not found")
)

// The limits (docs/compatibility/decisions.md, Q-011-01 and Q-011-02).
const (
	// MaxKey is the most bytes a key takes: what DynamoDB's 1,024-byte
	// sort key leaves after the entry's prefix (docs/data-model.md).
	MaxKey = 1024 - len("META#")
	// MaxValue is the most bytes a value takes: Buildkite documents
	// 100 KB per value.
	MaxValue = 100 * 1024
	// MaxBatch is the most items one set-batch takes, the most one
	// DynamoDB transaction writes.
	MaxBatch = 100
	// MaxBatchBytes is the most bytes of keys and values one set-batch
	// takes in all, inside a transaction's 4 MB.
	MaxBatchBytes = 3 * 1024 * 1024
	// Reserved prefixes the keys Buildkite provides, which a job may not
	// write, except CommitKey.
	Reserved = "buildkite:"
	// CommitKey is the key the agent's checkout writes the commit it
	// resolved to.
	CommitKey = "buildkite:git:commit"
)

// Entry is one key and its value.
type Entry struct {
	Key   string
	Value string
}

// Job is what the use cases read of a job.
type Job struct {
	ID      string
	BuildID string
	EnvID   string
}

// Store keeps meta-data: items.MetaDataStore.
type Store interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
	// EnvJob returns the job environment envID holds, or an error
	// wrapping ErrNotFound.
	EnvJob(ctx context.Context, envID string) (string, error)
	// Set writes every entry to the build in one transaction, replacing
	// any value a key had.
	Set(ctx context.Context, buildID string, es []Entry) error
	// Get returns the build's value for key, or an error wrapping
	// ErrNotFound.
	Get(ctx context.Context, buildID, key string) (string, error)
	// Keys returns every key the build has, in key order.
	Keys(ctx context.Context, buildID string) ([]string, error)
	// ParentBuild returns the build that triggered build buildID, or ""
	// when nothing did, or an error wrapping ErrNotFound when there is no
	// such build.
	ParentBuild(ctx context.Context, buildID string) (string, error)
}

// Caller is the credential a request came with: a job token names its
// job, an agent access token its environment.
type Caller struct {
	JobID string
	EnvID string
}

// Scope is what a request's path names: a job, whose build is meant, or
// a build.
type Scope struct {
	Build bool
	ID    string
}

// Service is the meta-data use cases.
type Service struct {
	Store Store
}

// Set sets key to value on the build scope names (metadata.set).
func (s *Service) Set(ctx context.Context, c Caller, scope Scope, key, value string) error {
	return s.SetBatch(ctx, c, scope, []Entry{{Key: key, Value: value}})
}

// SetBatch sets every entry on the build scope names, all or none
// (metadata.set_batch). A key given twice takes its last value.
func (s *Service) SetBatch(ctx context.Context, c Caller, scope Scope, es []Entry) error {
	if len(es) == 0 || len(es) > MaxBatch {
		return fmt.Errorf("%w: %d items, want 1 to %d", ErrInvalid, len(es), MaxBatch)
	}
	last := map[string]int{}
	total := 0
	for i, e := range es {
		if err := writable(e); err != nil {
			return err
		}
		last[e.Key] = i
		total += len(e.Key) + len(e.Value)
	}
	if total > MaxBatchBytes {
		return fmt.Errorf("%w: %d bytes in all, over %d", ErrInvalid, total, MaxBatchBytes)
	}
	out := make([]Entry, 0, len(last))
	for i, e := range es {
		if last[e.Key] == i {
			out = append(out, e)
		}
	}
	build, err := s.build(ctx, c, scope, false)
	if err != nil {
		return err
	}
	return s.Store.Set(ctx, build, out)
}

// Get returns the value of key on the build scope names, or an error
// wrapping ErrNotFound (metadata.get).
func (s *Service) Get(ctx context.Context, c Caller, scope Scope, key string) (string, error) {
	build, err := s.build(ctx, c, scope, true)
	if err != nil {
		return "", err
	}
	if len(key) > MaxKey {
		// No write takes a key this long, so none has a value.
		return "", fmt.Errorf("%w: a key of %d bytes", ErrNotFound, len(key))
	}
	return s.Store.Get(ctx, build, key)
}

// Exists reports whether the build scope names has key (metadata.exists).
func (s *Service) Exists(ctx context.Context, c Caller, scope Scope, key string) (bool, error) {
	_, err := s.Get(ctx, c, scope, key)
	switch {
	case errors.Is(err, ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// Keys returns the keys of the build scope names (metadata.keys).
func (s *Service) Keys(ctx context.Context, c Caller, scope Scope) ([]string, error) {
	build, err := s.build(ctx, c, scope, true)
	if err != nil {
		return nil, err
	}
	return s.Store.Keys(ctx, build)
}

// build returns the build scope names, once the caller may reach it: the
// caller's own build, by its ID or the ID of any of its jobs, and for a
// read the build that triggered the caller's build, by the same means
// (docs/security.md "Isolation"). A scope that names something unknown
// is ErrForbidden, as one the caller may not reach is.
func (s *Service) build(ctx context.Context, c Caller, scope Scope, read bool) (string, error) {
	jobID := c.JobID
	if jobID == "" {
		id, err := s.Store.EnvJob(ctx, c.EnvID)
		if err != nil {
			return "", forbidden(err, "environment "+c.EnvID)
		}
		jobID = id
	}
	own, err := s.Store.Job(ctx, jobID)
	if err != nil {
		return "", forbidden(err, "job "+jobID)
	}
	target := scope.ID
	if !scope.Build {
		j, err := s.Store.Job(ctx, scope.ID)
		if err != nil {
			return "", forbidden(err, "job "+scope.ID)
		}
		target = j.BuildID
	}
	if target == own.BuildID {
		return target, nil
	}
	if read {
		parent, err := s.Store.ParentBuild(ctx, own.BuildID)
		if err != nil {
			return "", forbidden(err, "build "+own.BuildID)
		}
		if parent != "" && target == parent {
			return target, nil
		}
	}
	return "", fmt.Errorf("%w: build %s", ErrForbidden, target)
}

// forbidden maps a missing job or environment to ErrForbidden.
func forbidden(err error, what string) error {
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrForbidden, what)
	}
	return err
}

// writable checks an entry against the limits a write enforces: a key
// and a value that aren't blank, within MaxKey and MaxValue, and a key
// outside Reserved unless it is CommitKey.
func writable(e Entry) error {
	switch {
	case blank(e.Key):
		return fmt.Errorf("%w: a blank key", ErrInvalid)
	case blank(e.Value):
		return fmt.Errorf("%w: key %q has a blank value", ErrInvalid, e.Key)
	case len(e.Key) > MaxKey:
		return fmt.Errorf("%w: a key of %d bytes, over %d", ErrInvalid, len(e.Key), MaxKey)
	case len(e.Value) > MaxValue:
		return fmt.Errorf("%w: key %q has a value of %d bytes, over %d", ErrInvalid, e.Key, len(e.Value), MaxValue)
	case strings.HasPrefix(e.Key, Reserved) && e.Key != CommitKey:
		return fmt.Errorf("%w: key %q is reserved for values Buildkite provides", ErrInvalid, e.Key)
	}
	return nil
}

func blank(s string) bool { return strings.TrimFunc(s, unicode.IsSpace) == "" }
