// Package annotationtest provides an in-memory annotation.Store for specs.
package annotationtest

import (
	"context"
	"fmt"
	"sync"

	"github.com/steading-ai/thresh/internal/domain/annotation"
)

// Store is annotation.Store in memory.
type Store struct {
	mu   sync.Mutex
	jobs map[string]annotation.Job
	envs map[string]string
	ans  map[annotation.Key]annotation.Annotation
	// BeforeWrite, when set, runs before each Put and Delete checks its
	// condition, outside the store's lock, so a spec can interleave
	// another write.
	BeforeWrite func()
	// TornReads is how many of the next Get and List calls fail with
	// ErrConflict, as a read that raced a write of a body does.
	TornReads int
}

// torn reports whether this read is one TornReads fails; the caller holds
// the lock.
func (s *Store) torn() bool {
	if s.TornReads == 0 {
		return false
	}
	s.TornReads--
	return true
}

var _ annotation.Store = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{jobs: map[string]annotation.Job{}, envs: map[string]string{}, ans: map[annotation.Key]annotation.Annotation{}}
}

// AddJob records job j, held by environment envID when it isn't empty.
func (s *Store) AddJob(j annotation.Job, envID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.ID] = j
	if envID != "" {
		s.envs[envID] = j.ID
	}
}

// Annotations returns a copy of every stored annotation of the build.
func (s *Store) Annotations(buildID string) map[annotation.Key]annotation.Annotation {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[annotation.Key]annotation.Annotation{}
	for k, a := range s.ans {
		if k.BuildID == buildID {
			out[k] = a
		}
	}
	return out
}

// Job implements annotation.Store.
func (s *Store) Job(_ context.Context, id string) (annotation.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return annotation.Job{}, fmt.Errorf("job %s: %w", id, annotation.ErrNotFound)
	}
	return j, nil
}

// EnvJob implements annotation.Store.
func (s *Store) EnvJob(_ context.Context, envID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.envs[envID]
	if !ok {
		return "", fmt.Errorf("environment %s: %w", envID, annotation.ErrNotFound)
	}
	return id, nil
}

// Get implements annotation.Store.
func (s *Store) Get(_ context.Context, k annotation.Key) (annotation.Annotation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.torn() {
		return annotation.Annotation{}, fmt.Errorf("annotation %v torn: %w", k, annotation.ErrConflict)
	}
	a, ok := s.ans[k]
	if !ok {
		return annotation.Annotation{}, fmt.Errorf("annotation %v: %w", k, annotation.ErrNotFound)
	}
	return a, nil
}

// Put implements annotation.Store.
func (s *Store) Put(_ context.Context, next, prev annotation.Annotation) error {
	if s.BeforeWrite != nil {
		s.BeforeWrite()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ans[prev.Key].Version != prev.Version {
		return fmt.Errorf("annotation %v: %w", prev.Key, annotation.ErrConflict)
	}
	s.ans[next.Key] = next
	return nil
}

// Delete implements annotation.Store.
func (s *Store) Delete(_ context.Context, prev annotation.Annotation) error {
	if s.BeforeWrite != nil {
		s.BeforeWrite()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ans[prev.Key].Version != prev.Version {
		return fmt.Errorf("annotation %v: %w", prev.Key, annotation.ErrConflict)
	}
	delete(s.ans, prev.Key)
	return nil
}

// List implements annotation.Store.
func (s *Store) List(_ context.Context, buildID string) ([]annotation.Annotation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.torn() {
		return nil, fmt.Errorf("build %s torn: %w", buildID, annotation.ErrConflict)
	}
	var out []annotation.Annotation
	for k, a := range s.ans {
		if k.BuildID == buildID {
			out = append(out, a)
		}
	}
	return out, nil
}
