// Package metadatatest provides an in-memory metadata.Store for specs.
package metadatatest

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/steading-ai/thresh/internal/domain/metadata"
)

// Store is metadata.Store in memory.
type Store struct {
	mu     sync.Mutex
	jobs   map[string]metadata.Job
	envs   map[string]string
	values map[string]map[string]string
	// Parents maps a build to the build that triggered it.
	Parents map[string]string
	// Sets counts the Set calls, each one transaction.
	Sets int
}

var _ metadata.Store = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{jobs: map[string]metadata.Job{}, envs: map[string]string{}, values: map[string]map[string]string{}, Parents: map[string]string{}}
}

// ParentBuild implements metadata.Store.
func (s *Store) ParentBuild(_ context.Context, buildID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Parents[buildID], nil
}

// AddJob records job j, held by environment j.EnvID when it is set.
func (s *Store) AddJob(j metadata.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.ID] = j
	if j.EnvID != "" {
		s.envs[j.EnvID] = j.ID
	}
}

// Values returns a copy of the build's meta-data.
func (s *Store) Values(buildID string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for k, v := range s.values[buildID] {
		out[k] = v
	}
	return out
}

// Job implements metadata.Store.
func (s *Store) Job(_ context.Context, id string) (metadata.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return metadata.Job{}, fmt.Errorf("job %s: %w", id, metadata.ErrNotFound)
	}
	return j, nil
}

// EnvJob implements metadata.Store.
func (s *Store) EnvJob(_ context.Context, envID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.envs[envID]
	if !ok {
		return "", fmt.Errorf("environment %s: %w", envID, metadata.ErrNotFound)
	}
	return id, nil
}

// Set implements metadata.Store.
func (s *Store) Set(_ context.Context, buildID string, es []metadata.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Sets++
	if s.values[buildID] == nil {
		s.values[buildID] = map[string]string{}
	}
	for _, e := range es {
		s.values[buildID][e.Key] = e.Value
	}
	return nil
}

// Get implements metadata.Store.
func (s *Store) Get(_ context.Context, buildID, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.values[buildID][key]
	if !ok {
		return "", fmt.Errorf("key %q: %w", key, metadata.ErrNotFound)
	}
	return v, nil
}

// Keys implements metadata.Store.
func (s *Store) Keys(_ context.Context, buildID string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.values[buildID]))
	for k := range s.values[buildID] {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys, nil
}
