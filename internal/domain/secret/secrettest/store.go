// Package secrettest provides in-memory secret.Values and secret.Jobs for
// specs.
package secrettest

import (
	"context"
	"fmt"
	"sync"

	"github.com/steading-ai/thresh/internal/domain/secret"
)

// Store is secret.Values and secret.Jobs in memory.
type Store struct {
	mu     sync.Mutex
	values map[string]string
	jobs   map[string]secret.Job
	// Fail, when set, is returned by every Values call.
	Fail error
}

var (
	_ secret.Values = (*Store)(nil)
	_ secret.Jobs   = (*Store)(nil)
)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{values: map[string]string{}, jobs: map[string]secret.Job{}}
}

// AddJob records j.
func (s *Store) AddJob(j secret.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.ID] = j
}

// Names returns a copy of the stored values, by name.
func (s *Store) Names() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for k, v := range s.values {
		out[k] = v
	}
	return out
}

// Job implements secret.Jobs.
func (s *Store) Job(_ context.Context, id string) (secret.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return secret.Job{}, fmt.Errorf("job %s: %w", id, secret.ErrNotFound)
	}
	return j, nil
}

// Get implements secret.Values.
func (s *Store) Get(_ context.Context, name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return "", s.Fail
	}
	v, ok := s.values[name]
	if !ok {
		return "", fmt.Errorf("%s: %w", name, secret.ErrNotFound)
	}
	return v, nil
}

// Put implements secret.Values.
func (s *Store) Put(_ context.Context, name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return s.Fail
	}
	s.values[name] = value
	return nil
}

// Create implements secret.Values.
func (s *Store) Create(_ context.Context, name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return s.Fail
	}
	if _, ok := s.values[name]; ok {
		return fmt.Errorf("%s: %w", name, secret.ErrExists)
	}
	s.values[name] = value
	return nil
}

// Delete implements secret.Values.
func (s *Store) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return s.Fail
	}
	delete(s.values, name)
	return nil
}
