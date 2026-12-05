// Package cachetest provides an in-memory cache.Store for specs.
package cachetest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/cache"
)

// Store is cache.Store in memory.
type Store struct {
	mu      sync.Mutex
	jobs    map[string]cache.Job
	entries map[string]cache.Entry
	uploads map[string]cache.Upload
	// BeforeCommit, when set, runs before each Commit checks its
	// condition, outside the store's lock, so a spec can interleave
	// another commit.
	BeforeCommit func()
	// CommitErr, when set, is what the next Commit fails with, writing
	// nothing.
	CommitErr error
}

var _ cache.Store = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{jobs: map[string]cache.Job{}, entries: map[string]cache.Entry{}, uploads: map[string]cache.Upload{}}
}

// AddJob records j.
func (s *Store) AddJob(j cache.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.ID] = j
}

// Entries returns a copy of every stored entry.
func (s *Store) Entries() []cache.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []cache.Entry
	for _, e := range s.entries {
		out = append(out, e)
	}
	return out
}

// key is the map key of the entry at a in sc.
func key(sc cache.Scope, a cache.Address) string {
	return strings.Join([]string{sc.ClusterID, sc.Registry, sc.PipelineID, fmt.Sprintf("%q", a.Paths), fmt.Sprintf("%q", a.Values())}, "\x00")
}

// Job implements cache.Store.
func (s *Store) Job(_ context.Context, id string) (cache.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return cache.Job{}, fmt.Errorf("job %s: %w", id, cache.ErrNotFound)
	}
	return j, nil
}

// Entry implements cache.Store.
func (s *Store) Entry(_ context.Context, sc cache.Scope, a cache.Address) (cache.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key(sc, a)]
	if !ok {
		return cache.Entry{}, fmt.Errorf("entry: %w", cache.ErrNotFound)
	}
	return e, nil
}

// Prefix implements cache.Store.
func (s *Store) Prefix(_ context.Context, sc cache.Scope, paths, values []string, at time.Time, limit int) ([]cache.Entry, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []cache.Entry
	for _, e := range s.entries {
		v := e.Values()
		if !e.Scope.Same(sc) || !at.Before(e.ExpiresAt) || !slices.Equal(e.Paths, paths) || len(v) < len(values) || !slices.Equal(v[:len(values)], values) {
			continue
		}
		if len(out) == limit {
			return out, true, nil
		}
		out = append(out, e)
	}
	return out, false, nil
}

// PutUpload implements cache.Store.
func (s *Store) PutUpload(_ context.Context, u cache.Upload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uploads[u.ID] = u
	return nil
}

// Upload implements cache.Store.
func (s *Store) Upload(_ context.Context, id string) (cache.Upload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[id]
	if !ok {
		return cache.Upload{}, fmt.Errorf("upload %s: %w", id, cache.ErrNotFound)
	}
	return u, nil
}

// Commit implements cache.Store.
func (s *Store) Commit(_ context.Context, u cache.Upload, e cache.Entry) error {
	if s.BeforeCommit != nil {
		s.BeforeCommit()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.CommitErr; err != nil {
		s.CommitErr = nil
		return err
	}
	if s.uploads[u.ID].Committed {
		return fmt.Errorf("upload %s: %w", u.ID, cache.ErrConflict)
	}
	u.Committed = true
	s.uploads[u.ID] = u
	s.entries[key(e.Scope, e.Address)] = e
	return nil
}

// Delete implements cache.Store.
func (s *Store) Delete(_ context.Context, sc cache.Scope, a cache.Address, uploadID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := key(sc, a)
	e, ok := s.entries[k]
	if !ok || (uploadID != "" && e.UploadID != uploadID) {
		return false, nil
	}
	delete(s.entries, k)
	return true, nil
}

// Refresh implements cache.Store.
func (s *Store) Refresh(_ context.Context, sc cache.Scope, a cache.Address, uploadID string, expires time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := key(sc, a)
	e, ok := s.entries[k]
	if !ok || (uploadID != "" && e.UploadID != uploadID) {
		return false, nil
	}
	e.ExpiresAt = expires
	s.entries[k] = e
	return true, nil
}
