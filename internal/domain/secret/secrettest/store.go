// Package secrettest provides in-memory secret.Values, secret.Jobs and
// secret.Meta for specs.
package secrettest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/secret"
)

// Store is secret.Values, secret.Jobs and secret.Meta in memory.
type Store struct {
	mu      sync.Mutex
	values  map[string]string
	jobs    map[string]secret.Job
	records map[secret.Scope]map[string]record
	// Fail, when set, is returned by every Values call.
	Fail error
	// BeforeWritten, when set, runs as Written begins, for a spec to act
	// between a value's write and its record's.
	BeforeWritten func()
}

var (
	_ secret.Values = (*Store)(nil)
	_ secret.Jobs   = (*Store)(nil)
	_ secret.Meta   = (*Store)(nil)
)

// record is a secret's record, and whether its value was written.
type record struct {
	info    secret.Info
	written bool
	// receipts counts the receipts its writes carried.
	receipts int
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{values: map[string]string{}, jobs: map[string]secret.Job{}, records: map[secret.Scope]map[string]record{}}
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

// Info implements secret.Meta.
func (s *Store) Info(_ context.Context, scope secret.Scope, key string) (secret.Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[scope][key]
	if !ok {
		return secret.Info{}, fmt.Errorf("%s: %w", key, secret.ErrNotFound)
	}
	return r.info, nil
}

// List implements secret.Meta.
func (s *Store) List(_ context.Context, scope secret.Scope) ([]secret.Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []secret.Info
	for _, k := range slices.Sorted(maps.Keys(s.records[scope])) {
		out = append(out, s.records[scope][k].info)
	}
	return out, nil
}

// Begin implements secret.Meta.
func (s *Store) Begin(_ context.Context, scope secret.Scope, key string, at time.Time, create bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[scope][key]
	switch {
	case ok && create && r.written:
		return fmt.Errorf("%s: %w", key, secret.ErrExists)
	case ok && !create:
		return nil
	}
	if s.records[scope] == nil {
		s.records[scope] = map[string]record{}
	}
	s.records[scope][key] = record{info: secret.Info{Scope: scope, Key: key, CreatedAt: at}}
	return nil
}

// Written implements secret.Meta.
func (s *Store) Written(_ context.Context, info secret.Info, receipt idempotency.Write) error {
	if s.BeforeWritten != nil {
		s.BeforeWritten()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[info.Scope][info.Key]
	if !ok {
		return fmt.Errorf("%s: %w", info.Key, secret.ErrNotFound)
	}
	r.info.UpdatedAt, r.written = info.UpdatedAt, true
	if receipt != nil {
		r.receipts++
	}
	s.records[info.Scope][info.Key] = r
	return nil
}

// Remove implements secret.Meta.
func (s *Store) Remove(_ context.Context, scope secret.Scope, key string, _ idempotency.Write) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[scope][key]; !ok {
		return fmt.Errorf("%s: %w", key, secret.ErrNotFound)
	}
	delete(s.records[scope], key)
	return nil
}

// Receipts returns how many receipts key of scope's record's writes
// carried.
func (s *Store) Receipts(scope secret.Scope, key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.records[scope][key].receipts
}
