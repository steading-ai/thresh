package creds_test

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/creds"
)

// memRecords is creds.Records in memory, with the store's revocation rule.
type memRecords struct {
	mu      sync.Mutex
	records map[string]creds.Record
	order   []string
	live    map[string]string
}

func newMemRecords() *memRecords {
	return &memRecords{records: map[string]creds.Record{}, live: map[string]string{}}
}

func (m *memRecords) Create(_ context.Context, r creds.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.create(r)
}

func (m *memRecords) create(r creds.Record) error {
	if _, ok := m.records[r.Hash]; ok {
		return errors.New("memRecords: exists")
	}
	m.records[r.Hash] = r
	m.order = append(m.order, r.Hash)
	return nil
}

func (m *memRecords) Get(_ context.Context, hash string) (creds.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[hash]
	if !ok {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	return r, nil
}

func (m *memRecords) Revoke(_ context.Context, hash string, why creds.Revocation, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[hash]
	if !ok {
		return creds.ErrTokenUnknown
	}
	if r.Revocation != "" && r.Revocation != creds.Outcome {
		return creds.ErrTokenRevoked
	}
	r.Revocation, r.RevokedAt = why, at
	m.records[hash] = r
	return nil
}

func (m *memRecords) LiveAgent(_ context.Context, envID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.live[envID], nil
}

func (m *memRecords) ReplaceAgent(_ context.Context, r creds.Record, previous string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.live[r.EnvID] != previous {
		return creds.ErrConflict
	}
	if previous != "" {
		old := m.records[previous]
		if old.Revocation != "" {
			return creds.ErrTokenRevoked
		}
		old.Revocation, old.RevokedAt = creds.Replaced, at
		m.records[previous] = old
	}
	if err := m.create(r); err != nil {
		return err
	}
	m.live[r.EnvID] = r.Hash
	return nil
}

func (m *memRecords) ByEnvironment(_ context.Context, envID string, kind creds.Kind) ([]creds.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []creds.Record
	for _, h := range m.order {
		if r := m.records[h]; r.EnvID == envID && r.Kind == kind {
			out = append(out, r)
		}
	}
	return out, nil
}
