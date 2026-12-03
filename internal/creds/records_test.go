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
}

func newMemRecords() *memRecords { return &memRecords{records: map[string]creds.Record{}} }

func (m *memRecords) Create(_ context.Context, r creds.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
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
	if r.Revocation == "" || r.Revocation == creds.Outcome {
		r.Revocation, r.RevokedAt = why, at
		m.records[hash] = r
	}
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
