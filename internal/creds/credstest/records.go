// Package credstest provides an in-memory creds.Records for specs.
package credstest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/creds"
)

// Records is creds.Records in memory.
type Records struct {
	mu   sync.Mutex
	m    map[string]creds.Record
	live map[string]string
}

var _ creds.Records = (*Records)(nil)

// NewRecords returns an empty store.
func NewRecords() *Records {
	return &Records{m: map[string]creds.Record{}, live: map[string]string{}}
}

// Create implements creds.Records.
func (r *Records) Create(_ context.Context, rec creds.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.m[rec.Hash]; ok {
		return errors.New("records: exists")
	}
	r.m[rec.Hash] = rec
	return nil
}

// Get implements creds.Records.
func (r *Records) Get(_ context.Context, hash string) (creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	return rec, nil
}

// Revoke implements creds.Records.
func (r *Records) Revoke(_ context.Context, hash string, why creds.Revocation, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.ErrTokenUnknown
	}
	if rec.Revocation != "" && rec.Revocation != creds.Outcome {
		return creds.ErrTokenRevoked
	}
	rec.Revocation, rec.RevokedAt = why, at
	r.m[hash] = rec
	return nil
}

// ByEnvironment implements creds.Records.
func (r *Records) ByEnvironment(_ context.Context, envID string, kind creds.Kind) ([]creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []creds.Record
	for _, rec := range r.m {
		if rec.EnvID == envID && rec.Kind == kind {
			out = append(out, rec)
		}
	}
	return out, nil
}

// LiveAgent implements creds.Records.
func (r *Records) LiveAgent(_ context.Context, envID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.live[envID], nil
}

// ReplaceAgent implements creds.Records.
func (r *Records) ReplaceAgent(_ context.Context, rec creds.Record, previous string, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.live[rec.EnvID] != previous {
		return creds.ErrConflict
	}
	if previous != "" {
		old := r.m[previous]
		old.Revocation, old.RevokedAt = creds.Replaced, at
		r.m[previous] = old
	}
	r.m[rec.Hash] = rec
	r.live[rec.EnvID] = rec.Hash
	return nil
}
