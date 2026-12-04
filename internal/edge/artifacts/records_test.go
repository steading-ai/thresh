package artifacts_test

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/creds"
)

// records is creds.Records in memory.
type records struct {
	mu   sync.Mutex
	m    map[string]creds.Record
	live map[string]string
}

func newRecords() *records {
	return &records{m: map[string]creds.Record{}, live: map[string]string{}}
}

func (r *records) Create(_ context.Context, rec creds.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.m[rec.Hash]; ok {
		return errors.New("records: exists")
	}
	r.m[rec.Hash] = rec
	return nil
}

func (r *records) Get(_ context.Context, hash string) (creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	return rec, nil
}

func (r *records) Revoke(_ context.Context, hash string, why creds.Revocation, at time.Time) error {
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

func (r *records) ByEnvironment(_ context.Context, envID string, kind creds.Kind) ([]creds.Record, error) {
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

func (r *records) LiveAgent(_ context.Context, envID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.live[envID], nil
}

func (r *records) ReplaceAgent(_ context.Context, rec creds.Record, previous string, at time.Time) error {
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
