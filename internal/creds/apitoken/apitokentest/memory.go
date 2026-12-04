// Package apitokentest is an in-memory apitoken.Store for specs.
package apitokentest

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
)

// Memory keeps tokens in memory. Its zero value is ready to use. It
// records receipts in Receipts, in the order written, and passes each to
// Committed, when set, as it writes it.
type Memory struct {
	mu        sync.Mutex
	byID      map[string]apitoken.Token
	hashes    map[string]string
	Receipts  []idempotency.Write
	Committed func(idempotency.Write)
}

var _ apitoken.Store = (*Memory)(nil)

// Create implements apitoken.Store.
func (m *Memory) Create(_ context.Context, t apitoken.Token, hash string, receipt idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.byID == nil {
		m.byID, m.hashes = map[string]apitoken.Token{}, map[string]string{}
	}
	m.byID[t.ID] = clone(t)
	m.hashes[hash] = t.ID
	m.receipt(receipt)
	return nil
}

// ByHash implements apitoken.Store.
func (m *Memory) ByHash(_ context.Context, hash string) (apitoken.Token, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.hashes[hash]
	if !ok {
		return apitoken.Token{}, apitoken.ErrUnknown
	}
	return clone(m.byID[id]), nil
}

// Get implements apitoken.Store.
func (m *Memory) Get(_ context.Context, id string) (apitoken.Token, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.byID[id]
	if !ok {
		return apitoken.Token{}, apitoken.ErrNotFound
	}
	return clone(t), nil
}

// Revoke implements apitoken.Store.
func (m *Memory) Revoke(_ context.Context, id string, at time.Time, receipt idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.byID[id]
	switch {
	case !ok:
		return apitoken.ErrNotFound
	case !t.RevokedAt.IsZero():
		return apitoken.ErrRevoked
	}
	t.RevokedAt = at
	m.byID[id] = t
	m.receipt(receipt)
	return nil
}

// Commit implements apitoken.Store.
func (m *Memory) Commit(_ context.Context, receipt idempotency.Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.receipt(receipt)
	return nil
}

// List implements apitoken.Store.
func (m *Memory) List(_ context.Context, includeRevoked bool, after string, limit int) ([]apitoken.Token, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []apitoken.Token
	for _, t := range m.byID {
		if (includeRevoked || t.RevokedAt.IsZero()) && (after == "" || t.ID < after) {
			all = append(all, clone(t))
		}
	}
	slices.SortFunc(all, func(a, b apitoken.Token) int { return strings.Compare(b.ID, a.ID) })
	if len(all) <= limit {
		return all, "", nil
	}
	return all[:limit], all[limit-1].ID, nil
}

func (m *Memory) receipt(w idempotency.Write) {
	if w == nil {
		return
	}
	m.Receipts = append(m.Receipts, w)
	if m.Committed != nil {
		m.Committed(w)
	}
}

func clone(t apitoken.Token) apitoken.Token {
	t.Pipelines = slices.Clone(t.Pipelines)
	return t
}
