// Package steptest holds an in-memory step.Store and receipt store for
// specs of the step use cases and the edge handlers that call them.
package steptest

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Store is a step.Store and an idempotency.Store in memory. Update
// commits a change's receipt with it, as one transaction does.
type Store struct {
	mu       sync.Mutex
	jobs     map[string]step.Job
	envs     map[string]string
	steps    map[string]map[string]*step.Step
	receipts map[idempotency.Key]idempotency.Receipt
	// Updates counts the changes written.
	Updates int
	// Priorities is each job's priority, as the last priority change set
	// it.
	Priorities map[string]int
	// BeforeUpdate, when set, runs before each Update, as a write that
	// gets there first would.
	BeforeUpdate func(*Store)
}

var (
	_ step.Store        = (*Store)(nil)
	_ idempotency.Store = (*Store)(nil)
)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{
		jobs: map[string]step.Job{}, envs: map[string]string{}, steps: map[string]map[string]*step.Step{},
		receipts: map[idempotency.Key]idempotency.Receipt{}, Priorities: map[string]int{},
	}
}

// AddJob adds a job, held by environment envID when it isn't empty.
func (s *Store) AddJob(j step.Job, envID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.ID] = j
	if envID != "" {
		s.envs[envID] = j.ID
	}
}

// AddStep adds a step with def and jobs to buildID.
func (s *Store) AddStep(buildID, id string, def pipeline.Step, jobs ...build.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(def)
	if err != nil {
		panic(err)
	}
	if s.steps[buildID] == nil {
		s.steps[buildID] = map[string]*step.Step{}
	}
	s.steps[buildID][id] = &step.Step{ID: id, BuildID: buildID, Def: def, Definition: string(raw), Jobs: jobs}
}

// Def returns the definition of step id of buildID.
func (s *Store) Def(buildID, id string) pipeline.Step {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.steps[buildID][id].Def
}

// Job implements step.Store.
func (s *Store) Job(_ context.Context, id string) (step.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return step.Job{}, fmt.Errorf("job %s: %w", id, step.ErrNotFound)
	}
	return j, nil
}

// EnvJob implements step.Store.
func (s *Store) EnvJob(_ context.Context, envID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.envs[envID]
	if !ok {
		return "", fmt.Errorf("environment %s: %w", envID, step.ErrNotFound)
	}
	return id, nil
}

// Steps implements step.Store.
func (s *Store) Steps(_ context.Context, buildID, idOrKey string) ([]step.Step, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.steps[buildID][idOrKey]; ok {
		return []step.Step{*st}, nil
	}
	var out []step.Step
	for _, st := range s.steps[buildID] {
		if st.Def.Key == idOrKey {
			out = append(out, *st)
		}
	}
	return out, nil
}

// Update implements step.Store.
func (s *Store) Update(_ context.Context, c step.Change) error {
	if s.BeforeUpdate != nil {
		s.BeforeUpdate(s)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.steps[c.Step.BuildID][c.Step.ID]
	if cur == nil || cur.Definition != c.Step.Definition {
		return fmt.Errorf("step %s: %w", c.Step.ID, step.ErrStale)
	}
	if w, ok := c.Receipt.(receiptWrite); ok {
		if _, exists := s.receipts[w.key]; exists {
			return fmt.Errorf("receipt: %w", step.ErrStale)
		}
		s.receipts[w.key] = w.receipt
	}
	raw, err := json.Marshal(c.Def)
	if err != nil {
		return err
	}
	cur.Def, cur.Definition = c.Def, string(raw)
	if c.Priority != nil {
		for i, j := range cur.Jobs {
			s.Priorities[j.ID] = *c.Priority
			cur.Jobs[i].Priority = *c.Priority
		}
	}
	s.Updates++
	return nil
}

// SetDef changes step id of buildID's definition, as another write does.
func (s *Store) SetDef(buildID, id string, def pipeline.Step) {
	raw, err := json.Marshal(def)
	if err != nil {
		panic(err)
	}
	st := s.steps[buildID][id]
	st.Def, st.Definition = def, string(raw)
}

type receiptWrite struct {
	key     idempotency.Key
	receipt idempotency.Receipt
}

// Lookup implements idempotency.Store.
func (s *Store) Lookup(_ context.Context, key idempotency.Key) (idempotency.Receipt, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.receipts[key]
	return r, ok, nil
}

// ReceiptWrite implements idempotency.Store.
func (s *Store) ReceiptWrite(key idempotency.Key, hash [32]byte, response []byte, expiresAt time.Time) (idempotency.Write, error) {
	return receiptWrite{key: key, receipt: idempotency.Receipt{Hash: hash, Response: response, ExpiresAt: expiresAt}}, nil
}
