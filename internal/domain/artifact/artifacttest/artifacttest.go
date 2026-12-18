// Package artifacttest is an in-memory artifact.Store and a recording
// artifact.Storage for specs.
package artifacttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/steading-ai/thresh/internal/domain/artifact"
)

// ErrLost is what CreateBatch returns, after writing the batch, when
// LoseCommit is set: a commit whose answer never arrived.
var ErrLost = errors.New("artifacttest: the commit's answer was lost")

// Store is artifact.Store in memory. Set its maps' entries to seed jobs,
// environments and steps.
type Store struct {
	mu       sync.Mutex
	JobsByID map[string]artifact.Job
	EnvJobs  map[string]string
	StepsOf  map[string][]artifact.Step
	// Parents maps a build to the build that triggered it.
	Parents   map[string]string
	batches   map[string]artifact.Batch
	artifacts map[string]artifact.Artifact
	// Order is the IDs of the artifacts written, in order.
	Order []string
	// Stale makes the next SetState of an artifact fail stale after
	// settling it as the given state, as a concurrent update would.
	Stale map[string]artifact.State
	// BeforeCreate, when set, runs at the start of each CreateBatch, as a
	// concurrent create would; it is cleared first, so it runs once.
	BeforeCreate func()
	// LoseCommit makes the next CreateBatch write the batch and return
	// ErrLost.
	LoseCommit bool
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{
		JobsByID: map[string]artifact.Job{}, EnvJobs: map[string]string{}, StepsOf: map[string][]artifact.Step{}, Parents: map[string]string{},
		batches: map[string]artifact.Batch{}, artifacts: map[string]artifact.Artifact{}, Stale: map[string]artifact.State{},
	}
}

// Job implements artifact.Store.
func (m *Store) Job(_ context.Context, id string) (artifact.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.JobsByID[id]
	if !ok {
		return artifact.Job{}, fmt.Errorf("job %s: %w", id, artifact.ErrNotFound)
	}
	return j, nil
}

// ParentBuild implements artifact.Store.
func (m *Store) ParentBuild(_ context.Context, buildID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Parents[buildID], nil
}

// EnvJob implements artifact.Store.
func (m *Store) EnvJob(_ context.Context, envID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.EnvJobs[envID]
	if !ok {
		return "", fmt.Errorf("env %s: %w", envID, artifact.ErrNotFound)
	}
	return j, nil
}

// Batch implements artifact.Store.
func (m *Store) Batch(_ context.Context, buildID, batchID string) (artifact.Batch, []artifact.Artifact, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.batches[buildID+"/"+batchID]
	if !ok {
		return artifact.Batch{}, nil, fmt.Errorf("batch %s: %w", batchID, artifact.ErrNotFound)
	}
	var as []artifact.Artifact
	for _, id := range b.ArtifactIDs {
		as = append(as, m.artifacts[id])
	}
	return b, as, nil
}

// CreateBatch implements artifact.Store.
func (m *Store) CreateBatch(_ context.Context, b artifact.Batch, as []artifact.Artifact) error {
	m.mu.Lock()
	before := m.BeforeCreate
	m.BeforeCreate = nil
	m.mu.Unlock()
	if before != nil {
		before()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.batches[b.BuildID+"/"+b.ID]; ok {
		return fmt.Errorf("batch %s: %w", b.ID, artifact.ErrExists)
	}
	m.batches[b.BuildID+"/"+b.ID] = b
	for _, a := range as {
		m.artifacts[a.ID] = a
		m.Order = append(m.Order, a.ID)
	}
	if m.LoseCommit {
		m.LoseCommit = false
		return ErrLost
	}
	return nil
}

// Artifact implements artifact.Store.
func (m *Store) Artifact(_ context.Context, buildID, id string) (artifact.Artifact, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.artifacts[id]
	if !ok || a.BuildID != buildID {
		return artifact.Artifact{}, fmt.Errorf("artifact %s: %w", id, artifact.ErrNotFound)
	}
	return a, nil
}

// SetState implements artifact.Store.
func (m *Store) SetState(_ context.Context, _, id string, s artifact.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.artifacts[id]
	if to, ok := m.Stale[id]; ok {
		delete(m.Stale, id)
		a.State = to
		m.artifacts[id] = a
	}
	if a.State != artifact.New {
		return artifact.ErrStale
	}
	a.State = s
	m.artifacts[id] = a
	return nil
}

// Artifacts implements artifact.Store.
func (m *Store) Artifacts(_ context.Context, buildID string) ([]artifact.Artifact, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []artifact.Artifact
	for _, id := range m.Order {
		if a := m.artifacts[id]; a.BuildID == buildID {
			out = append(out, a)
		}
	}
	return out, nil
}

// Steps implements artifact.Store.
func (m *Store) Steps(_ context.Context, buildID string) ([]artifact.Step, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.StepsOf[buildID]), nil
}

// Jobs implements artifact.Store.
func (m *Store) Jobs(_ context.Context, ids []string) (map[string]artifact.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]artifact.Job{}
	for _, id := range ids {
		if j, ok := m.JobsByID[id]; ok {
			out[id] = j
		}
	}
	return out, nil
}

// State returns artifact id's state.
func (m *Store) State(id string) artifact.State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.artifacts[id].State
}

// Storage is artifact.Storage that records its calls. A completed upload
// leaves an object of the summed part sizes PartURL signed.
type Storage struct {
	mu sync.Mutex
	// Uploads counts the multipart uploads started.
	Uploads int
	// Completed and Aborted record each upload's completion and aborts.
	Completed map[string][]artifact.Part
	Aborted   map[string]int
	gone      map[string]bool
	// Objects are the sizes of the objects stored, by key.
	Objects map[string]int64
	sizes   map[string]map[int]int64
}

// NewStorage returns an empty Storage.
func NewStorage() *Storage {
	return &Storage{
		Completed: map[string][]artifact.Part{}, Aborted: map[string]int{}, gone: map[string]bool{},
		Objects: map[string]int64{}, sizes: map[string]map[int]int64{},
	}
}

// PostForm implements artifact.Storage.
func (s *Storage) PostForm(_ context.Context, key, contentType string, size int64) (artifact.Form, error) {
	return artifact.Form{URL: "https://store.example/bucket", Fields: map[string]string{
		"key": key, "Content-Type": contentType, "size": strconv.FormatInt(size, 10),
	}}, nil
}

// CreateMultipart implements artifact.Storage.
func (s *Storage) CreateMultipart(context.Context, string, string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Uploads++
	id := fmt.Sprintf("upload-%d", s.Uploads)
	s.sizes[id] = map[int]int64{}
	return id, nil
}

// PartURL implements artifact.Storage.
func (s *Storage) PartURL(_ context.Context, key, uploadID string, part int, size int64) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sizes[uploadID][part] = size
	return fmt.Sprintf("https://store.example/bucket/%s?uploadId=%s&partNumber=%d&size=%d", key, uploadID, part, size), nil
}

// Complete implements artifact.Storage.
func (s *Storage) Complete(_ context.Context, key, uploadID string, parts []artifact.Part) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone[uploadID] {
		return artifact.ErrNoUpload
	}
	s.Completed[uploadID] = parts
	s.gone[uploadID] = true
	var total int64
	for _, p := range parts {
		total += s.sizes[uploadID][p.Number]
	}
	s.Objects[key] = total
	return nil
}

// Abort implements artifact.Storage.
func (s *Storage) Abort(_ context.Context, _, uploadID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Aborted[uploadID]++
	s.gone[uploadID] = true
	return nil
}

// Size implements artifact.Storage.
func (s *Storage) Size(_ context.Context, key string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.Objects[key]
	if !ok {
		return 0, fmt.Errorf("object %s: %w", key, artifact.ErrNotFound)
	}
	return n, nil
}

// GetURL implements artifact.Storage.
func (s *Storage) GetURL(_ context.Context, key string) (string, error) {
	return "https://store.example/bucket/" + key + "?X-Amz-Signature=x", nil
}
