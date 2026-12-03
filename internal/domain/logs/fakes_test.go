package logs_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// memory is a Store and Blobs in memory.
type memory struct {
	mu      sync.Mutex
	jobs    map[string]logs.Job
	chunks  map[string]map[uint64]logs.Chunk
	expires map[string]time.Time
	logs    map[string]logs.Log
	objects map[string][]byte
	ranges  int
}

func newMemory() *memory {
	return &memory{
		jobs: map[string]logs.Job{}, chunks: map[string]map[uint64]logs.Chunk{},
		expires: map[string]time.Time{}, logs: map[string]logs.Log{}, objects: map[string][]byte{},
	}
}

func (m *memory) running(jobID, envID string) {
	m.jobs[jobID] = logs.Job{EnvID: envID, State: state.JobRunning}
}

func (m *memory) Job(_ context.Context, id string) (logs.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return logs.Job{}, fmt.Errorf("job %s: %w", id, logs.ErrNotFound)
	}
	return j, nil
}

func (m *memory) PutChunk(_ context.Context, jobID string, c logs.Chunk, expires time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.chunks[jobID] == nil {
		m.chunks[jobID] = map[uint64]logs.Chunk{}
	}
	if _, ok := m.chunks[jobID][c.Sequence]; ok {
		return fmt.Errorf("chunk %d: %w", c.Sequence, logs.ErrExists)
	}
	m.chunks[jobID][c.Sequence] = c
	m.expires[fmt.Sprintf("%s/%d", jobID, c.Sequence)] = expires
	return nil
}

func (m *memory) Chunk(_ context.Context, jobID string, sequence uint64) (logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chunks[jobID][sequence]
	if !ok {
		return logs.Chunk{}, logs.ErrNotFound
	}
	return c, nil
}

func (m *memory) Chunks(_ context.Context, jobID string) ([]logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []logs.Chunk
	for _, seq := range slices.Sorted(maps.Keys(m.chunks[jobID])) {
		out = append(out, m.chunks[jobID][seq])
	}
	return out, nil
}

func (m *memory) Log(_ context.Context, jobID string) (logs.Log, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.logs[jobID]
	if !ok {
		return logs.Log{}, logs.ErrNotFound
	}
	return l, nil
}

func (m *memory) PutLog(_ context.Context, jobID string, l logs.Log) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs[jobID] = l
	return nil
}

func (m *memory) Create(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; ok {
		return logs.ErrExists
	}
	m.objects[key] = slices.Clone(body)
	return nil
}

func (m *memory) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = slices.Clone(body)
	return nil
}

func (m *memory) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[key]
	if !ok {
		return nil, logs.ErrNotFound
	}
	return b, nil
}

func (m *memory) GetRange(_ context.Context, key string, first, last uint64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ranges++
	return m.objects[key][first : last+1], nil
}

// gz compresses b as the agent does, afresh each call.
func gz(b []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write(b)
	Expect(err).NotTo(HaveOccurred())
	Expect(zw.Close()).To(Succeed())
	return buf.Bytes()
}
