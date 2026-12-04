package logs_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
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
	// claims holds each log's claim, and pages the chunk pages read.
	claims map[string]claim
	pages  int
	// unordered holds the jobs MarkUnordered marked; calls and items
	// count the chunk reads made and the chunk items they returned.
	unordered map[string]bool
	calls     int
	items     int
}

type claim struct {
	token string
	until time.Time
}

// pageSize is how many chunks one of memory's pages holds.
const pageSize = 3

func newMemory() *memory {
	return &memory{
		jobs: map[string]logs.Job{}, chunks: map[string]map[uint64]logs.Chunk{},
		expires: map[string]time.Time{}, logs: map[string]logs.Log{}, objects: map[string][]byte{},
		claims: map[string]claim{}, unordered: map[string]bool{},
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
	m.calls++
	c, ok := m.chunks[jobID][sequence]
	if !ok {
		return logs.Chunk{}, logs.ErrNotFound
	}
	return c, nil
}

func (m *memory) Chunks(_ context.Context, jobID string) ([]logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	m.items += len(m.chunks[jobID])
	var out []logs.Chunk
	for _, seq := range slices.Sorted(maps.Keys(m.chunks[jobID])) {
		out = append(out, m.chunks[jobID][seq])
	}
	return out, nil
}

func (m *memory) ChunksFrom(_ context.Context, jobID string, first uint64, n int) ([]logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	seqs := slices.Sorted(maps.Keys(m.chunks[jobID]))
	at, _ := slices.BinarySearch(seqs, first)
	var out []logs.Chunk
	for _, seq := range seqs[at:min(len(seqs), at+n)] {
		out = append(out, m.chunks[jobID][seq])
	}
	m.items += len(out)
	return out, nil
}

func (m *memory) ChunkBefore(_ context.Context, jobID string, before uint64) (logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	seqs := slices.Sorted(maps.Keys(m.chunks[jobID]))
	at, _ := slices.BinarySearch(seqs, before)
	if at == 0 {
		return logs.Chunk{}, logs.ErrNotFound
	}
	m.items++
	return m.chunks[jobID][seqs[at-1]], nil
}

func (m *memory) MarkUnordered(_ context.Context, jobID string, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unordered[jobID] = true
	return nil
}

func (m *memory) Unordered(_ context.Context, jobID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	return m.unordered[jobID], nil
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

func (m *memory) ChunkPages(_ context.Context, jobID string, first uint64, fn func([]logs.Chunk) (bool, error)) error {
	m.mu.Lock()
	var all []logs.Chunk
	for _, seq := range slices.Sorted(maps.Keys(m.chunks[jobID])) {
		if seq >= first {
			all = append(all, m.chunks[jobID][seq])
		}
	}
	m.mu.Unlock()
	for page := range slices.Chunk(all, pageSize) {
		m.mu.Lock()
		m.pages++
		m.mu.Unlock()
		more, err := fn(page)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

func (m *memory) Claim(_ context.Context, jobID, token string, until, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.logs[jobID]; ok {
		return logs.ErrExists
	}
	if c, ok := m.claims[jobID]; ok && c.until.After(now) {
		return logs.ErrBusy
	}
	m.claims[jobID] = claim{token: token, until: until}
	return nil
}

func (m *memory) PutLog(_ context.Context, jobID, token string, l logs.Log) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claims[jobID].token != token {
		return logs.ErrBusy
	}
	m.logs[jobID] = l
	return nil
}

func (m *memory) Upload(_ context.Context, key string, write func(io.Writer) error) error {
	var buf bytes.Buffer
	if err := write(&buf); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = buf.Bytes()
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
