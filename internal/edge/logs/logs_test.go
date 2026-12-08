package logs_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	edgelogs "github.com/steading-ai/thresh/internal/edge/logs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("logs.chunk.upload", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		store  *memStore
		router *edge.Router
		logged *bytes.Buffer
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = newMemStore()
		store.jobs["job-1"] = logs.Job{EnvID: "env-1", State: state.JobRunning}
		store.jobs["job-2"] = logs.Job{EnvID: "env-2", State: state.JobRunning}
		logged = &bytes.Buffer{}
		lg := log.Open(log.Options{Format: log.JSON, Writer: logged})
		router = edge.New(edge.Options{Credentials: svc, Log: lg})
		edgelogs.Register(router, edgelogs.Options{
			Logs: &logs.Service{Store: store, Blobs: store, MaxJobRuntime: time.Hour},
			Log:  lg,
		})
	})

	jobToken := func(envID, jobID string) string {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	agentToken := func(envID string) string {
		GinkgoHelper()
		t, err := svc.IssueAgent(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	upload := func(token, jobID, query string, body []byte, encoding string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v3/jobs/"+jobID+"/chunks?"+query, bytes.NewReader(body))
		req.Header.Set("Authorization", "Token "+token)
		if encoding != "" {
			req.Header.Set("Content-Encoding", encoding)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	chunk := func(token string, seq, offset int, data string) *httptest.ResponseRecorder {
		return upload(token, "job-1", fmt.Sprintf("sequence=%d&offset=%d&size=%d", seq, offset, len(data)), gz(data), "gzip")
	}

	It("stores a chunk, answers a repeat 2xx without storing it again, and refuses other bytes under its sequence with a 4xx that isn't 429", func() {
		token := jobToken("env-1", "job-1")
		Expect(chunk(token, 1, 0, "hello ").Code).To(Equal(http.StatusCreated))
		Expect(chunk(token, 1, 0, "hello ").Code).To(Equal(http.StatusCreated))
		Expect(store.chunks["job-1"]).To(HaveLen(1))

		rec := chunk(token, 1, 0, "HELLO ")
		Expect(rec.Code).To(Equal(http.StatusConflict))
		Expect(rec.Code).NotTo(Equal(http.StatusTooManyRequests))
		Expect(store.chunks["job-1"][1].Sum).NotTo(BeEmpty())
	})

	It("keeps the gzip body as it was sent", func() {
		body := gz("as sent")
		rec := upload(jobToken("env-1", "job-1"), "job-1", "sequence=1&offset=0&size=7", body, "gzip")
		Expect(rec.Code).To(Equal(http.StatusCreated))
		Expect(store.chunks["job-1"][1].Body).To(Equal(body))
	})

	It("answers 400 to a gzip body whose decompressed length differs from size", func() {
		rec := upload(jobToken("env-1", "job-1"), "job-1", "sequence=1&offset=0&size=99", gz("short"), "gzip")
		Expect(rec.Code).To(Equal(http.StatusBadRequest))
		Expect(store.chunks).To(BeEmpty())
	})

	DescribeTable("answers 400 to a query that isn't three unsigned integers",
		func(query string) {
			Expect(upload(jobToken("env-1", "job-1"), "job-1", query, gz("x"), "gzip").Code).To(Equal(http.StatusBadRequest))
		},
		Entry("no sequence", "offset=0&size=1"),
		Entry("a negative offset", "sequence=1&offset=-1&size=1"),
		Entry("a signed size", "sequence=1&offset=0&size=+1"),
		Entry("a size that isn't a number", "sequence=1&offset=0&size=one"),
	)

	It("compresses a chunk sent without an encoding, and refuses another encoding", func() {
		token := jobToken("env-1", "job-1")
		Expect(upload(token, "job-1", "sequence=0&offset=0&size=5", []byte("plain"), "").Code).To(Equal(http.StatusCreated))
		Expect(upload(token, "job-1", "sequence=1&offset=5&size=5", []byte("plain"), "br").Code).To(Equal(http.StatusUnsupportedMediaType))
	})

	It("refuses another job's token with 403, and an agent token of an environment the job isn't bound to with 401", Label(testsupport.Req(25)), func() {
		Expect(chunk(jobToken("env-2", "job-2"), 1, 0, "x").Code).To(Equal(http.StatusForbidden))
		Expect(chunk(agentToken("env-2"), 1, 0, "x").Code).To(Equal(http.StatusUnauthorized))
		Expect(store.chunks).To(BeEmpty())

		Expect(chunk(agentToken("env-1"), 1, 0, "x").Code).To(Equal(http.StatusCreated), "the bound environment's agent token")
	})

	DescribeTable("refuses a chunk it can't take with a 4xx the agent doesn't retry",
		func(query string, data string, want int) {
			Expect(upload(jobToken("env-1", "job-1"), "job-1", query, gz(data), "gzip").Code).To(Equal(want))
			Expect(store.chunks).To(BeEmpty())
		},
		Entry("a size over the largest chunk", fmt.Sprintf("sequence=1&offset=0&size=%d", logs.DefaultMaxChunkSize+1), "x", http.StatusRequestEntityTooLarge),
		Entry("bytes past the last offset", "sequence=1&offset=18446744073709551615&size=1", "x", http.StatusBadRequest),
		Entry("a sequence past ten digits", "sequence=10000000000&offset=0&size=1", "x", http.StatusBadRequest),
	)

	It("answers 503, which the agent retries, when another request is storing the chunk", func() {
		store.fail = logs.ErrBusy
		Expect(chunk(jobToken("env-1", "job-1"), 1, 0, "x").Code).To(Equal(http.StatusServiceUnavailable))
		Expect(logged.String()).NotTo(ContainSubstring("log chunk upload failed"))
	})

	It("refuses a chunk for a job that has ended with 422", func() {
		store.jobs["job-1"] = logs.Job{EnvID: "env-1", State: state.JobFinished}
		Expect(chunk(jobToken("env-1", "job-1"), 1, 0, "late").Code).To(Equal(http.StatusUnprocessableEntity))
	})

	It("answers 500, which the agent retries, when the chunk can't be stored, and never logs its contents", Label(testsupport.Req(27)), func() {
		store.fail = fmt.Errorf("table unavailable")
		rec := chunk(jobToken("env-1", "job-1"), 1, 0, "secret-value-123")
		Expect(rec.Code).To(Equal(http.StatusInternalServerError))
		Expect(logged.String()).To(ContainSubstring("log chunk upload failed"))
		Expect(logged.String()).NotTo(ContainSubstring("secret-value-123"))
	})

	It("answers no message that ends in a suffix the agent retries on", func() {
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range edgelogs.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})
})

func gz(s string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write([]byte(s))
	_ = zw.Close()
	return buf.Bytes()
}

// memStore is logs.Store and logs.Blobs in memory.
type memStore struct {
	mu      sync.Mutex
	jobs    map[string]logs.Job
	chunks  map[string]map[uint64]logs.Chunk
	objects map[string][]byte
	fail    error
}

func newMemStore() *memStore {
	return &memStore{jobs: map[string]logs.Job{}, chunks: map[string]map[uint64]logs.Chunk{}, objects: map[string][]byte{}}
}

func (m *memStore) Job(_ context.Context, id string) (logs.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return logs.Job{}, logs.ErrNotFound
	}
	return j, nil
}

func (m *memStore) PutChunk(_ context.Context, jobID string, c logs.Chunk, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	if m.chunks[jobID] == nil {
		m.chunks[jobID] = map[uint64]logs.Chunk{}
	}
	if _, ok := m.chunks[jobID][c.Sequence]; ok {
		return logs.ErrExists
	}
	m.chunks[jobID][c.Sequence] = c
	return nil
}

func (m *memStore) Chunk(_ context.Context, jobID string, seq uint64) (logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chunks[jobID][seq]
	if !ok {
		return logs.Chunk{}, logs.ErrNotFound
	}
	return c, nil
}

func (m *memStore) Chunks(_ context.Context, jobID string) ([]logs.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []logs.Chunk
	for _, s := range slices.Sorted(maps.Keys(m.chunks[jobID])) {
		out = append(out, m.chunks[jobID][s])
	}
	return out, nil
}

func (m *memStore) ChunksFrom(ctx context.Context, jobID string, first uint64, n int) ([]logs.Chunk, error) {
	all, err := m.Chunks(ctx, jobID)
	var out []logs.Chunk
	for _, c := range all {
		if c.Sequence >= first && len(out) < n {
			out = append(out, c)
		}
	}
	return out, err
}

func (m *memStore) ChunkBefore(ctx context.Context, jobID string, before uint64) (logs.Chunk, error) {
	all, err := m.Chunks(ctx, jobID)
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].Sequence < before {
			return all[i], err
		}
	}
	return logs.Chunk{}, logs.ErrNotFound
}

func (m *memStore) MarkUnordered(context.Context, string, time.Time) error { return nil }

func (m *memStore) Unordered(context.Context, string) (bool, error) { return false, nil }

func (m *memStore) Log(context.Context, string) (logs.Log, error) {
	return logs.Log{}, logs.ErrNotFound
}

func (m *memStore) ChunkPages(ctx context.Context, jobID string, _ uint64, fn func([]logs.Chunk) (bool, error)) error {
	cs, _ := m.Chunks(ctx, jobID)
	_, err := fn(cs)
	return err
}

func (m *memStore) Claim(context.Context, string, string, time.Time, time.Time) error { return nil }

func (m *memStore) PutLog(context.Context, string, string, logs.Log) error { return nil }

func (m *memStore) Upload(context.Context, string, func(io.Writer) error) error { return nil }

func (m *memStore) Create(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; ok {
		return logs.ErrExists
	}
	m.objects[key] = body
	return nil
}

func (m *memStore) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = body
	return nil
}

func (m *memStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.objects[key], nil
}

func (m *memStore) GetRange(_ context.Context, key string, first, last uint64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.objects[key][first : last+1], nil
}
