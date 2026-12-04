package handlers_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type queue struct{ jobs []string }

func (q *queue) Enqueue(_ context.Context, jobID string) error {
	q.jobs = append(q.jobs, jobID)
	return nil
}

var _ = Describe("The log handlers", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	It("asks for a job's log to be compacted when the job enters a terminal state, and only then", func(ctx SpecContext) {
		q := &queue{}
		reg := &reactor.Registry{}
		handlers.Logs(reg, q)
		change := func(from, to state.JobState) reactor.Change {
			c := reactor.Change{Entity: reactor.EntityJob, New: provision.Job{ID: "J", State: to}}
			if from != "" {
				c.Old = provision.Job{ID: "J", State: from}
			}
			return c
		}
		for _, c := range []reactor.Change{
			change(state.JobAcquired, state.JobRunning),
			change(state.JobRunning, state.JobFinished),
			change(state.JobFinished, state.JobFinished),
			change(state.JobCanceling, state.JobCanceled),
		} {
			Expect(reg.Dispatch(ctx, c)).To(Succeed())
		}
		Expect(q.jobs).To(Equal([]string{"J", "J"}))
	})

	It("compacts each message's job's log, and reports only the messages that fail", func(ctx SpecContext) {
		s := &logStore{}
		svc := &logs.Service{Store: s, Blobs: s}
		resp, err := handlers.Compact(svc, log.Discard())(ctx, events.SQSEvent{Records: []events.SQSMessage{
			{MessageId: "ok", Body: `{"job_id":"J"}`},
			{MessageId: "garbled", Body: `{`},
			{MessageId: "empty", Body: `{}`},
			{MessageId: "failing", Body: `{"job_id":"BROKEN"}`},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(ConsistOf(
			events.SQSBatchItemFailure{ItemIdentifier: "garbled"},
			events.SQSBatchItemFailure{ItemIdentifier: "empty"},
			events.SQSBatchItemFailure{ItemIdentifier: "failing"},
		))
		Expect(s.compacted).To(Equal([]string{"J"}))
	})
})

// logStore is a logs.Store and logs.Blobs holding one chunk for every
// job, except BROKEN, whose chunks can't be read.
type logStore struct{ compacted []string }

func (s *logStore) Job(context.Context, string) (logs.Job, error) {
	return logs.Job{}, logs.ErrNotFound
}

func (s *logStore) PutChunk(context.Context, string, logs.Chunk, time.Time) error {
	return nil
}

func (s *logStore) Chunk(context.Context, string, uint64) (logs.Chunk, error) {
	return logs.Chunk{}, logs.ErrNotFound
}

func (s *logStore) Chunks(_ context.Context, jobID string) ([]logs.Chunk, error) {
	if jobID == "BROKEN" {
		return nil, errors.New("table unavailable")
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write([]byte("x"))
	_ = zw.Close()
	return []logs.Chunk{{Sequence: 1, Size: 1, Body: buf.Bytes()}}, nil
}

func (s *logStore) ChunksFrom(ctx context.Context, jobID string, first uint64, n int) ([]logs.Chunk, error) {
	all, err := s.Chunks(ctx, jobID)
	var out []logs.Chunk
	for _, c := range all {
		if c.Sequence >= first && len(out) < n {
			out = append(out, c)
		}
	}
	return out, err
}

func (s *logStore) ChunkBefore(ctx context.Context, jobID string, before uint64) (logs.Chunk, error) {
	all, err := s.Chunks(ctx, jobID)
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].Sequence < before {
			return all[i], err
		}
	}
	return logs.Chunk{}, logs.ErrNotFound
}

func (s *logStore) MarkUnordered(context.Context, string, time.Time) error { return nil }

func (s *logStore) Unordered(context.Context, string) (bool, error) { return false, nil }

func (s *logStore) ChunkPages(ctx context.Context, jobID string, _ uint64, fn func([]logs.Chunk) (bool, error)) error {
	cs, err := s.Chunks(ctx, jobID)
	if err != nil {
		return err
	}
	_, err = fn(cs)
	return err
}

func (s *logStore) Claim(context.Context, string, string, time.Time, time.Time) error { return nil }

func (s *logStore) Log(context.Context, string) (logs.Log, error) {
	return logs.Log{}, logs.ErrNotFound
}

func (s *logStore) PutLog(_ context.Context, jobID, _ string, _ logs.Log) error {
	s.compacted = append(s.compacted, jobID)
	return nil
}
func (s *logStore) Create(context.Context, string, []byte) error { return nil }
func (s *logStore) Put(context.Context, string, []byte) error    { return nil }
func (s *logStore) Get(context.Context, string) ([]byte, error)  { return nil, nil }
func (s *logStore) GetRange(context.Context, string, uint64, uint64) ([]byte, error) {
	return nil, nil
}

func (s *logStore) Upload(_ context.Context, _ string, write func(io.Writer) error) error {
	return write(io.Discard)
}
