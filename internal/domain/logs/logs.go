// Package logs keeps job logs (docs/adr/0008-log-storage.md): it takes the
// agent's chunks, keeps each sequence once, reads a log back by byte
// offset in offset order with its gaps, and compacts an ended job's log
// into one object with an offset table. The log is defined by each
// chunk's (offset, size), never by the order chunks arrive in (R10).
package logs

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Chunk is one stored chunk. Body is the gzip body as received, for a
// chunk stored inline; Key names the object holding it otherwise. Sum is
// the SHA-256 of the uncompressed bytes, which tells a repeat of a chunk
// from another chunk under its sequence, since the agent compresses a
// retry afresh.
type Chunk struct {
	Sequence uint64
	Offset   uint64
	Size     uint64
	Sum      string
	Body     []byte
	Key      string
}

// Job is what the use cases read of a job.
type Job struct {
	EnvID string
	State state.JobState
}

// Log is a compacted log's record.
type Log struct {
	// Object holds the log's chunks as a series of gzip members, and
	// Index the offset table of those members.
	Object, Index string
	Length        uint64
	Gaps          []Gap
}

// Gap is a byte range no chunk covers, [Offset, End).
type Gap struct {
	Offset uint64 `json:"offset"`
	End    uint64 `json:"end"`
}

// Store reads and writes chunk and log items.
type Store interface {
	// Job returns an error wrapping ErrNotFound when there is no job.
	Job(ctx context.Context, id string) (Job, error)
	// PutChunk writes c unless its sequence is stored, which fails with
	// an error wrapping ErrExists. expires is when TTL may remove it.
	PutChunk(ctx context.Context, jobID string, c Chunk, expires time.Time) error
	// Chunk returns the chunk at a sequence, read consistently.
	Chunk(ctx context.Context, jobID string, sequence uint64) (Chunk, error)
	// Chunks returns every chunk of a job in sequence order, read
	// consistently.
	Chunks(ctx context.Context, jobID string) ([]Chunk, error)
	// ChunksFrom returns at most n of a job's chunks from sequence first
	// on, in sequence order, read consistently.
	ChunksFrom(ctx context.Context, jobID string, first uint64, n int) ([]Chunk, error)
	// ChunkBefore returns the chunk with the highest sequence below
	// before, read consistently, or an error wrapping ErrNotFound when
	// there is none.
	ChunkBefore(ctx context.Context, jobID string, before uint64) (Chunk, error)
	// MarkUnordered records that a job's chunks are out of offset order;
	// expires is when TTL may remove the record.
	MarkUnordered(ctx context.Context, jobID string, expires time.Time) error
	// Unordered reports whether MarkUnordered recorded a job's chunks as
	// out of offset order, read consistently.
	Unordered(ctx context.Context, jobID string) (bool, error)
	// ChunkPages calls fn with a job's chunks from sequence first on, in
	// sequence order and a page at a time, read eventually consistently,
	// until they end or fn returns false or an error. A page holds a
	// bounded number of chunks.
	ChunkPages(ctx context.Context, jobID string, first uint64, fn func([]Chunk) (bool, error)) error
	// Log returns a compacted log's record, or an error wrapping
	// ErrNotFound while the log is live.
	Log(ctx context.Context, jobID string) (Log, error)
	// Claim takes the right to compact a job's log until until, under
	// token. It fails with an error wrapping ErrExists when the log is
	// compacted, and ErrBusy while another token's claim lasts.
	Claim(ctx context.Context, jobID, token string, until, now time.Time) error
	// PutLog records a compacted log, while token's claim holds; it
	// fails with an error wrapping ErrBusy otherwise.
	PutLog(ctx context.Context, jobID, token string, l Log) error
}

// Blobs keeps objects.
type Blobs interface {
	// Create writes an object unless one is at key, which fails with an
	// error wrapping ErrExists.
	Create(ctx context.Context, key string, body []byte) error
	// Put writes an object, replacing any at key.
	Put(ctx context.Context, key string, body []byte) error
	// Get reads an object whole.
	Get(ctx context.Context, key string) ([]byte, error)
	// GetRange reads bytes [first, last] of an object.
	GetRange(ctx context.Context, key string, first, last uint64) ([]byte, error)
	// Upload writes an object, replacing any at key, from what write
	// writes to w, holding a bounded part of it at a time. The object
	// appears whole when write returns nil, and not at all otherwise.
	Upload(ctx context.Context, key string, write func(w io.Writer) error) error
}

// The use cases' errors.
var (
	ErrNotFound = errors.New("logs: not found")
	ErrExists   = errors.New("logs: already stored")
	// ErrNotOwner: the credential's environment doesn't own the job.
	ErrNotOwner = errors.New("logs: not this environment's job")
	// ErrInactive: the job takes no chunks in its state.
	ErrInactive = errors.New("logs: the job takes no chunks now")
	// ErrBadChunk: the body isn't gzip, or doesn't decompress to its size.
	ErrBadChunk = errors.New("logs: the chunk doesn't match its size")
	// ErrTooLarge: the chunk is over the largest chunk, or would take the
	// log past its maximum size or number of chunks.
	ErrTooLarge = errors.New("logs: the chunk or the log is over its maximum size or number of chunks")
	// ErrOutOfRange: the sequence or the chunk's bytes are past what a
	// log can address.
	ErrOutOfRange = errors.New("logs: the sequence or offset is out of range")
	// ErrBusy: a store refused a write racing another, and the upload can
	// be tried again.
	ErrBusy = errors.New("logs: busy; try again")
	// ErrConflict: another chunk is stored under the sequence.
	ErrConflict = errors.New("logs: another chunk has this sequence")
	// ErrCursor: a cursor that no read returned.
	ErrCursor = errors.New("logs: not a log cursor")
)

// Compaction is the message that asks for a job's log to be compacted.
type Compaction struct {
	JobID string `json:"job_id"`
}

// Active reports whether a job in s takes chunks: from its start until it
// finishes, including while it is being canceled or timed out
// (docs/specs/008-job-logs.md, Q-008-05).
func Active(s state.JobState) bool {
	switch s {
	case state.JobRunning, state.JobCanceling, state.JobTimingOut:
		return true
	}
	return false
}
