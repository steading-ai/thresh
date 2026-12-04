package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/store"
)

// LogChunk is one chunk of a job's log: `LOG#<jobID>` / `CHUNK#<n10
// sequence>` (docs/adr/0008-log-storage.md "Write").
type LogChunk struct {
	JobID    string `dynamodbav:"-"`
	Sequence uint64 `dynamodbav:"sequence"`
	Offset   uint64 `dynamodbav:"offset"`
	Size     uint64 `dynamodbav:"size"`
	// Sum is the SHA-256 of the uncompressed bytes, in hex.
	Sum string `dynamodbav:"sum"`
	// Data is the gzip body, for a chunk stored inline; Object names the
	// S3 object holding it otherwise.
	Data   []byte `dynamodbav:"data,omitempty"`
	Object string `dynamodbav:"object,omitempty"`
	// ExpiresAt is the table's TTL attribute, in epoch seconds.
	ExpiresAt int64 `dynamodbav:"expires_at"`
}

// The log's partition and sort keys.
const (
	logPartition = "LOG#"
	chunkPrefix  = "CHUNK#"
	logSortKey   = "LOG"
)

// LogChunkKey is the key of a chunk of jobID's log.
func LogChunkKey(jobID string, sequence uint64) store.Key {
	return store.Key{PK: logPartition + jobID, SK: chunkPrefix + N10(sequence)}
}

// Key implements Keyed.
func (c LogChunk) Key() store.Key { return LogChunkKey(c.JobID, c.Sequence) }

// LogState is a log item's state.
type LogState string

// The log item's states: a compaction has claimed the log, or has
// written it to one object.
const (
	LogCompacting LogState = "compacting"
	LogCompacted  LogState = "compacted"
)

// JobLog is a job's log record: `LOG#<jobID>` / `LOG`.
type JobLog struct {
	JobID  string     `dynamodbav:"-"`
	State  LogState   `dynamodbav:"state"`
	Object string     `dynamodbav:"object"`
	Index  string     `dynamodbav:"index"`
	Length uint64     `dynamodbav:"length"`
	Gaps   []logs.Gap `dynamodbav:"gaps"`
	// Claim names the compaction that wrote the item, and ClaimUntil,
	// while the log is compacting, when its claim lapses.
	Claim      string `dynamodbav:"claim"`
	ClaimUntil string `dynamodbav:"claim_until,omitempty"`
}

// JobLogKey is the key of jobID's log record.
func JobLogKey(jobID string) store.Key { return store.Key{PK: logPartition + jobID, SK: logSortKey} }

// Key implements Keyed.
func (l JobLog) Key() store.Key { return JobLogKey(l.JobID) }

// Logs keeps job logs' chunk and log items: logs.Store.
type Logs struct {
	Table *store.Table
}

var _ logs.Store = Logs{}

// Job implements logs.Store.
func (s Logs) Job(ctx context.Context, id string) (logs.Job, error) {
	it, err := s.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return logs.Job{}, fmt.Errorf("job %s: %w", id, logs.ErrNotFound)
	}
	if err != nil {
		return logs.Job{}, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return logs.Job{}, err
	}
	return logs.Job{EnvID: j.EnvID, State: j.State}, nil
}

// PutChunk implements logs.Store.
func (s Logs) PutChunk(ctx context.Context, jobID string, c logs.Chunk, expires time.Time) error {
	it, err := Encode(LogChunk{
		JobID: jobID, Sequence: c.Sequence, Offset: c.Offset, Size: c.Size, Sum: c.Sum,
		Data: c.Body, Object: c.Key, ExpiresAt: expires.Unix(),
	})
	if err != nil {
		return err
	}
	err = s.Table.Create(ctx, it)
	if errors.Is(err, store.ErrExists) {
		return fmt.Errorf("%w: %w", logs.ErrExists, err)
	}
	return err
}

// Chunk implements logs.Store.
func (s Logs) Chunk(ctx context.Context, jobID string, sequence uint64) (logs.Chunk, error) {
	it, err := s.Table.Get(ctx, LogChunkKey(jobID, sequence), true)
	if errors.Is(err, store.ErrNotFound) {
		return logs.Chunk{}, fmt.Errorf("%w: %w", logs.ErrNotFound, err)
	}
	if err != nil {
		return logs.Chunk{}, err
	}
	return chunkOf(it)
}

// Chunks implements logs.Store.
func (s Logs) Chunks(ctx context.Context, jobID string) ([]logs.Chunk, error) {
	its, err := s.Table.Range(ctx, logPartition+jobID, chunkPrefix)
	if err != nil {
		return nil, err
	}
	out := make([]logs.Chunk, 0, len(its))
	for _, it := range its {
		c, err := chunkOf(it)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func chunkOf(it store.Item) (logs.Chunk, error) {
	c, err := Decode[LogChunk](it)
	if err != nil {
		return logs.Chunk{}, err
	}
	return logs.Chunk{Sequence: c.Sequence, Offset: c.Offset, Size: c.Size, Sum: c.Sum, Body: c.Data, Key: c.Object}, nil
}

// chunkPage is how many chunk items a page of ChunkPages holds: at most
// about 700 KiB of inline bodies.
const chunkPage = 100

// ChunkPages implements logs.Store.
func (s Logs) ChunkPages(ctx context.Context, jobID string, first uint64, fn func([]logs.Chunk) (bool, error)) error {
	return s.Table.Pages(ctx, logPartition+jobID, chunkPrefix+N10(first), chunkPrefix+N10(logs.MaxSequence), false, chunkPage, func(its []store.Item) (bool, error) {
		page := make([]logs.Chunk, 0, len(its))
		for _, it := range its {
			c, err := chunkOf(it)
			if err != nil {
				return false, err
			}
			page = append(page, c)
		}
		return fn(page)
	})
}

// Claim implements logs.Store: it writes the log item as compacting under
// token, unless the log is compacted or another claim hasn't lapsed.
func (s Logs) Claim(ctx context.Context, jobID, token string, until, now time.Time) error {
	it, err := Encode(JobLog{JobID: jobID, State: LogCompacting, Claim: token, ClaimUntil: Time(until)})
	if err != nil {
		return err
	}
	free := expression.AttributeNotExists(expression.Name("pk")).Or(
		expression.Name("state").Equal(expression.Value(LogCompacting)).And(expression.Name("claim_until").LessThan(expression.Value(Time(now)))))
	err = s.Table.Write(ctx, new(store.Tx).Put(it, free))
	if !store.Refused(err) {
		return err
	}
	if _, err := s.Log(ctx, jobID); err == nil {
		return fmt.Errorf("log of %s: %w", jobID, logs.ErrExists)
	}
	return fmt.Errorf("log of %s is claimed: %w", jobID, logs.ErrBusy)
}

// Log implements logs.Store: a log is live until its item says it is
// compacted.
func (s Logs) Log(ctx context.Context, jobID string) (logs.Log, error) {
	it, err := s.Table.Get(ctx, JobLogKey(jobID), true)
	if errors.Is(err, store.ErrNotFound) {
		return logs.Log{}, fmt.Errorf("%w: %w", logs.ErrNotFound, err)
	}
	if err != nil {
		return logs.Log{}, err
	}
	l, err := Decode[JobLog](it)
	if err != nil {
		return logs.Log{}, err
	}
	if l.State != LogCompacted {
		return logs.Log{}, fmt.Errorf("log of %s is %s: %w", jobID, l.State, logs.ErrNotFound)
	}
	return logs.Log{Object: l.Object, Index: l.Index, Length: l.Length, Gaps: l.Gaps}, nil
}

// PutLog implements logs.Store: it records the log as compacted while
// token's claim holds.
func (s Logs) PutLog(ctx context.Context, jobID, token string, l logs.Log) error {
	it, err := Encode(JobLog{JobID: jobID, State: LogCompacted, Object: l.Object, Index: l.Index, Length: l.Length, Gaps: l.Gaps, Claim: token})
	if err != nil {
		return err
	}
	held := expression.Name("state").Equal(expression.Value(LogCompacting)).And(expression.Name("claim").Equal(expression.Value(token)))
	err = s.Table.Write(ctx, new(store.Tx).Put(it, held))
	if store.Refused(err) {
		return fmt.Errorf("log of %s: claim %s lapsed: %w", jobID, token, logs.ErrBusy)
	}
	return err
}
