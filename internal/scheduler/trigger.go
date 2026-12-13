package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

// Enqueuer sends "schedule queue Q" to the scheduling FIFO queue, with Q
// as its message group and dedup as its deduplication ID, so a dedup sent
// twice within the queue's deduplication interval enqueues one pass
// (docs/adr/0003-events-and-deadlines.md, "Scheduling serialization").
type Enqueuer interface {
	Enqueue(ctx context.Context, queue, dedup string) error
}

// ActivityGroup is the message group, and the queue a message names, of
// an activity check: it reads the activity shards and keeps the
// reconciler's schedule while any build or environment hasn't ended
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"). Queue IDs are
// ULIDs, so no queue is named this.
const ActivityGroup = "_activity"

// Message is the body of a "schedule queue Q" message.
type Message struct {
	QueueID string `json:"queue_id"`
}

// Encode returns the message body for queue.
func Encode(queue string) string {
	b, _ := json.Marshal(Message{QueueID: queue})
	return string(b)
}

// Decode reads a message body.
func Decode(body string) (Message, error) {
	var m Message
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return m, err
	}
	if m.QueueID == "" {
		return m, errors.New("scheduler: message names no queue")
	}
	return m, nil
}

// Dedup derives a deduplication ID from parts, such as a stream record's
// key and sequence number and the queue it schedules: the same parts give
// the same ID, and it fits the 128 characters SQS allows.
func Dedup(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}
