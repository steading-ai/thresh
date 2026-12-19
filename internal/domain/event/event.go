// Package event keeps the history of build and job state changes that
// WatchEvents follows (docs/requirements.md R33). Each pipeline has one
// log, numbered without gaps: its events and the log's counter are
// written in one transaction, so a reader that has seen event n has seen
// every event before it. The reactor publishes each change, and one
// writer per pipeline appends them (docs/adr/0003-events-and-deadlines.md
// "Event history").
package event

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

var (
	// ErrCursor means a cursor that no watch returned, or one of another
	// pipeline's log.
	ErrCursor = errors.New("event: not a cursor of this log")
	// ErrExpired means the events after a cursor have expired, so a watch
	// resumed from it would miss some.
	ErrExpired = errors.New("event: the events after this cursor have expired")
	// ErrBusy means the log kept changing under the write; the write may
	// be tried again.
	ErrBusy = errors.New("event: the log changed under the write")
)

// Retention is how long an event is kept.
const Retention = 7 * 24 * time.Hour

// Kind is what an event is a change to.
type Kind string

// The kinds.
const (
	KindBuild Kind = "build"
	KindJob   Kind = "job"
)

// Event is one change to a build or a job: its subject's ID and state as
// of the change.
type Event struct {
	// Sequence numbers the event in its pipeline's log, from 1.
	Sequence   uint64
	PipelineID string
	BuildID    string
	Kind       Kind
	// SubjectID is the build's or the job's ID.
	SubjectID string
	// State is the subject's state, a state.BuildState or a
	// state.JobState as a string.
	State string
	// Version is the subject's version the change produced.
	Version state.Version
	// OccurredAt is when the change was written.
	OccurredAt time.Time
}

// Key names the change an event records, the same for every delivery of
// one stream record.
func (e Event) Key() string {
	return fmt.Sprintf("%s#%s#%d", e.Kind, e.SubjectID, e.Version)
}

// Subject names what an event is a change to.
type Subject struct {
	Kind Kind
	ID   string
}

// Subject is the event's subject.
func (e Event) Subject() Subject { return Subject{Kind: e.Kind, ID: e.SubjectID} }

// Publisher hands an event to its pipeline's one writer, which appends it
// to the log (docs/adr/0003-events-and-deadlines.md "Event history").
type Publisher interface {
	Publish(ctx context.Context, e Event) error
}

// Store keeps the logs: items.Events.
type Store interface {
	// Last returns the sequence of the pipeline's last event, 0 for
	// none, read consistently.
	Last(ctx context.Context, pipelineID string) (uint64, error)
	// Latest returns the version of the latest event logged for each
	// subject of es that the pipeline's log has one for, read
	// consistently.
	Latest(ctx context.Context, pipelineID string, es []Event) (map[Subject]state.Version, error)
	// AppendBatch writes es, numbered last+1 on, as the pipeline's next
	// events, on the condition that the log's last event is still last
	// and that each subject's latest logged version is below its events'.
	// The events of one subject are in ascending version order. It returns
	// an error wrapping ErrBusy when the log has moved on, and one
	// wrapping ErrExists when a subject has an event at or above one of
	// es.
	AppendBatch(ctx context.Context, last uint64, es []Event, expires time.Time) error
	// After returns at most limit events of the pipeline's log with a
	// sequence above after, in order, read consistently.
	After(ctx context.Context, pipelineID string, after uint64, limit int) ([]Event, error)
}

// ErrExists means an event at or above one being appended is logged for
// its subject.
var ErrExists = errors.New("event: already recorded")

// Log records and reads pipelines' event logs.
type Log struct {
	Store Store
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// appendAttempts is how many times Append writes before giving up on a
// log another writer keeps moving. A pipeline has one writer, so a
// second is rare and brief: one whose message's visibility timeout ran
// out while it still ran.
const appendAttempts = 3

// Append writes es, events of pipelineID's log in the order they were
// published, as the log's next events, numbered without a gap. It drops
// an event whose subject has an event at or above its version logged, or
// earlier in es: a repeat silently, and one older than its subject's
// latest, which arrived after it, into stale. It returns the events it
// appended, numbered.
func (l *Log) Append(ctx context.Context, pipelineID string, es []Event) (appended, stale []Event, err error) {
	for _, e := range es {
		if e.PipelineID != pipelineID {
			return nil, nil, fmt.Errorf("event: %s %s is not of %s's log", e.Kind, e.SubjectID, pipelineID)
		}
	}
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	for range appendAttempts {
		latest, err := l.Store.Latest(ctx, pipelineID, es)
		if err != nil {
			return nil, nil, err
		}
		if latest == nil {
			latest = map[Subject]state.Version{}
		}
		appended, stale = nil, nil
		for _, e := range es {
			v, ok := latest[e.Subject()]
			switch {
			case ok && e.Version < v:
				stale = append(stale, e)
				continue
			case ok && e.Version == v:
				continue
			}
			latest[e.Subject()] = e.Version
			appended = append(appended, e)
		}
		if len(appended) == 0 {
			return nil, stale, nil
		}
		last, err := l.Store.Last(ctx, pipelineID)
		if err != nil {
			return nil, nil, err
		}
		for i := range appended {
			appended[i].Sequence = last + uint64(i) + 1
		}
		err = l.Store.AppendBatch(ctx, last, appended, now().Add(Retention))
		switch {
		case err == nil:
			return appended, stale, nil
		case !errors.Is(err, ErrBusy) && !errors.Is(err, ErrExists):
			return nil, nil, err
		}
	}
	return nil, nil, fmt.Errorf("event: %d events of %s: %w", len(es), pipelineID, ErrBusy)
}

// message is an event as a Publisher sends it to the writer.
type message struct {
	PipelineID string        `json:"pipeline_id"`
	BuildID    string        `json:"build_id"`
	Kind       Kind          `json:"kind"`
	SubjectID  string        `json:"subject_id"`
	State      string        `json:"state"`
	Version    state.Version `json:"version"`
	OccurredAt time.Time     `json:"occurred_at"`
}

// Marshal encodes e, without its sequence, for a Publisher to send.
func Marshal(e Event) ([]byte, error) {
	return json.Marshal(message{
		PipelineID: e.PipelineID, BuildID: e.BuildID, Kind: e.Kind, SubjectID: e.SubjectID,
		State: e.State, Version: e.Version, OccurredAt: e.OccurredAt,
	})
}

// Unmarshal decodes an event Marshal encoded.
func Unmarshal(b []byte) (Event, error) {
	var m message
	if err := json.Unmarshal(b, &m); err != nil {
		return Event{}, fmt.Errorf("event: %w", err)
	}
	if m.PipelineID == "" || m.SubjectID == "" || (m.Kind != KindBuild && m.Kind != KindJob) {
		return Event{}, fmt.Errorf("event: a message with no pipeline, subject or kind: %s", b)
	}
	return Event{
		PipelineID: m.PipelineID, BuildID: m.BuildID, Kind: m.Kind, SubjectID: m.SubjectID,
		State: m.State, Version: m.Version, OccurredAt: m.OccurredAt,
	}, nil
}

// Page is a read of a log: the events after a cursor, and the cursor
// after the last of them, or the same cursor when there were none.
type Page struct {
	Events []Event
	Cursor string
}

// Read returns at most limit events of pipelineID's log after cursor;
// an empty cursor reads from the oldest event kept, past any hole that
// expiry has left in the page. It returns an error wrapping ErrExpired
// when events after cursor are gone: one read isn't the next after the
// one before it, which an expiry that removes events out of order can
// leave mid-page, or none is read and the log's counter is past the
// cursor.
func (l *Log) Read(ctx context.Context, pipelineID, cursor string, limit int) (Page, error) {
	var after uint64
	if cursor != "" {
		var err error
		if after, err = Decode(pipelineID, cursor); err != nil {
			return Page{}, err
		}
	}
	es, err := l.Store.After(ctx, pipelineID, after, limit)
	if err != nil {
		return Page{}, err
	}
	for i := len(es) - 1; i >= 0; i-- {
		prev := after
		if i > 0 {
			prev = es[i-1].Sequence
		} else if cursor == "" {
			break
		}
		if es[i].Sequence == prev+1 {
			continue
		}
		if cursor != "" {
			return Page{}, fmt.Errorf("event: log of %s after %d: %w", pipelineID, prev, ErrExpired)
		}
		// A read from the oldest event kept starts after the last hole,
		// past the events expiring around it.
		es = es[i:]
		break
	}
	if cursor != "" && len(es) == 0 {
		last, err := l.Store.Last(ctx, pipelineID)
		if err != nil {
			return Page{}, err
		}
		if last > after {
			return Page{}, fmt.Errorf("event: log of %s from %d to %d: %w", pipelineID, after, last, ErrExpired)
		}
	}
	p := Page{Events: es, Cursor: Encode(pipelineID, after)}
	if n := len(es); n > 0 {
		p.Cursor = Encode(pipelineID, es[n-1].Sequence)
	}
	return p, nil
}

// cursorVersion starts every cursor, so a later form can be told apart.
const cursorVersion = 1

// Encode is the cursor just after event sequence of pipelineID's log.
func Encode(pipelineID string, sequence uint64) string {
	b := make([]byte, 0, 9+len(pipelineID))
	b = append(b, cursorVersion)
	b = binary.BigEndian.AppendUint64(b, sequence)
	b = append(b, pipelineID...)
	return base64.RawURLEncoding.EncodeToString(b)
}

// Decode returns the sequence a cursor of pipelineID's log names.
func Decode(pipelineID, cursor string) (uint64, error) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(b) < 9 || b[0] != cursorVersion || string(b[9:]) != pipelineID {
		return 0, ErrCursor
	}
	return binary.BigEndian.Uint64(b[1:9]), nil
}
