// Package event keeps the history of build and job state changes that
// WatchEvents follows (docs/requirements.md R33). Each pipeline has one
// log, numbered without gaps: an event and the log's counter are written
// in one transaction, so a reader that has seen event n has seen every
// event before it (docs/adr/0003-events-and-deadlines.md "Event
// history").
package event

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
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
	// ErrBusy means the log's counter kept changing under the write; the
	// write may be tried again.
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
// one stream record, so a repeat is recorded once.
func (e Event) Key() string {
	return fmt.Sprintf("%s#%s#%d", e.Kind, e.SubjectID, e.Version)
}

// Store keeps the logs: items.Events.
type Store interface {
	// Last returns the sequence of the pipeline's last event, 0 for
	// none, read consistently.
	Last(ctx context.Context, pipelineID string) (uint64, error)
	// Append writes e as event last+1 of its pipeline's log, on the
	// condition that the log's last event is still last and that no event
	// has e's key. It returns an error wrapping ErrBusy when the log has
	// moved on, and one wrapping ErrExists when e's key is recorded.
	Append(ctx context.Context, last uint64, e Event, expires time.Time) error
	// After returns at most limit events of the pipeline's log with a
	// sequence above after, in order, read consistently.
	After(ctx context.Context, pipelineID string, after uint64, limit int) ([]Event, error)
}

// ErrExists means an event with the key is recorded.
var ErrExists = errors.New("event: already recorded")

// Log records and reads pipelines' event logs.
type Log struct {
	Store Store
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// Sleep waits between attempts; a timer on ctx when nil.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Record tries an append that the log moves past attempts times, waiting
// between tries a random time up to a ceiling that starts at firstWait
// and doubles up to maxWait, so writers of one log spread out.
const (
	attempts  = 12
	firstWait = 10 * time.Millisecond
	maxWait   = 640 * time.Millisecond
)

// Record appends e to its pipeline's log, once: a repeat of a recorded
// change succeeds without writing.
func (l *Log) Record(ctx context.Context, e Event) error {
	if e.PipelineID == "" {
		return fmt.Errorf("event: %s %s has no pipeline", e.Kind, e.SubjectID)
	}
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	ceiling := firstWait
	for i := range attempts {
		if i > 0 {
			if err := l.sleep(ctx, rand.N(ceiling)); err != nil {
				return err
			}
			ceiling = min(2*ceiling, maxWait)
		}
		last, err := l.Store.Last(ctx, e.PipelineID)
		if err != nil {
			return err
		}
		e.Sequence = last + 1
		err = l.Store.Append(ctx, last, e, now().Add(Retention))
		switch {
		case errors.Is(err, ErrExists):
			return nil
		case !errors.Is(err, ErrBusy):
			return err
		}
	}
	return fmt.Errorf("event: %s %s: %w", e.Kind, e.SubjectID, ErrBusy)
}

func (l *Log) sleep(ctx context.Context, d time.Duration) error {
	if l.Sleep != nil {
		return l.Sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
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
