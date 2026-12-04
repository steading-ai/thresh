package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// A pipeline's event log, in the partition `EVENTS#<pipelineID>`
// (docs/data-model.md, docs/adr/0003-events-and-deadlines.md "Event
// history").
const (
	eventsPartition = "EVENTS#"
	eventPrefix     = "EVENT#"
	eventKeyPrefix  = "KEY#"
	eventsLastKey   = "LAST"
	// maxEventSequence is the highest sequence N10 keys in order.
	maxEventSequence = 9_999_999_999
)

// EventsLast is a log's counter: `EVENTS#<pipelineID>` / `LAST`, holding
// the sequence of its last event.
type EventsLast struct {
	PipelineID string `dynamodbav:"-"`
	Last       uint64 `dynamodbav:"last"`
}

// Key implements Keyed.
func (l EventsLast) Key() store.Key {
	return store.Key{PK: eventsPartition + l.PipelineID, SK: eventsLastKey}
}

// EventItem is one event: `EVENTS#<pipelineID>` / `EVENT#<n10 sequence>`.
type EventItem struct {
	PipelineID string        `dynamodbav:"-"`
	Sequence   uint64        `dynamodbav:"sequence"`
	BuildID    string        `dynamodbav:"build_id"`
	Kind       event.Kind    `dynamodbav:"kind"`
	SubjectID  string        `dynamodbav:"subject_id"`
	State      string        `dynamodbav:"state"`
	Version    state.Version `dynamodbav:"version"`
	OccurredAt string        `dynamodbav:"occurred_at"`
	// ExpiresAt is the table's TTL attribute, in epoch seconds.
	ExpiresAt int64 `dynamodbav:"expires_at"`
}

// EventItemKey is the key of event sequence of pipelineID's log.
func EventItemKey(pipelineID string, sequence uint64) store.Key {
	return store.Key{PK: eventsPartition + pipelineID, SK: eventPrefix + N10(sequence)}
}

// Key implements Keyed.
func (e EventItem) Key() store.Key { return EventItemKey(e.PipelineID, e.Sequence) }

// EventKey records that the change an event names is in the log:
// `EVENTS#<pipelineID>` / `KEY#<kind>#<subjectID>#<version>`.
type EventKey struct {
	PipelineID string `dynamodbav:"-"`
	Name       string `dynamodbav:"-"`
	Sequence   uint64 `dynamodbav:"sequence"`
	ExpiresAt  int64  `dynamodbav:"expires_at"`
}

// Key implements Keyed.
func (k EventKey) Key() store.Key {
	return store.Key{PK: eventsPartition + k.PipelineID, SK: eventKeyPrefix + k.Name}
}

// Events keeps pipelines' event logs: event.Store.
type Events struct {
	Table *store.Table
}

var _ event.Store = Events{}

// Last implements event.Store.
func (s Events) Last(ctx context.Context, pipelineID string) (uint64, error) {
	it, err := s.Table.Get(ctx, EventsLast{PipelineID: pipelineID}.Key(), true)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	l, err := Decode[EventsLast](it)
	return l.Last, err
}

// Append implements event.Store: one transaction moves the counter from
// last and writes the event and its key, each only where nothing is.
func (s Events) Append(ctx context.Context, last uint64, e event.Event, expires time.Time) error {
	if e.Sequence != last+1 || e.Sequence > maxEventSequence {
		return fmt.Errorf("items: event %d after %d of %s's log", e.Sequence, last, e.PipelineID)
	}
	ev, err := Encode(EventItem{
		PipelineID: e.PipelineID, Sequence: e.Sequence, BuildID: e.BuildID, Kind: e.Kind, SubjectID: e.SubjectID,
		State: e.State, Version: e.Version, OccurredAt: Time(e.OccurredAt), ExpiresAt: expires.Unix(),
	})
	if err != nil {
		return err
	}
	key, err := Encode(EventKey{PipelineID: e.PipelineID, Name: e.Key(), Sequence: e.Sequence, ExpiresAt: expires.Unix()})
	if err != nil {
		return err
	}
	moved := expression.Name("last").Equal(expression.Value(last))
	if last == 0 {
		moved = expression.AttributeNotExists(expression.Name("pk"))
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	tx := new(store.Tx).
		Update(EventsLast{PipelineID: e.PipelineID}.Key(), expression.Set(expression.Name("last"), expression.Value(e.Sequence)), moved).
		Put(ev, absent).
		Put(key, absent)
	err = s.Table.Write(ctx, tx)
	var txErr *store.TxError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &txErr):
		return err
	case txErr.Index == 2 && txErr.Code == store.CodeConditionalCheckFailed:
		return fmt.Errorf("items: %s in %s's log: %w", e.Key(), e.PipelineID, event.ErrExists)
	case txErr.Retryable() || txErr.Code == store.CodeConditionalCheckFailed:
		return fmt.Errorf("items: %s's log: %w: %w", e.PipelineID, event.ErrBusy, err)
	}
	return err
}

// eventPage is how many events one query of After reads at most.
const eventPage = 100

// After implements event.Store.
func (s Events) After(ctx context.Context, pipelineID string, after uint64, limit int) ([]event.Event, error) {
	if after >= maxEventSequence || limit <= 0 {
		return nil, nil
	}
	var out []event.Event
	err := s.Table.Pages(ctx, eventsPartition+pipelineID, eventPrefix+N10(after+1), eventPrefix+N10(maxEventSequence), true,
		int32(min(limit, eventPage)), func(its []store.Item) (bool, error) {
			for _, it := range its {
				e, err := Decode[EventItem](it)
				if err != nil {
					return false, err
				}
				at, err := time.Parse(time.RFC3339Nano, e.OccurredAt)
				if err != nil {
					return false, fmt.Errorf("items: event %d of %s: %w", e.Sequence, pipelineID, err)
				}
				out = append(out, event.Event{
					Sequence: e.Sequence, PipelineID: pipelineID, BuildID: e.BuildID, Kind: e.Kind, SubjectID: e.SubjectID,
					State: e.State, Version: e.Version, OccurredAt: at,
				})
				if len(out) == limit {
					return false, nil
				}
			}
			return true, nil
		})
	return out, err
}
