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
	eventsPartition      = "EVENTS#"
	eventPrefix          = "EVENT#"
	eventSubjectPrefix   = "SUBJECT#"
	legacyEventKeyPrefix = "KEY#"
	eventsLastKey        = "LAST"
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

// EventSubject holds the latest version logged for one subject:
// `EVENTS#<pipelineID>` / `SUBJECT#<kind>#<subjectID>`, with the
// sequence of the event that logged it.
type EventSubject struct {
	PipelineID string        `dynamodbav:"-"`
	Kind       event.Kind    `dynamodbav:"-"`
	SubjectID  string        `dynamodbav:"-"`
	Version    state.Version `dynamodbav:"version"`
	Sequence   uint64        `dynamodbav:"sequence"`
	ExpiresAt  int64         `dynamodbav:"expires_at"`
}

// EventSubjectKey is the key of a subject's latest version in
// pipelineID's log.
func EventSubjectKey(pipelineID string, s event.Subject) store.Key {
	return store.Key{PK: eventsPartition + pipelineID, SK: eventSubjectPrefix + string(s.Kind) + "#" + s.ID}
}

// Key implements Keyed.
func (s EventSubject) Key() store.Key {
	return EventSubjectKey(s.PipelineID, event.Subject{Kind: s.Kind, ID: s.SubjectID})
}

// legacyEventKey is the key of the item that recorded one change before
// subjects held their latest version: `KEY#<kind>#<subjectID>#<version>`.
// Nothing writes them now. Latest reads them so a stream record written
// before subjects existed, and delivered again after, is still logged
// once; the stream keeps a record 24 hours, so this read can go once
// every reactor has written SUBJECT# items for that long.
func legacyEventKey(pipelineID string, e event.Event) store.Key {
	return store.Key{PK: eventsPartition + pipelineID, SK: legacyEventKeyPrefix + e.Key()}
}

// MaxEventBatch is the most events AppendBatch writes in one
// transaction: each takes two actions, beside the counter's one, of
// store.MaxTxActions.
const MaxEventBatch = (store.MaxTxActions - 1) / 2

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

// Latest implements event.Store, from the subjects' items and the legacy
// keys of es's changes.
func (s Events) Latest(ctx context.Context, pipelineID string, es []event.Event) (map[event.Subject]state.Version, error) {
	keys := map[store.Key]event.Subject{}
	for _, e := range es {
		keys[EventSubjectKey(pipelineID, e.Subject())] = e.Subject()
	}
	legacy := map[store.Key]event.Event{}
	for _, e := range es {
		legacy[legacyEventKey(pipelineID, e)] = e
	}
	all := make([]store.Key, 0, len(keys)+len(legacy))
	for k := range keys {
		all = append(all, k)
	}
	for k := range legacy {
		all = append(all, k)
	}
	its, err := s.Table.GetMany(ctx, all, true)
	if err != nil {
		return nil, err
	}
	out := map[event.Subject]state.Version{}
	for _, it := range its {
		k, err := store.KeyOf(it)
		if err != nil {
			return nil, err
		}
		if e, ok := legacy[k]; ok {
			out[e.Subject()] = max(out[e.Subject()], e.Version)
			continue
		}
		sub, err := Decode[EventSubject](it)
		if err != nil {
			return nil, err
		}
		out[keys[k]] = max(out[keys[k]], sub.Version)
	}
	return out, nil
}

// AppendBatch implements event.Store: one transaction moves the counter
// from last, writes each event where nothing is, and moves each
// subject's latest version up from below its first event's.
func (s Events) AppendBatch(ctx context.Context, last uint64, es []event.Event, expires time.Time) error {
	if len(es) == 0 || len(es) > MaxEventBatch {
		return fmt.Errorf("items: %d events in one append; want 1 to %d", len(es), MaxEventBatch)
	}
	pipelineID := es[0].PipelineID
	end := last + uint64(len(es))
	if end > maxEventSequence {
		return fmt.Errorf("items: events %d to %d of %s's log", last+1, end, pipelineID)
	}
	moved := expression.Name("last").Equal(expression.Value(last))
	if last == 0 {
		moved = expression.AttributeNotExists(expression.Name("pk"))
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	tx := new(store.Tx).Update(EventsLast{PipelineID: pipelineID}.Key(), expression.Set(expression.Name("last"), expression.Value(end)), moved)
	// first is each subject's lowest version in es, which its stored
	// version must be below, and subjects its item as of its last event.
	first := map[event.Subject]state.Version{}
	subjects := map[event.Subject]EventSubject{}
	var order []event.Subject
	for i, e := range es {
		if e.PipelineID != pipelineID || e.Sequence != last+uint64(i)+1 {
			return fmt.Errorf("items: event %d (%s) as %d after %d of %s's log", e.Sequence, e.Key(), last+uint64(i)+1, last, pipelineID)
		}
		ev, err := Encode(EventItem{
			PipelineID: e.PipelineID, Sequence: e.Sequence, BuildID: e.BuildID, Kind: e.Kind, SubjectID: e.SubjectID,
			State: e.State, Version: e.Version, OccurredAt: Time(e.OccurredAt), ExpiresAt: expires.Unix(),
		})
		if err != nil {
			return err
		}
		tx.Put(ev, absent)
		sub := e.Subject()
		if prev, ok := subjects[sub]; ok && prev.Version >= e.Version {
			return fmt.Errorf("items: %s after version %d in one append to %s's log", e.Key(), prev.Version, pipelineID)
		}
		if _, ok := first[sub]; !ok {
			first[sub] = e.Version
			order = append(order, sub)
		}
		subjects[sub] = EventSubject{PipelineID: pipelineID, Kind: e.Kind, SubjectID: e.SubjectID, Version: e.Version, Sequence: e.Sequence, ExpiresAt: expires.Unix()}
	}
	subjectAt := map[int]event.Subject{}
	for _, sub := range order {
		it, err := Encode(subjects[sub])
		if err != nil {
			return err
		}
		subjectAt[tx.Len()] = sub
		tx.Put(it, absent.Or(expression.Name("version").LessThan(expression.Value(first[sub]))))
	}
	err := s.Table.Write(ctx, tx)
	var txErr *store.TxError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &txErr):
		return err
	case txErr.Code == store.CodeConditionalCheckFailed && txErr.Index > 0:
		if sub, ok := subjectAt[txErr.Index]; ok {
			return fmt.Errorf("items: %s %s in %s's log: %w", sub.Kind, sub.ID, pipelineID, event.ErrExists)
		}
		return fmt.Errorf("items: an event after %d in %s's log: %w: %w", last, pipelineID, event.ErrBusy, err)
	case txErr.Retryable() || txErr.Code == store.CodeConditionalCheckFailed:
		return fmt.Errorf("items: %s's log: %w: %w", pipelineID, event.ErrBusy, err)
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
