package handlers

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Events registers the event history: every change that creates a build
// or a job, or moves its state, is published to its pipeline's writer,
// which appends it to the log for WatchEvents
// (docs/adr/0003-events-and-deadlines.md "Event history"). Only a
// pipeline's builds and jobs have a log to be in. A failed publish is
// detached: its record is delivered again, but nothing else waits for
// it, and the writer drops an event that arrives after a newer one of
// its subject.
func Events(reg *reactor.Registry, pub event.Publisher) {
	reg.Register(reactor.EntityBuild, func(c reactor.Change) bool {
		old, hadOld := c.Old.(build.View)
		cur, ok := c.New.(build.View)
		return ok && cur.PipelineID != "" && (!hadOld || old.State != cur.State)
	}, reactor.Detached(func(ctx context.Context, c reactor.Change) error {
		b := c.New.(build.View)
		return pub.Publish(ctx, event.Event{
			PipelineID: b.PipelineID, BuildID: b.ID, Kind: event.KindBuild, SubjectID: b.ID,
			State: string(b.State), Version: b.Version, OccurredAt: c.At,
		})
	}))
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.PipelineID != "" && (!hadOld || old.State != cur.State)
	}, reactor.Detached(func(ctx context.Context, c reactor.Change) error {
		j := c.New.(provision.Job)
		return pub.Publish(ctx, event.Event{
			PipelineID: j.PipelineID, BuildID: j.BuildID, Kind: event.KindJob, SubjectID: j.ID,
			State: string(j.State), Version: j.Version, OccurredAt: c.At,
		})
	}))
}

// EventLog is the event-log writer: the handler of the events FIFO
// queue, whose message groups are pipelines. The queue's mapping invokes
// it with one batch of a group at a time, so each pipeline has one writer
// (docs/adr/0003-events-and-deadlines.md "Event history").
type EventLog struct {
	Log    *event.Log
	Logger *slog.Logger
	// Reserve is how long before the invocation's deadline Handle starts
	// no more appends; reactor.DefaultReserve when zero.
	Reserve time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Handle appends each message group's events to its pipeline's log, in
// the order the queue delivered them, in one append per group. A group
// whose append fails is reported whole, so its messages are delivered
// again in order, and the other groups' are deleted. A message it can't
// read, or that names another pipeline than its group, is logged and
// reported with every later message of its group, which waits behind it,
// so the queue moves it to its dead-letter queue once its receives run
// out. A group not started Reserve before the invocation's deadline is
// reported without being started.
func (w *EventLog) Handle(ctx context.Context, ev events.SQSEvent) events.SQSEventResponse {
	var resp events.SQSEventResponse
	type group struct {
		// ids are the messages of es; held, those from the group's first
		// unreadable message on, which wait for the next delivery.
		ids, held []string
		es        []event.Event
	}
	groups := map[string]*group{}
	var order []string
	for _, m := range ev.Records {
		id := m.Attributes["MessageGroupId"]
		g, ok := groups[id]
		if !ok {
			g = &group{}
			groups[id] = g
			order = append(order, id)
		}
		if len(g.held) > 0 {
			g.held = append(g.held, m.MessageId)
			continue
		}
		e, err := event.Unmarshal([]byte(m.Body))
		if err == nil && e.PipelineID != id {
			err = errOtherPipeline
		}
		if err != nil {
			w.Logger.ErrorContext(ctx, "event message unreadable; it and its group's later messages are delivered again",
				"message_id", m.MessageId, "group", id, "error", err)
			g.held = append(g.held, m.MessageId)
			continue
		}
		g.ids = append(g.ids, m.MessageId)
		g.es = append(g.es, e)
	}
	report := func(ids []string) {
		for _, id := range ids {
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: id})
		}
	}
	for i, id := range order {
		g := groups[id]
		if reactor.Late(ctx, w.Now, w.Reserve) {
			for _, rest := range order[i:] {
				report(groups[rest].ids)
				report(groups[rest].held)
			}
			w.Logger.WarnContext(ctx, "event groups left for the next invocation, near the deadline", "groups", len(order)-i)
			break
		}
		if len(g.es) > 0 {
			_, stale, err := w.Log.Append(ctx, id, g.es)
			if err != nil {
				w.Logger.ErrorContext(ctx, "event log append failed", "pipeline_id", id, "events", len(g.es), "error", err)
				report(g.ids)
			}
			for _, e := range stale {
				w.Logger.WarnContext(ctx, "stale event dropped: a newer event of its subject is logged",
					"pipeline_id", id, "kind", string(e.Kind), "subject_id", e.SubjectID, "version", e.Version)
			}
		}
		report(g.held)
	}
	return resp
}

// errOtherPipeline is a message whose event names another pipeline than
// its message group.
var errOtherPipeline = errors.New("handlers: an event of another pipeline than its message group")
