package reactor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"github.com/aws/aws-lambda-go/events"
)

// Reactor is the stream's Lambda handler.
type Reactor struct {
	Codec    Codec
	Registry *Registry
	Log      *slog.Logger
}

// Handle decodes and dispatches each record in order, and lists every
// record that failed in BatchItemFailures. The event-source mapping
// resumes from the lowest failed sequence number, so the records after it
// are delivered again too; Handle therefore skips the later records of an
// item that failed, which keeps each item's records in order, and still
// handles every other item's. It never returns an error: a function error
// would make the mapping bisect and retry the whole batch, so a handler
// that panics fails its record instead.
func (r *Reactor) Handle(ctx context.Context, ev events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	var resp events.DynamoDBEventResponse
	failed := map[Key]bool{}
	for _, rec := range ev.Records {
		c, err := Decode(rec, r.Codec)
		if err == nil && failed[c.Key] {
			continue
		}
		if err == nil {
			err = r.dispatch(ctx, c)
		}
		if err != nil {
			failed[c.Key] = true
			r.Log.ErrorContext(ctx, "stream record failed",
				"pk", c.Key.PK, "sk", c.Key.SK, "sequence", rec.Change.SequenceNumber, "error", err)
			resp.BatchItemFailures = append(resp.BatchItemFailures,
				events.DynamoDBBatchItemFailure{ItemIdentifier: rec.Change.SequenceNumber})
		}
	}
	return resp, nil
}

// dispatch runs the change's handlers, turning a panic into an error.
func (r *Reactor) dispatch(ctx context.Context, c Change) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v\n%s", p, debug.Stack())
		}
	}()
	return r.Registry.Dispatch(ctx, c)
}
