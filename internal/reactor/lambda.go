package reactor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/aws/aws-lambda-go/events"
)

// Reactor is the stream's Lambda handler.
type Reactor struct {
	Codec    Codec
	Registry *Registry
	Log      *slog.Logger
	// Reserve is how long before the invocation's deadline Handle starts
	// no more records; DefaultReserve when zero.
	Reserve time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// DefaultReserve leaves a record started just before it time to end
// before the invocation's deadline, after which Lambda would retry the
// whole batch (docs/adr/0003-events-and-deadlines.md "Reactor deadline").
const DefaultReserve = 5 * time.Second

// Late reports whether less than reserve remains before ctx's deadline,
// by now; DefaultReserve when reserve is zero. A ctx with no deadline is
// never late.
func Late(ctx context.Context, now func() time.Time, reserve time.Duration) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		return false
	}
	if now == nil {
		now = time.Now
	}
	if reserve == 0 {
		reserve = DefaultReserve
	}
	return deadline.Sub(now()) < reserve
}

// Handle decodes and dispatches each record in order, and lists every
// record that failed in BatchItemFailures. The event-source mapping
// resumes from the lowest failed sequence number, so the records after it
// are delivered again too; Handle therefore skips the later records of an
// item that failed, which keeps each item's records in order, and still
// handles every other item's. A record whose only failures are detached
// handlers' is reported too, but doesn't hold back its item's later
// records. A record not started Reserve before the invocation's deadline
// is reported without being started. It never returns an error: a
// function error would make the mapping bisect and retry the whole
// batch, so a handler that panics fails its record instead.
func (r *Reactor) Handle(ctx context.Context, ev events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	var resp events.DynamoDBEventResponse
	failed := map[Key]bool{}
	for i, rec := range ev.Records {
		if Late(ctx, r.Now, r.Reserve) {
			for _, rest := range ev.Records[i:] {
				resp.BatchItemFailures = append(resp.BatchItemFailures,
					events.DynamoDBBatchItemFailure{ItemIdentifier: rest.Change.SequenceNumber})
			}
			r.Log.WarnContext(ctx, "stream records left for the next invocation, near the deadline", "records", len(ev.Records)-i)
			break
		}
		c, err := Decode(rec, r.Codec)
		if err == nil && failed[c.Key] {
			continue
		}
		if err == nil {
			err = r.dispatch(ctx, c)
		}
		if err != nil {
			if !detached(err) {
				failed[c.Key] = true
			}
			r.Log.ErrorContext(ctx, "stream record failed",
				"pk", c.Key.PK, "sk", c.Key.SK, "sequence", rec.Change.SequenceNumber, "detached", !failed[c.Key], "error", err)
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
