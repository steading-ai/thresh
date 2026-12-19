package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/store/items"
)

// stackBackend is the fake backend as the reactor's replicas run it: each
// replica has its own fake, which knows only the environments that replica
// provisioned, while the stream may hand any environment's teardown to any
// replica.
type stackBackend struct {
	*fake.Backend
	// observe applies a backend event, returning why it couldn't.
	observe func(context.Context, exec.Event) error
}

// Terminate terminates the environment through this replica's fake, if
// the fake provisioned it, and then applies the termination through
// observe itself, returning the error, so the record that asked for it is
// delivered again until it applies. Another replica's fake may have
// provisioned the environment, and this one, not knowing it, reports
// nothing; and the fake reports a termination once, so a report that
// failed to apply would not come again. Applying it twice changes nothing.
func (b stackBackend) Terminate(ctx context.Context, envID string) error {
	if err := b.Backend.Terminate(ctx, envID); err != nil {
		return err
	}
	return b.observe(ctx, exec.Event{EnvID: envID, Kind: exec.Terminated, At: time.Now()})
}

// locator names the backend that runs an environment: the one its
// queue's template names, or the default for an environment or queue
// that no longer exists, which no named backend runs either.
func locator(store items.Provisioning) func(context.Context, string) (string, error) {
	return func(ctx context.Context, envID string) (string, error) {
		env, err := store.Env(ctx, envID)
		if errors.Is(err, provision.ErrNotFound) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		q, err := store.Queue(ctx, env.QueueID)
		if errors.Is(err, provision.ErrNotFound) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		return q.Template.Backend, nil
	}
}

// function is the reactor's Lambda handler.
type function struct {
	reactor *reactor.Reactor
	// flush, when set, waits until the backend has delivered every event
	// the invocation caused, since Lambda may freeze the process once
	// Handle returns
	// (https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtime-environment.html).
	flush func()
	// ec2 is the EC2 backend, when the deployment runs it, which EC2's
	// events are reported on.
	ec2 *ec2.Backend
	// eventLog writes the pipelines' event logs from the events queue.
	eventLog *handlers.EventLog
	// eventsQueue and ec2Queue name the queues the reactor's mappings
	// read: an SQS batch from eventsQueue goes to eventLog, and one from
	// ec2Queue to HandleEC2.
	eventsQueue, ec2Queue string
	// log is the function's logger; discarding when nil.
	log *slog.Logger
}

// logger is f.log, or a logger that discards.
func (f *function) logger() *slog.Logger {
	if f.log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return f.log
}

// Handle runs the reactor over a batch of stream records.
func (f *function) Handle(ctx context.Context, ev events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	resp, err := f.reactor.Handle(ctx, ev)
	if f.flush != nil {
		f.flush()
	}
	return resp, err
}
