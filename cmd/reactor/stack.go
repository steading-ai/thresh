package main

import (
	"context"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/reactor"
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

// function is the reactor's Lambda handler.
type function struct {
	reactor *reactor.Reactor
	// flush, when set, waits until the backend has delivered every event
	// the invocation caused, since Lambda may freeze the process once
	// Handle returns
	// (https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtime-environment.html).
	flush func()
}

// Handle runs the reactor over a batch of stream records.
func (f *function) Handle(ctx context.Context, ev events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	resp, err := f.reactor.Handle(ctx, ev)
	if f.flush != nil {
		f.flush()
	}
	return resp, err
}
