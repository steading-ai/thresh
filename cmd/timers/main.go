// Command timers is the Lambda consuming the timers queue, thresh-timers:
// each message is a fired deadline, which the Dispatcher hands to its
// kind's consequence while the guarded item is still at the epoch it was
// armed at (docs/adr/0003-events-and-deadlines.md, "Timers").
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/timers"
)

// settings is the function's configuration.
type settings struct {
	Table            string `config:"table"`
	DynamoDBEndpoint string `config:"dynamodb_endpoint"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
}}

// services are the use cases the consequences apply.
type services struct {
	Jobs *job.Service
}

// consequence applies a fired deadline of one kind, which the Dispatcher
// hands it only while the item is at the epoch it fired at. It acts only
// on an item in a state the deadline applies to, so a second delivery,
// after its write moved the item on, changes nothing.
type consequence func(s services) func(ctx context.Context, f timers.Fired) error

// consequences are the deadline kinds the function applies. A fired
// deadline of any other kind fails, so a deployment sets the DeadlineVar
// only of a kind listed here.
var consequences = map[state.TimerKind]consequence{
	state.TerminationGraceTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Jobs.TerminationGrace(ctx, f.Entity) }
	},
	state.JobTimeoutTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Jobs.Timeout(ctx, f.Entity) }
	},
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	d, err := wire(context.Background(), os.Args[1:], os.LookupEnv, logger)
	if err != nil {
		logger.Error("timers stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(d.HandleSQS)
}

// load reads the settings and the deadlines writers arm, before anything
// reaches the network.
func load(args []string, lookup func(string) (string, bool)) (settings, store.Deadlines, error) {
	flags := pflag.NewFlagSet("timers", pflag.ContinueOnError)
	if err := wsconfig.Bind(table, flags); err != nil {
		return settings{}, store.Deadlines{}, err
	}
	if err := flags.Parse(args); err != nil {
		return settings{}, store.Deadlines{}, err
	}
	getenv := func(k string) string { v, _ := lookup(k); return v }
	s, _, err := wsconfig.Load[settings](table, flags, getenv)
	if err != nil {
		return settings{}, store.Deadlines{}, err
	}
	after, err := config.Deadlines(lookup)
	if err != nil {
		return settings{}, store.Deadlines{}, err
	}
	return s, store.Deadlines{After: after}, nil
}

// wire registers each consequence with the Dispatcher, reading epochs from
// the store.
func wire(ctx context.Context, args []string, lookup func(string) (string, bool), logger *slog.Logger) (*timers.Dispatcher, error) {
	s, deadlines, err := load(args, lookup)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: deadlines})
	if err != nil {
		return nil, err
	}
	svc := services{Jobs: &job.Service{Store: items.Jobs{Table: t}}}
	d := &timers.Dispatcher{Log: logger}
	for k, c := range consequences {
		d.Register(timers.Kind(k), timers.Handler{Epoch: items.Deadlines{Table: t}.Epoch(k), Fire: c(svc)})
	}
	return d, nil
}
