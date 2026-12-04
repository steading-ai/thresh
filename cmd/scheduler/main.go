// Command scheduler is the Lambda consuming the scheduling FIFO queue,
// thresh-scheduling.fifo: for each "schedule queue Q" it runs a
// scheduling pass over Q (docs/adr/0003-events-and-deadlines.md,
// "Scheduling serialization"; docs/adr/0005-capacity-and-scheduling.md,
// "Fairness").
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/adapters/scheduling"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// settings is the scheduler's configuration.
type settings struct {
	Table            string `config:"table"`
	DynamoDBEndpoint string `config:"dynamodb_endpoint"`
	SchedulingQueue  string `config:"scheduling_queue_url"`
	Aging            int    `config:"aging_rounds"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "scheduling_queue_url", Usage: "the URL of the scheduling FIFO queue, thresh-scheduling.fifo; required"},
	{Name: "aging_rounds", Default: fmt.Sprint(scheduler.DefaultAging), Usage: "the aging threshold, in rounds of a queue a pipeline may wait before it is served next; positive"},
}}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	h, err := wire(context.Background(), os.Args[1:], os.Getenv, logger)
	if err != nil {
		logger.Error("scheduler stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(h.Handle)
}

// load reads and checks the settings.
func load(args []string, getenv func(string) string) (settings, error) {
	flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
	if err := wsconfig.Bind(table, flags); err != nil {
		return settings{}, err
	}
	if err := flags.Parse(args); err != nil {
		return settings{}, err
	}
	s, _, err := wsconfig.Load[settings](table, flags, getenv)
	if err != nil {
		return settings{}, err
	}
	switch {
	case s.SchedulingQueue == "":
		return settings{}, errors.New("scheduler: THRESH_SCHEDULING_QUEUE_URL is required")
	case s.Aging <= 0:
		return settings{}, fmt.Errorf("scheduler: aging_rounds must be positive, got %d", s.Aging)
	}
	return s, nil
}

// wire wires a pass to the store and the provisioner's reservation, and
// the handler to the scheduling queue it enqueues further passes on.
func wire(ctx context.Context, args []string, getenv func(string) string, logger *slog.Logger) (*scheduler.Handler, error) {
	s, err := load(args, getenv)
	if err != nil {
		return nil, err
	}
	after, err := config.Deadlines(nil)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: store.Deadlines{After: after}})
	if err != nil {
		return nil, err
	}
	q, err := scheduling.Open(ctx, s.SchedulingQueue)
	if err != nil {
		return nil, err
	}
	prov := items.Provisioning{Table: t}
	p := &provision.Provisioner{Store: prov, NewID: func() string { return ids.ULID(time.Now()) }, Prices: spending.Config{}}
	return &scheduler.Handler{
		Scheduler: &scheduler.Scheduler{Store: items.Scheduling{Table: t}, Reserver: p, Aging: uint64(s.Aging)},
		Enqueuer:  q,
		Waiting:   prov,
		Log:       logger,
	}, nil
}
