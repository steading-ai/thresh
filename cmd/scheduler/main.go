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
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/exec/local"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/meter"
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
	Backend          string `config:"backend"`
	TimersQueue      string `config:"timers_queue_url"`
	TimersQueueARN   string `config:"timers_queue_arn"`
	TimersRole       string `config:"timers_role_arn"`
	ScheduleGroup    string `config:"schedule_group"`
	ReconcileEvery   int    `config:"reconcile_interval_seconds"`
	DeadLetterQueue  string `config:"dead_letter_queue"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "scheduling_queue_url", Usage: "the URL of the scheduling FIFO queue, thresh-scheduling.fifo; required"},
	{Name: "aging_rounds", Default: fmt.Sprint(scheduler.DefaultAging), Usage: "the aging threshold, in rounds of a queue a pipeline may wait before it is served next; positive"},
	{Name: "backend", Usage: "the execution backend the reactor provisions on, local or fake, whose Burst caps the environments one pass reserves; required"},
	{Name: "timers_queue_url", Usage: "the URL of the timers queue, thresh-timers, where a pass arms the end of its queue's backoff; required"},
	{Name: "timers_queue_arn", Usage: "the ARN of the timers queue, which a backoff beyond an SQS delay's reach schedules a message to; required"},
	{Name: "timers_role_arn", Usage: "the role EventBridge Scheduler assumes to send to the timers queue; required"},
	{Name: "schedule_group", Usage: "the EventBridge Scheduler group every schedule goes in, the deployment's own; required"},
	{Name: "reconcile_interval_seconds", Default: "300", Usage: "how often the reconciler runs while any build or environment hasn't ended; at least 60, in whole minutes"},
	{Name: "dead_letter_queue", Default: defs.SchedulingDLQ.Name, Usage: "the name of the scheduling queue's dead-letter queue, whose records the scheduler handles as dead letters"},
}}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	h, err := wire(context.Background(), os.Args[1:], os.Getenv, logger)
	if err != nil {
		logger.Error("scheduler stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(meter.Invocation(logger.InfoContext, "scheduler", h.Handle))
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
	case limits[s.Backend] == (exec.Limits{}):
		return settings{}, fmt.Errorf("scheduler: THRESH_BACKEND must be ec2, local or fake, as the reactor's, not %q", s.Backend)
	case s.ReconcileEvery < 60 || s.ReconcileEvery%60 != 0:
		// The reconciler's schedule is a rate in whole minutes.
		return settings{}, fmt.Errorf("scheduler: reconcile_interval_seconds must be a whole number of minutes, at least 60, got %d", s.ReconcileEvery)
	case s.ScheduleGroup == "":
		return settings{}, errors.New("scheduler: THRESH_SCHEDULE_GROUP is required")
	}
	if err := timeradapters.CheckGroup(s.ScheduleGroup); err != nil {
		return settings{}, fmt.Errorf("scheduler: THRESH_SCHEDULE_GROUP: %w", err)
	}
	return s, nil
}

// limits are the rate-limit hints of the backends THRESH_BACKEND names.
var limits = map[string]exec.Limits{ec2.Name: ec2.DefaultLimits, "local": local.DefaultLimits, "fake": fake.DefaultLimits}

// wire wires a pass to the store and the provisioner's reservation,
// capped at the configured backend's Burst, and the handler to the
// scheduling queue it enqueues further passes on and the timers that end
// a queue's backoff.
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
	deadlines, schedules, err := timeradapters.Open(ctx, timeradapters.Target{QueueURL: s.TimersQueue, QueueARN: s.TimersQueueARN, Role: s.TimersRole, Group: s.ScheduleGroup})
	if err != nil {
		return nil, fmt.Errorf("scheduler: %w", err)
	}
	prov := items.Provisioning{Table: t}
	p := &provision.Provisioner{Store: prov, NewID: func() string { return ids.ULID(time.Now()) }, Prices: spending.Config{}}
	return &scheduler.Handler{
		Scheduler: &scheduler.Scheduler{Store: items.Scheduling{Table: t}, Reserver: p, Aging: uint64(s.Aging), Burst: limits[s.Backend].Burst},
		Enqueuer:  q,
		Retrier:   q,
		Waiting:   prov,
		Timers:    deadlines,
		Activity:  func(ctx context.Context) (int, error) { return items.Activity(ctx, t) },
		Schedules: schedules, ReconcileEvery: time.Duration(s.ReconcileEvery) * time.Second,
		DeadLetterQueue: s.DeadLetterQueue,
		Log:             logger,
	}, nil
}
