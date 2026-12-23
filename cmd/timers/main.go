// Command timers is the Lambda consuming the timers queue, thresh-timers:
// each message is a fired deadline, which the Dispatcher hands to its
// kind's consequence while the guarded item is still at the epoch it was
// armed at (docs/adr/0003-events-and-deadlines.md, "Timers").
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	wslog "github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/scheduling"
	adtimers "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/meter"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/timers"
)

// settings is the function's configuration.
type settings struct {
	Table            string `config:"table"`
	DynamoDBEndpoint string `config:"dynamodb_endpoint"`
	ReconcilePage    int    `config:"reconcile_page_size"`
	ReconcileLate    int    `config:"reconcile_tolerance_seconds"`
	StarvedAfter     int    `config:"reconcile_starved_seconds"`
	SchedulingQueue  string `config:"scheduling_queue_url"`
	Bucket           string `config:"bucket"`
	S3PathStyle      bool   `config:"s3_path_style"`
}

// reconcileBudget bounds one reconciler pass, well inside the timers
// queue's 30-second visibility timeout, so its message isn't delivered
// again while the pass runs.
const reconcileBudget = 20 * time.Second

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "reconcile_page_size", Default: "100", Usage: "how many items the due index lists one reconciler pass visits; positive"},
	{Name: "reconcile_tolerance_seconds", Default: "60", Usage: "how late a deadline's timer may be before the reconciler fires it instead; positive"},
	{Name: "reconcile_starved_seconds", Default: strconv.Itoa(int(scheduler.DefaultStarvedAfter / time.Second)), Usage: "how long a queue's oldest runnable job may wait before the reconciler schedules a pass for the queue; positive"},
	{Name: "scheduling_queue_url", Usage: "the URL of the scheduling FIFO queue, thresh-scheduling.fifo, where a queue's ended backoff schedules a pass; required"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding the build graphs too large for their items, which a build's lifetime reads"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator on a plain host name needs"},
}}

// services are the use cases the consequences apply.
type services struct {
	Jobs     *job.Service
	Recovery *recovery.Service
	Envs     *provision.Provisioner
	Builds   *cancel.Service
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
	state.JobExpiryTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Jobs.Expire(ctx, f.Entity) }
	},
	state.AcceptedNotStartedTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Recovery.AcceptedNotStarted(ctx, f.Entity) }
	},
	state.HeartbeatLossTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Recovery.HeartbeatLoss(ctx, f.Entity) }
	},
	state.AcquireWindowTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Recovery.AcquireWindow(ctx, f.Entity) }
	},
	state.TeardownGraceTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Recovery.TeardownGrace(ctx, f.Entity) }
	},
	// The environment drains; its job is lost when it ends, through the
	// reactor's handling of the end (handlers.Recovery).
	state.EnvLifetimeTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error {
			return s.Envs.Expire(ctx, f.Entity, state.EnvLifetime)
		}
	},
	// Firing writes that the retry is due; the reactor, which reaches the
	// backend, launches the environment again on that write.
	state.LaunchRetryTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Envs.RetryLaunch(ctx, f.Entity, f.Epoch) }
	},
	state.BuildLifetimeTimer: func(s services) func(context.Context, timers.Fired) error {
		return func(ctx context.Context, f timers.Fired) error { return s.Builds.Expire(ctx, f.Entity) }
	},
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	d, err := wire(context.Background(), os.Args[1:], os.LookupEnv, logger)
	if err != nil {
		logger.Error("timers stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(meter.Invocation(logger.InfoContext, "timers", d.HandleSQS))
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
	if s.SchedulingQueue == "" {
		return settings{}, store.Deadlines{}, errors.New("timers: THRESH_SCHEDULING_QUEUE_URL is required")
	}
	if s.ReconcilePage < 1 || s.ReconcileLate < 1 || s.StarvedAfter < 1 {
		return settings{}, store.Deadlines{}, fmt.Errorf("timers: reconcile_page_size, reconcile_tolerance_seconds and reconcile_starved_seconds must be positive, got %d, %d and %d", s.ReconcilePage, s.ReconcileLate, s.StarvedAfter)
	}
	after, err := config.Deadlines(lookup)
	if err != nil {
		return settings{}, store.Deadlines{}, err
	}
	return s, store.Deadlines{After: after}, nil
}

// wire registers each consequence with the Dispatcher, reading epochs from
// the store, and the handler of a queue's ended backoff, which schedules a
// pass for the queue.
func wire(ctx context.Context, args []string, lookup func(string) (string, bool), logger *slog.Logger) (*timers.Dispatcher, error) {
	s, deadlines, err := load(args, lookup)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: deadlines})
	if err != nil {
		return nil, err
	}
	jobs := &job.Service{Store: items.Jobs{Table: t}}
	// The consequences only write transitions; the reactor carries out
	// their effects, so the provisioner here needs no backend.
	envs := &provision.Provisioner{Store: items.Provisioning{Table: t}}
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, "")
	if err != nil {
		return nil, fmt.Errorf("timers: %w", err)
	}
	svc := services{
		Jobs: jobs, Recovery: &recovery.Service{Jobs: jobs, Envs: envs, Store: items.Provisioning{Table: t}},
		Envs: envs, Builds: &cancel.Service{Store: items.Builds{Table: t, Blobs: bucket}},
	}
	passes, err := scheduling.Open(ctx, s.SchedulingQueue)
	if err != nil {
		return nil, err
	}
	d := &timers.Dispatcher{Log: logger}
	d.Register(scheduler.BackoffTimer, scheduler.Backoff(items.Scheduling{Table: t}, passes))
	d.Register(scheduler.MonthTimer, scheduler.MonthStart(items.Provisioning{Table: t}, passes))
	// A pipeline schedule's timer submits its build, once per firing.
	fire := &schedule.Firer{
		Store: items.Schedules{Table: t}, Pipelines: &config.Service{Store: items.Config{Table: t}},
		Submitter: &build.Submitter{Store: items.Submissions{Table: t, Blobs: bucket}, NewID: func() string { return ids.ULID(time.Now()) }},
		Receipts:  store.Receipts{Table: t},
		Warn:      func(ctx context.Context, msg string, kv ...any) { logger.WarnContext(ctx, msg, kv...) },
	}
	d.Register(adtimers.PipelineSchedule, timers.Handler{Epoch: fire.Epoch, Fire: func(ctx context.Context, f timers.Fired) error {
		sent := f.Sent
		if sent.IsZero() {
			sent = time.Now()
		}
		return fire.Fire(ctx, f.Entity, sent)
	}})
	kinds := map[state.TimerKind]bool{}
	for k, c := range consequences {
		d.Register(timers.Kind(k), timers.Handler{Epoch: items.Deadlines{Table: t}.Epoch(k), Fire: c(svc)})
		kinds[k] = true
	}
	sweep := &recovery.Sweep{
		Store: items.Sweeps{Table: t},
		Fire: func(ctx context.Context, due recovery.Due) error {
			return d.Dispatch(ctx, timers.Fired{Kind: timers.Kind(due.Kind), Entity: due.Entity, Epoch: due.Epoch})
		},
		Kinds:     kinds,
		Tolerance: time.Duration(s.ReconcileLate) * time.Second,
	}
	groups := &concurrency.Sweep{Service: &concurrency.Service{Store: items.Concurrency{Table: t}}}
	published, err := acquisition.OpenSweeper(ctx, wslog.New("acquisition"))
	if err != nil {
		return nil, fmt.Errorf("timers: %w", err)
	}
	tokens := provision.TokenSweep{Store: items.Provisioning{Table: t}, Published: published, Error: logger.ErrorContext}
	starved := &scheduler.Starved{Store: items.Scheduling{Table: t}, Enqueuer: passes, After: time.Duration(s.StarvedAfter) * time.Second, Log: logger}
	steps := []timers.Step{sweep, groups, starved, tokens}
	d.Reconciler = &timers.Reconciler{Steps: steps, Cursors: timers.MemoryCursors{}, PageSize: s.ReconcilePage, Budget: reconcileBudget}
	return d, nil
}
