// Command reactor is the Lambda consuming the table's DynamoDB stream
// (docs/adr/0003-events-and-deadlines.md "Reactor"). It registers the
// provisioner's handlers, the step graph's re-evaluation and the log
// compaction's enqueue. It also writes the pipelines' event logs, from
// the events FIFO queue, and reports EC2's events, from the EC2 events
// queue.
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
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/compaction"
	"github.com/steading-ai/thresh/internal/adapters/eventlog"
	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/adapters/github"
	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/adapters/scheduling"
	"github.com/steading-ai/thresh/internal/adapters/secrets"
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/exec/local"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/meter"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// settings is the reactor's configuration. The global environment limit
// is read apart, by capacity.GlobalLimit.
type settings struct {
	Table            string   `config:"table"`
	DynamoDBEndpoint string   `config:"dynamodb_endpoint"`
	KeyFile          string   `config:"key_file"`
	KMSKeys          []string `config:"kms_keys"`
	Backend          string   `config:"backend"`
	EdgeEndpoint     string   `config:"edge_endpoint"`
	EnvLifetime      int      `config:"env_lifetime_seconds"`
	TokenTTL         int      `config:"acquisition_token_ttl_seconds"`
	RunID            string   `config:"run_id"`
	Network          string   `config:"env_network"`
	EnvSSMEndpoint   string   `config:"env_ssm_endpoint"`
	EnvSSMRegion     string   `config:"env_ssm_region"`
	EnvSTSEndpoint   string   `config:"env_sts_endpoint"`
	EnvTrustVolume   string   `config:"env_trust_volume"`
	CompactionQueue  string   `config:"compaction_queue_url"`
	SchedulingQueue  string   `config:"scheduling_queue_url"`
	EventsQueue      string   `config:"events_queue_url"`
	TimersQueue      string   `config:"timers_queue_url"`
	TimersQueueARN   string   `config:"timers_queue_arn"`
	TimersRole       string   `config:"timers_role_arn"`
	ScheduleGroup    string   `config:"schedule_group"`
	SyntheticURL     string   `config:"synthetic_endpoint"`
	TriggerDepth     int      `config:"trigger_depth_limit"`
	Bucket           string   `config:"bucket"`
	S3PathStyle      bool     `config:"s3_path_style"`
	GitHubAppID      string   `config:"github_app_id"`
	GitHubAppKey     string   `config:"github_app_key_parameter"`
	EC2Subnets       []string `config:"ec2_subnet_ids"`
	EC2Group         string   `config:"ec2_security_group_id"`
	EC2Profile       string   `config:"ec2_instance_profile_arn"`
	EC2Agent         string   `config:"ec2_agent_version"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "key_file", Usage: "the file-backed P-256 signing key, generated when missing; used when kms_keys is empty"},
	{Name: "kms_keys", Usage: "KMS key IDs or ARNs whose tokens verify, the signing key first"},
	{Name: "backend", Usage: "the execution backend: ec2 (instant Spot fleets), local (containers) or fake (in-process, for development)"},
	{Name: "edge_endpoint", Usage: "the edge's /v3 URL, as an environment reaches it"},
	{Name: "env_lifetime_seconds", Default: fmt.Sprint(defs.MaxJobRuntime * 3600), Usage: "how long an environment may exist; positive, and at most the longest a job may run"},
	{Name: "acquisition_token_ttl_seconds", Default: "600", Usage: "how long an environment's acquisition token is accepted for; positive"},
	{Name: "run_id", Usage: "the deployment's name, which the local backend labels its containers with and the ec2 backend its instances and launch templates; required by local and ec2"},
	{Name: "env_network", Usage: "the container network the local backend's environments join"},
	{Name: "env_ssm_endpoint", Usage: "the SSM endpoint, as the local backend's environments reach it"},
	{Name: "env_ssm_region", Usage: "the SSM region the local backend's environments use"},
	{Name: "env_sts_endpoint", Usage: "the STS endpoint, as the local backend's environments reach it, for jobs with workload identity"},
	{Name: "env_trust_volume", Usage: "the volume whose trust directory holds a CA the local backend's environments trust, such as the gateway shim's"},
	{Name: "compaction_queue_url", Usage: "the URL of the log compaction queue, thresh-log-compaction; required"},
	{Name: "scheduling_queue_url", Usage: "the URL of the scheduling FIFO queue, thresh-scheduling.fifo; required"},
	{Name: "events_queue_url", Usage: "the URL of the events FIFO queue, thresh-events.fifo, which build and job changes are published to for the event log; required"},
	{Name: "timers_queue_url", Usage: "the URL of the timers queue, thresh-timers, which deadlines are delayed messages to; required"},
	{Name: "timers_queue_arn", Usage: "the ARN of the timers queue, which deadline schedules target; required"},
	{Name: "timers_role_arn", Usage: "the role EventBridge Scheduler assumes to send to the timers queue; required"},
	{Name: "schedule_group", Usage: "the EventBridge Scheduler group every schedule goes in, the deployment's own; required"},
	{Name: "trigger_depth_limit", Default: fmt.Sprint(build.DefaultTriggerDepth), Usage: "how many triggered builds deep a chain of trigger steps may go; positive"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding the build graphs too large for their items"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator on a plain host name needs"},
	{Name: "github_app_id", Usage: "the GitHub App that reports webhook builds' states as commit statuses; none reports nothing"},
	{Name: "github_app_key_parameter", Default: "/thresh/github/app-private-key", Usage: "the SSM parameter holding the GitHub App's private key, in PEM"},
	{Name: "ec2_subnet_ids", Usage: "the subnets the ec2 backend's fleets launch in; required by ec2"},
	{Name: "ec2_security_group_id", Usage: "the security group of the ec2 backend's instances; required by ec2"},
	{Name: "ec2_instance_profile_arn", Usage: "the instance profile of the ec2 backend's instances, their bootstrap identity; required by ec2"},
	{Name: "ec2_agent_version", Default: AgentVersion, Usage: "the agent version whose environment images the ec2 backend launches, by their thresh:agent-version tag"},
	{Name: "synthetic_endpoint", Usage: "the load driver's control API (cmd/thresh-load), for queues whose template names the synthetic backend; none when empty"},
}}

func main() {
	r, err := wire(context.Background(), os.Args[1:], os.LookupEnv, nil)
	if err != nil {
		log.New("reactor").Error(context.Background(), "reactor stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(meter.Invocation(log.New("reactor").Info, "reactor", r.Invoke))
}

// load reads the settings and the global limit, before anything reaches
// the network, so a misconfigured function stops at once.
func load(args []string, lookup func(string) (string, bool)) (settings, int, error) {
	flags := pflag.NewFlagSet("reactor", pflag.ContinueOnError)
	if err := wsconfig.Bind(table, flags); err != nil {
		return settings{}, 0, err
	}
	if err := flags.Parse(args); err != nil {
		return settings{}, 0, err
	}
	getenv := func(k string) string { v, _ := lookup(k); return v }
	s, _, err := wsconfig.Load[settings](table, flags, getenv)
	if err != nil {
		return settings{}, 0, err
	}
	limit, err := capacity.GlobalLimit(lookup)
	if err != nil {
		return settings{}, 0, fmt.Errorf("reactor: %w", err)
	}
	switch {
	case s.Backend != "local" && s.Backend != "fake" && s.Backend != ec2.Name:
		return settings{}, 0, fmt.Errorf("reactor: THRESH_BACKEND must be ec2, local or fake, not %q", s.Backend)
	case (s.Backend == "local" || s.Backend == ec2.Name) && s.RunID == "":
		return settings{}, 0, fmt.Errorf("reactor: the %s backend requires THRESH_RUN_ID", s.Backend)
	case s.Backend == ec2.Name && len(s.RunID) > fleet.MaxDeployment:
		return settings{}, 0, fmt.Errorf("reactor: the ec2 backend's THRESH_RUN_ID is at most %d characters, since it names the launch template's client token, not %d", fleet.MaxDeployment, len(s.RunID))
	case s.Backend == ec2.Name && (len(s.EC2Subnets) == 0 || s.EC2Group == "" || s.EC2Profile == ""):
		return settings{}, 0, errors.New("reactor: the ec2 backend requires THRESH_EC2_SUBNET_IDS, THRESH_EC2_SECURITY_GROUP_ID and THRESH_EC2_INSTANCE_PROFILE_ARN")
	case s.EdgeEndpoint == "":
		return settings{}, 0, errors.New("reactor: THRESH_EDGE_ENDPOINT is required")
	case s.TriggerDepth <= 0:
		return settings{}, 0, fmt.Errorf("reactor: trigger_depth_limit must be positive, got %d", s.TriggerDepth)
	case s.EnvLifetime <= 0:
		return settings{}, 0, fmt.Errorf("reactor: env_lifetime_seconds must be positive, got %d", s.EnvLifetime)
	case s.EnvLifetime > defs.MaxJobRuntime*3600:
		// A job's log chunks expire on the assumption that no job runs
		// longer.
		return settings{}, 0, fmt.Errorf("reactor: env_lifetime_seconds %d is over the longest a job may run, %d", s.EnvLifetime, defs.MaxJobRuntime*3600)
	case s.CompactionQueue == "":
		return settings{}, 0, errors.New("reactor: THRESH_COMPACTION_QUEUE_URL is required")
	case s.SchedulingQueue == "":
		return settings{}, 0, errors.New("reactor: THRESH_SCHEDULING_QUEUE_URL is required")
	case s.EventsQueue == "":
		return settings{}, 0, errors.New("reactor: THRESH_EVENTS_QUEUE_URL is required")
	case s.TimersQueue == "" || s.TimersQueueARN == "" || s.TimersRole == "":
		return settings{}, 0, errors.New("reactor: THRESH_TIMERS_QUEUE_URL, THRESH_TIMERS_QUEUE_ARN and THRESH_TIMERS_ROLE_ARN are required")
	case s.ScheduleGroup == "":
		return settings{}, 0, errors.New("reactor: THRESH_SCHEDULE_GROUP is required")
	case s.TokenTTL <= 0:
		return settings{}, 0, fmt.Errorf("reactor: acquisition_token_ttl_seconds must be positive, got %d", s.TokenTTL)
	}
	if err := timeradapters.CheckGroup(s.ScheduleGroup); err != nil {
		return settings{}, 0, fmt.Errorf("reactor: THRESH_SCHEDULE_GROUP: %w", err)
	}
	return s, limit, nil
}

// wire wires the provisioner and the step graph's evaluator to the
// store, the backend and the credentials, and registers their handlers
// and the log compaction's. It reaches DynamoDB through db, or through
// the SDK's client when db is nil.
func wire(ctx context.Context, args []string, lookup func(string) (string, bool), db store.API) (*function, error) {
	fn := &function{}
	s, limit, err := load(args, lookup)
	if err != nil {
		return nil, err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	after, err := config.Deadlines(lookup)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: store.Deadlines{After: after}, API: db})
	if err != nil {
		return nil, err
	}
	if err := items.EnsureGlobalCapacity(ctx, t, limit); err != nil {
		return nil, err
	}
	signing, signingKey, err := kms.Signing(ctx, s.KMSKeys, s.KeyFile)
	if errors.Is(err, kms.ErrNoSigningKey) {
		return nil, errors.New("reactor: set THRESH_KMS_KEYS or THRESH_KEY_FILE")
	}
	if err != nil {
		return nil, err
	}
	svc := &creds.Service{Records: items.Credentials{Table: t}, Keys: signing, SigningKey: signingKey}
	publisher, err := acquisition.Open(ctx, svc, time.Duration(s.TokenTTL)*time.Second, log.New("acquisition"))
	if err != nil {
		return nil, err
	}
	p := &provision.Provisioner{
		Store:       items.Provisioning{Table: t},
		Credentials: publisher,
		Tokens:      svc,
		NewID:       func() string { return ids.ULID(time.Now()) },
		Endpoint:    s.EdgeEndpoint,
		Lifetime:    time.Duration(s.EnvLifetime) * time.Second,
		Prices:      spending.Config{},
		Log:         logger,
	}
	sink := exec.SinkFunc(func(ev exec.Event) {
		if err := p.Observe(context.Background(), ev); err != nil {
			logger.Error("observing a backend event", "env_id", ev.EnvID, "kind", string(ev.Kind), "error", err.Error())
		}
	})
	switch s.Backend {
	case "local":
		b, err := local.New(local.Config{
			RunID: s.RunID, Network: s.Network, SSMEndpoint: s.EnvSSMEndpoint, SSMRegion: s.EnvSSMRegion,
			STSEndpoint: s.EnvSTSEndpoint, TrustVolume: s.EnvTrustVolume, Log: logger,
		}, sink)
		if err != nil {
			return nil, err
		}
		p.Backend = b
	case ec2.Name:
		client, err := fleet.Open(ctx, fleet.Config{
			Deployment: s.RunID, SubnetIDs: s.EC2Subnets, SecurityGroupID: s.EC2Group,
			InstanceProfileARN: s.EC2Profile, AgentVersion: s.EC2Agent,
		})
		if err != nil {
			return nil, err
		}
		b := ec2.New(ec2.Config{API: client, Limits: ec2.DefaultLimits, Report: p.Observe}, sink)
		p.Backend, fn.ec2 = b, b
	case "fake":
		f := fake.New(sink, fake.Options{})
		p.Backend = stackBackend{Backend: f, observe: p.Observe}
		fn.flush = f.Flush
	}
	if s.SyntheticURL != "" {
		// Load tests only, in the local stack: the synthetic backend takes
		// the load driver's events between invocations. The router
		// terminates an environment the driver runs there alone.
		p.Backend = exec.Router{
			Default: p.Backend,
			Named:   map[string]exec.Backend{synthetic.Name: synthetic.NewBackend(synthetic.BackendOptions{URL: s.SyntheticURL, Log: logger}, sink)},
			Locate:  locator(items.Provisioning{Table: t}),
		}
	}
	compactions, err := compaction.Open(ctx, s.CompactionQueue, defs.EdgeTimeout*time.Second)
	if err != nil {
		return nil, err
	}
	passes, err := scheduling.Open(ctx, s.SchedulingQueue)
	if err != nil {
		return nil, err
	}
	deadlines, _, err := timeradapters.Open(ctx, timeradapters.Target{QueueURL: s.TimersQueue, QueueARN: s.TimersQueueARN, Role: s.TimersRole, Group: s.ScheduleGroup})
	if err != nil {
		return nil, fmt.Errorf("reactor: %w", err)
	}
	reg := &reactor.Registry{}
	handlers.Deadlines(reg, deadlines)
	handlers.Provision(reg, p)
	handlers.Activity(reg, passes)
	handlers.Recovery(reg, &recovery.Service{Jobs: &job.Service{Store: items.Jobs{Table: t}}, Envs: p, Store: items.Provisioning{Table: t}}, p)
	handlers.Scheduling(reg, passes, items.Provisioning{Table: t})
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, "")
	if err != nil {
		return nil, fmt.Errorf("reactor: %w", err)
	}
	evaluator := &build.Evaluator{Store: items.Builds{Table: t, Blobs: bucket}}
	handlers.DAG(reg, evaluator)
	handlers.Upload(reg, &build.Uploads{Store: items.Uploads{Table: t, Blobs: bucket}}, evaluator)
	canceler := &cancel.Service{Store: items.Builds{Table: t, Blobs: bucket}}
	handlers.Cancel(reg, canceler, evaluator)
	handlers.Intermediate(reg, &cancel.Intermediate{Cancel: canceler, Branches: items.Builds{Table: t, Blobs: bucket}, Pipelines: items.Config{Table: t}})
	submissions := items.Submissions{Table: t, Blobs: bucket}
	handlers.Trigger(reg, &build.Triggerer{
		Store:     items.Triggers{Submissions: submissions},
		Submitter: &build.Submitter{Store: submissions, NewID: func() string { return ids.ULID(time.Now()) }},
		MaxDepth:  s.TriggerDepth,
	}, canceler)
	handlers.Targeting(reg, &targeting.Service{Store: items.Targeting{Table: t}})
	handlers.Concurrency(reg, &concurrency.Service{Store: items.Concurrency{Table: t}})
	handlers.Logs(reg, compactions)
	published, err := eventlog.Open(ctx, s.EventsQueue)
	if err != nil {
		return nil, fmt.Errorf("reactor: %w", err)
	}
	handlers.Events(reg, published)
	fn.eventLog = &handlers.EventLog{Log: &event.Log{Store: items.Events{Table: t}}, Logger: logger}
	fn.eventsQueue, fn.ec2Queue = consumedQueues(s.EventsQueue)
	fn.log = logger
	if s.GitHubAppID != "" {
		// Without its key the reactor reports nothing, and does the rest
		// of its work.
		if app, err := githubApp(ctx, s); err != nil {
			logger.Error("reactor: reporting commit statuses is off", "error", err)
		} else {
			handlers.Status(reg, &status.Service{GitHub: app, Pipelines: items.Config{Table: t}, Builds: items.Builds{Table: t}, Log: logger})
		}
	}
	fn.reactor = &reactor.Reactor{Codec: codec{}, Registry: reg, Log: logger}
	return fn, nil
}

// githubApp is the GitHub App s names, with its private key read from
// Parameter Store once, at a cold start.
func githubApp(ctx context.Context, s settings) (*github.App, error) {
	params, err := secrets.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("reactor: %w", err)
	}
	return github.Load(ctx, s.GitHubAppID, s.GitHubAppKey, params.Get)
}
