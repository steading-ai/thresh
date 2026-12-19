// Package apiserver is the api function's configuration and handler,
// shared by its Lambda entry points in cmd/api and by the gateway shim,
// which serves the stream entry point in process (ADR 0007).
package apiserver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect/v2/connecthttp"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/log"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	// Registers the native API's files, which protoregistry finds by name.
	_ "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/adapters/artifacts"
	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/adapters/secrets"
	adtimers "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/api/builds"
	apiobserve "github.com/steading-ai/thresh/internal/api/observe"
	"github.com/steading-ai/thresh/internal/api/operator"
	"github.com/steading-ai/thresh/internal/api/webhook"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// Settings is the function's configuration.
type Settings struct {
	Addr              string `config:"addr"`
	Entry             string `config:"entry"`
	Env               string `config:"env"`
	DevRoutes         bool   `config:"dev_routes"`
	DevToken          string `config:"dev_token"`
	Table             string `config:"table"`
	DynamoDBEndpoint  string `config:"dynamodb_endpoint"`
	Bucket            string `config:"bucket"`
	S3PathStyle       bool   `config:"s3_path_style"`
	ArtifactEndpoint  string `config:"artifact_endpoint_url"`
	ArtifactExpiry    int    `config:"artifact_url_expiry_seconds"`
	ArtifactRetention int    `config:"artifact_retention_days"`
	StreamMax         int    `config:"stream_max_seconds"`
	TimersQueueARN    string `config:"timers_queue_arn"`
	TimersRole        string `config:"timers_role_arn"`
	ScheduleGroup     string `config:"schedule_group"`
	// KMSHashKeys name the KMS HMAC keys the request-hash keys derive
	// from, the current first and then those receipts may still have been
	// hashed under.
	KMSHashKeys []string `config:"kms_hash_keys"`
}

// Table is how Settings are read from flags and THRESH_ variables.
var Table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "addr", Flag: "addr", Usage: "serve plain HTTP on this address instead of running as a Lambda function; for specs only"},
	{Name: "entry", Default: "any", Usage: "the Lambda event the function serves: http for the HTTP API's payload v2, stream for the REST API's stream mapping, or any for whichever it is invoked with"},
	{Name: "env", Default: "local", Usage: "where the function runs: local, or aws in a deployment"},
	{Name: "dev_routes", Default: "false", Usage: "serve the development submission route under /dev/v1/; never in a deployment"},
	{Name: "dev_token", Usage: "the token the development route requires; required with dev_routes"},
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding job logs, artifacts and the build graphs too large for their items"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator needs"},
	{Name: "artifact_endpoint_url", Usage: "the S3 endpoint the artifact download URLs it presigns name, when callers reach S3 at another address than the function does"},
	{Name: "artifact_retention_days", Default: fmt.Sprint(defs.Artifacts.Days), Usage: "days after its creation that an artifact in the deployment's storage stays downloadable, the same days as the storage's lifecycle rule; at least 1"},
	{Name: "artifact_url_expiry_seconds", Default: "600", Usage: "how long an artifact download URL works"},
	{Name: "kms_hash_keys", Usage: "KMS HMAC key IDs, ARNs or aliases the idempotency request-hash keys derive from, the current one first; required where THRESH_ENV is aws, and with none a request's hash is unkeyed"},
	{Name: "timers_queue_arn", Usage: "the ARN of the timers queue, thresh-timers, which pipeline schedules target; without it and timers_role_arn the API keeps no schedules"},
	{Name: "timers_role_arn", Usage: "the role EventBridge Scheduler assumes to send a pipeline schedule's timer to the timers queue"},
	{Name: "schedule_group", Usage: "the EventBridge Scheduler group every schedule goes in, the deployment's own; required"},
	{Name: "stream_max_seconds", Default: "840", Usage: "how long a Watch procedure streams before it ends with its cursor; at most 840, under REST STREAM's 15 minutes"},
}}

// Load reads and checks the settings before anything reaches the network,
// so a misconfigured function stops at once.
func Load(args []string, getenv func(string) string) (Settings, error) {
	flags := pflag.NewFlagSet("api", pflag.ContinueOnError)
	if err := wsconfig.Bind(Table, flags); err != nil {
		return Settings{}, err
	}
	if err := flags.Parse(args); err != nil {
		return Settings{}, err
	}
	s, _, err := wsconfig.Load[Settings](Table, flags, getenv)
	if err != nil {
		return Settings{}, err
	}
	return s, check(s)
}

func check(s Settings) error {
	switch {
	case s.StreamMax <= 0 || time.Duration(s.StreamMax)*time.Second > apiobserve.DefaultMaxStream:
		return fmt.Errorf("api: THRESH_STREAM_MAX_SECONDS must be from 1 to %d", int(apiobserve.DefaultMaxStream/time.Second))
	case s.Entry != "http" && s.Entry != "stream" && s.Entry != "any":
		return errors.New("api: THRESH_ENTRY must be http, stream or any")
	case s.ArtifactRetention < 1:
		return fmt.Errorf("api: THRESH_ARTIFACT_RETENTION_DAYS must be at least 1, got %d", s.ArtifactRetention)
	case s.ArtifactExpiry <= 0 || time.Duration(s.ArtifactExpiry)*time.Second > artifacts.MaxExpiry:
		return fmt.Errorf("api: THRESH_ARTIFACT_URL_EXPIRY_SECONDS must be from 1 to %d", int(artifacts.MaxExpiry/time.Second))
	case s.Env != "local" && s.Env != "aws":
		return errors.New("api: THRESH_ENV must be local or aws")
	case s.DevRoutes && s.Env == "aws":
		return errors.New("api: THRESH_DEV_ROUTES is for development and is refused where THRESH_ENV is aws")
	case s.DevRoutes && s.DevToken == "":
		return errors.New("api: THRESH_DEV_ROUTES needs THRESH_DEV_TOKEN")
	case s.Env == "aws" && len(s.KMSHashKeys) == 0:
		return errors.New("api: THRESH_KMS_HASH_KEYS is required where THRESH_ENV is aws, so no receipt confirms a guess of a secret")
	case s.ScheduleGroup == "":
		return errors.New("api: THRESH_SCHEDULE_GROUP is required")
	}
	if err := adtimers.CheckGroup(s.ScheduleGroup); err != nil {
		return fmt.Errorf("api: THRESH_SCHEDULE_GROUP: %w", err)
	}
	return nil
}

// Wire builds the handler for the entry s names: the HTTP API's, which
// refuses the server-streaming procedures, or the stream mapping's, which
// serves every procedure. With an address, or the any entry, it is the
// stream mapping's.
func Wire(ctx context.Context, s Settings) (http.Handler, error) {
	buffered, streamed, err := Handlers(ctx, s)
	if err != nil {
		return nil, err
	}
	if s.Entry == "http" && s.Addr == "" {
		return buffered, nil
	}
	return streamed, nil
}

// Handlers builds the function's two handlers, each serving the native
// API, the GitHub webhook receiver, the development route when enabled,
// and 404 for every other request: buffered, for the HTTP API, which
// refuses the server-streaming procedures, and streamed, for the stream
// mapping, which serves them.
func Handlers(ctx context.Context, s Settings) (buffered, streamed http.Handler, err error) {
	after, err := config.Deadlines(nil)
	if err != nil {
		return nil, nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: store.Deadlines{After: after}})
	if err != nil {
		return nil, nil, err
	}
	newID := func() string { return ids.ULID(time.Now()) }
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, defs.LogChunks.Tagging())
	if err != nil {
		return nil, nil, err
	}
	// A cluster's secrets refuse its delete.
	secretKeys, err := secrets.Open(ctx)
	if err != nil {
		return nil, nil, err
	}
	storage, err := artifacts.Open(ctx, s.Bucket, s.S3PathStyle, s.ArtifactEndpoint, time.Duration(s.ArtifactExpiry)*time.Second)
	if err != nil {
		return nil, nil, err
	}
	var hashKeys [][]byte
	if len(s.KMSHashKeys) > 0 {
		if hashKeys, err = kms.OpenHashKeys(ctx, s.KMSHashKeys...); err != nil {
			return nil, nil, err
		}
	}
	logService := &logs.Service{Store: items.Logs{Table: t}, Blobs: bucket, MaxJobRuntime: defs.MaxJobRuntime * time.Hour}
	reads := &observe.Service{
		Store:             items.Observe{Table: t, Blobs: bucket},
		Logs:              logService,
		Events:            &event.Log{Store: items.Events{Table: t}},
		Artifacts:         items.Artifacts{Table: t},
		Annotations:       &annotation.Service{Store: items.Annotations{Table: t}},
		Downloads:         storage,
		DownloadExpiry:    time.Duration(s.ArtifactExpiry) * time.Second,
		ArtifactRetention: time.Duration(s.ArtifactRetention) * 24 * time.Hour,
		Settle:            defs.EdgeTimeout * time.Second,
	}
	submitter := &build.Submitter{Store: items.Submissions{Table: t, Blobs: bucket}, NewID: newID}
	canceler := &cancel.Service{Store: items.Builds{Table: t, Blobs: bucket}}
	unblocker := &build.Unblocker{Store: items.Builds{Table: t, Blobs: bucket}}
	mux := http.NewServeMux()
	mux.Handle("/", http.NotFoundHandler())
	mux.Handle(webhook.Path, &webhook.Handler{
		Secrets: secretKeys, Pipelines: items.Config{Table: t}, Submitter: submitter,
		Receipts: store.Receipts{Table: t}, Log: log.New("api"),
	})
	var schedules *schedule.Service
	if s.TimersQueueARN != "" || s.TimersRole != "" {
		timers, err := adtimers.OpenSchedules(ctx, adtimers.Target{QueueARN: s.TimersQueueARN, Role: s.TimersRole, Group: s.ScheduleGroup})
		if err != nil {
			return nil, nil, fmt.Errorf("api: %w", err)
		}
		schedules = &schedule.Service{Store: items.Schedules{Table: t}, Timers: timers, NewID: newID}
	}
	connecthttp.Mount(mux, api.NewServer(api.Options{
		Tokens:   &apitoken.Service{Store: items.APITokens{Table: t}, NewID: newID},
		Receipts: store.Receipts{Table: t},
		HashKeys: hashKeys,
		Logger:   log.New("api"),
		Observe:  &apiobserve.Handlers{MaxStream: time.Duration(s.StreamMax) * time.Second, Service: reads},
		Builds: &builds.Handlers{
			Observe: reads, Lister: items.Observe{Table: t, Blobs: bucket}, Submitter: submitter, Canceler: canceler,
			Retrier: &build.Retrier{Store: items.Builds{Table: t, Blobs: bucket}, NewID: newID, Lifetime: after[state.BuildLifetimeTimer]}, Unblocker: unblocker,
		},
		Operator: &operator.Handlers{
			Config:    &config.Service{Store: items.Config{Table: t}, Secrets: secretKeys, Schedules: items.Schedules{Table: t}, NewID: newID},
			Schedules: schedules,
			Usage:     items.Scheduling{Table: t}, Spending: items.Spending{Table: t},
			Envs:    &agent.Service{Store: items.Agents{Table: t}},
			Secrets: &secret.Service{Values: secretKeys, Meta: items.Secrets{Table: t}},
		},
	}))
	if !s.DevRoutes {
		return refuseStreams(mux), mux, nil
	}
	dev := &devroute.Handler{
		Token:     s.DevToken,
		Submitter: submitter,
		Builds:    items.Builds{Table: t, Blobs: bucket},
		Logs:      logService,
		Canceler:  canceler,
		Unblocker: unblocker,
	}
	mux.Handle(devroute.Prefix, dev.Routes())
	return refuseStreams(mux), mux, nil
}

// refuseStreams answers 404, which a Connect client reads as
// unimplemented, to a server-streaming procedure called through the HTTP
// API: the HTTP API buffers a response until the handler returns, so a
// Watch there would only run into the integration timeout. Those
// procedures are served under the stream mapping
// (docs/adr/0006-ingress-and-native-api.md, "Topology").
func refuseStreams(next http.Handler) http.Handler {
	streaming := map[string]bool{}
	protoregistry.GlobalFiles.RangeFilesByPackage("thresh.v1", func(f protoreflect.FileDescriptor) bool {
		for i := range f.Services().Len() {
			svc := f.Services().Get(i)
			for j := range svc.Methods().Len() {
				if m := svc.Methods().Get(j); m.IsStreamingServer() {
					streaming["/"+string(svc.FullName())+"/"+string(m.Name())] = true
				}
			}
		}
		return true
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if streaming[r.URL.Path] {
			http.Error(w, "a streaming procedure is served under /stream", http.StatusNotFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}
