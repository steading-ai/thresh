// Command edge is the Lambda serving the agent API under /v3
// (docs/adr/0006-ingress-and-native-api.md). With --addr it serves the
// same router over plain HTTP instead, for specs.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/artifacts"
	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/github"
	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/adapters/secrets"
	adapterworkload "github.com/steading-ai/thresh/internal/adapters/workload"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	domainbuild "github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/edge"
	edgeannotations "github.com/steading-ai/thresh/internal/edge/annotations"
	edgeartifacts "github.com/steading-ai/thresh/internal/edge/artifacts"
	edgecache "github.com/steading-ai/thresh/internal/edge/cache"
	"github.com/steading-ai/thresh/internal/edge/jobs"
	"github.com/steading-ai/thresh/internal/edge/lifecycle"
	edgelogs "github.com/steading-ai/thresh/internal/edge/logs"
	edgemetadata "github.com/steading-ai/thresh/internal/edge/metadata"
	edgeoidc "github.com/steading-ai/thresh/internal/edge/oidc"
	edgepipelines "github.com/steading-ai/thresh/internal/edge/pipelines"
	edgesecrets "github.com/steading-ai/thresh/internal/edge/secrets"
	edgesteps "github.com/steading-ai/thresh/internal/edge/steps"
	edgeworkload "github.com/steading-ai/thresh/internal/edge/workload"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// maxChunk is the largest chunk an agent may cut. A chunk reaches the edge
// gzipped and base64-encoded in an HTTP API event, which Lambda refuses
// past routes.MaxInvokePayload; incompressible output gzips to about its
// own size, so a chunk is at most three quarters of that, less room for
// the event's other fields, and within the edge's own limit.
const maxChunk = min(logs.DefaultMaxChunkSize, 4<<20)

// settings is the edge's configuration.
type settings struct {
	Addr              string   `config:"addr"`
	Table             string   `config:"table"`
	DynamoDBEndpoint  string   `config:"dynamodb_endpoint"`
	KeyFile           string   `config:"key_file"`
	KMSKeys           []string `config:"kms_keys"`
	MaxBody           int64    `config:"max_body"`
	Organization      string   `config:"organization"`
	PingInterval      int      `config:"ping_interval"`
	Heartbeat         int      `config:"heartbeat_interval"`
	JobStatus         int      `config:"job_status_interval"`
	ChunksInterval    int      `config:"chunks_interval_seconds"`
	ChunksMaxSize     int64    `config:"chunks_max_size_bytes"`
	LogMaxSize        int64    `config:"log_max_size_bytes"`
	TimeoutDefault    int      `config:"job_timeout_default_minutes"`
	TimeoutMaximum    int      `config:"job_timeout_maximum_minutes"`
	TimeoutMinute     int      `config:"job_timeout_minute_seconds"`
	Bucket            string   `config:"bucket"`
	S3PathStyle       bool     `config:"s3_path_style"`
	ArtifactEndpoint  string   `config:"artifact_endpoint_url"`
	ArtifactExpiry    int      `config:"artifact_url_expiry_seconds"`
	ArtifactRetention int      `config:"artifact_retention_days"`
	ArtifactThreshold int64    `config:"artifact_multipart_threshold_bytes"`
	ArtifactPartSize  int64    `config:"artifact_part_size_bytes"`
	OIDCIssuer        string   `config:"oidc_issuer"`
	OIDCInsecure      bool     `config:"oidc_insecure_issuer"`
	WorkloadRole      string   `config:"workload_role_arn"`
	WorkloadURL       string   `config:"workload_credentials_url"`
	CacheBucket       string   `config:"cache_bucket"`
	CacheEndpoint     string   `config:"cache_endpoint_url"`
	CacheRegion       string   `config:"cache_region"`
	GitHubAppID       string   `config:"github_app_id"`
	GitHubAppKey      string   `config:"github_app_key_parameter"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "addr", Flag: "addr", Usage: "serve plain HTTP on this address instead of running as a Lambda function; for specs only"},
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "key_file", Usage: "the file-backed P-256 signing key, generated when missing; used when kms_keys is empty"},
	{Name: "kms_keys", Usage: "KMS key IDs or ARNs whose tokens verify, the signing key first"},
	{Name: "max_body", Default: fmt.Sprint(edge.DefaultMaxBody), Usage: "the largest decoded request body, in bytes"},
	{Name: "organization", Default: "thresh", Usage: "the organization slug token identity reports"},
	{Name: "ping_interval", Default: "10", Usage: "seconds between an agent's pings; positive"},
	{Name: "heartbeat_interval", Default: "60", Usage: "seconds between an agent's heartbeats; positive"},
	{Name: "job_status_interval", Default: "5", Usage: "seconds between an agent's job-state polls; positive"},
	{Name: "chunks_interval_seconds", Default: "1", Usage: "seconds between an agent's log chunk uploads; positive"},
	{Name: "chunks_max_size_bytes", Default: fmt.Sprint(job.ChunksMaxSizeBytes), Usage: "the largest log chunk an agent cuts, uncompressed, in bytes; positive and at most 4 MiB, which a chunk of incompressible output fits through API Gateway and Lambda in"},
	{Name: "log_max_size_bytes", Default: "1073741824", Usage: "the job log size past which the agent warns and the edge takes no more chunks, in bytes"},
	{Name: "job_timeout_default_minutes", Default: "0", Usage: "the timeout, in minutes, of a command step that neither it nor its pipeline sets; 0 for none"},
	{Name: "job_timeout_maximum_minutes", Default: "0", Usage: "the longest timeout, in minutes, any command step takes, whatever it or its pipeline sets; 0 for none, and at most the longest job timeout an environment's lifetime leaves room for"},
	{Name: "job_timeout_minute_seconds", Default: "60", Usage: "how many seconds one minute of a job's timeout lasts; positive, and 60 except on a development stack whose specs watch a job time out"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding large log chunks, artifacts and the build graphs too large for their items"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator needs"},
	{Name: "artifact_endpoint_url", Usage: "the S3 endpoint the artifact URLs it presigns name, when environments reach S3 at another address than the edge does"},
	{Name: "artifact_retention_days", Default: fmt.Sprint(defs.Artifacts.Days), Usage: "days after its creation that an artifact in the deployment's storage stays downloadable, the same days as the storage's lifecycle rule; at least 1"},
	{Name: "artifact_url_expiry_seconds", Default: fmt.Sprint(int(artifacts.MaxExpiry / time.Second)), Usage: "how long each presigned artifact URL lasts, in seconds; positive and at most an hour"},
	{Name: "artifact_multipart_threshold_bytes", Default: fmt.Sprint(int64(artifact.DefaultThreshold)), Usage: "the size above which an artifact is uploaded in parts, in bytes; from 5 MiB to 5 GiB"},
	{Name: "oidc_issuer", Usage: "the OIDC issuer, iss: the origin relying parties read /.well-known/openid-configuration from, such as https://ci.example.com; jobs get no OIDC tokens when it is empty"},
	{Name: "oidc_insecure_issuer", Default: "false", Usage: "let oidc_issuer be http and name a port, for a local stack only"},
	{Name: "workload_role_arn", Usage: "the job-runner role a queue with workload identity gives its jobs sessions of, narrowed to each job; with workload_credentials_url, or neither"},
	{Name: "workload_credentials_url", Usage: "the https URL of the edge's GET /env/credentials that jobs' AWS SDKs read, such as https://ci.example.com/env/credentials; with workload_role_arn, or neither"},
	{Name: "cache_bucket", Default: defs.Cache.Name, Usage: "the S3 bucket holding the cache's archives, which jobs on queues with workload identity reach"},
	{Name: "cache_endpoint_url", Usage: "the S3 endpoint jobs reach cache_bucket at, when not AWS's; the cache store URL then addresses it path-style"},
	{Name: "cache_region", Usage: "cache_bucket's region, named in the cache store URL; the function's own AWS_REGION when empty"},
	{Name: "artifact_part_size_bytes", Default: fmt.Sprint(int64(artifact.DefaultPartSize)), Usage: "the size each part of an artifact's upload is at least, in bytes; from 5 MiB to 2.5 GiB"},
	{Name: "github_app_id", Usage: "the GitHub App that mints a job's GITHUB_TOKEN, which reads its pipeline's repository on github.com; none mints nothing"},
	{Name: "github_app_key_parameter", Default: "/thresh/github/app-private-key", Usage: "the SSM parameter holding the GitHub App's private key, in PEM"},
}}

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		log.New("edge").Error(context.Background(), "edge stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := pflag.NewFlagSet("edge", pflag.ContinueOnError)
	if err := wsconfig.Bind(table, flags); err != nil {
		return err
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	s, _, err := wsconfig.Load[settings](table, flags, os.Getenv)
	if err != nil {
		return err
	}
	// The cache bucket is the deployment's, in the function's region.
	s.CacheRegion = cmp.Or(s.CacheRegion, os.Getenv("AWS_REGION"))
	if err := check(s); err != nil {
		return err
	}
	router, err := build(ctx, s)
	if err != nil {
		return err
	}
	if s.Addr == "" {
		lambda.Start(lambdahttp.HTTPAPI(router))
		return nil
	}
	srv := &http.Server{Addr: s.Addr, Handler: router, ReadHeaderTimeout: 10 * time.Second}
	return srv.ListenAndServe()
}

// check refuses settings the edge can't serve, before anything reaches
// the network.
func check(s settings) error {
	switch {
	case s.ChunksInterval <= 0:
		return fmt.Errorf("edge: chunks_interval_seconds must be positive, got %d", s.ChunksInterval)
	case s.LogMaxSize <= 0:
		return fmt.Errorf("edge: log_max_size_bytes must be positive, got %d", s.LogMaxSize)
	case s.TimeoutDefault < 0:
		return fmt.Errorf("edge: job_timeout_default_minutes must be 0 or more, got %d", s.TimeoutDefault)
	case s.TimeoutMinute <= 0:
		return fmt.Errorf("edge: job_timeout_minute_seconds must be positive, got %d", s.TimeoutMinute)
	case s.TimeoutMaximum < 0 || s.TimeoutMaximum > defs.MaxJobTimeout:
		return fmt.Errorf("edge: job_timeout_maximum_minutes must be from 0 to %d, got %d", defs.MaxJobTimeout, s.TimeoutMaximum)
	case s.ChunksMaxSize <= 0:
		return fmt.Errorf("edge: chunks_max_size_bytes must be positive, got %d", s.ChunksMaxSize)
	case s.ChunksMaxSize > maxChunk:
		// The agent would cut chunks the edge, or the gateway before it,
		// refuses with 413, and drop them.
		return fmt.Errorf("edge: chunks_max_size_bytes %d is over the largest chunk the edge takes through API Gateway, %d", s.ChunksMaxSize, maxChunk)
	case s.ArtifactRetention < 1:
		return fmt.Errorf("edge: artifact_retention_days must be at least 1, got %d", s.ArtifactRetention)
	case s.ArtifactExpiry <= 0 || time.Duration(s.ArtifactExpiry)*time.Second > artifacts.MaxExpiry:
		return fmt.Errorf("edge: artifact_url_expiry_seconds must be from 1 to %d, got %d", int(artifacts.MaxExpiry/time.Second), s.ArtifactExpiry)
	}
	if s.OIDCIssuer != "" {
		if err := oidc.CheckIssuer(s.OIDCIssuer, s.OIDCInsecure); err != nil {
			return fmt.Errorf("edge: oidc_issuer: %w", err)
		}
	}
	if err := artifact.CheckConfig(s.ArtifactThreshold, s.ArtifactPartSize); err != nil {
		return fmt.Errorf("edge: %w", err)
	}
	return checkWorkload(s)
}

// checkWorkload refuses half a workload-identity configuration, a role
// that isn't one, a credential URL the AWS SDKs won't read, which take an
// http URL only on a loopback or container address, and no cache region.
func checkWorkload(s settings) error {
	if (s.WorkloadRole == "") != (s.WorkloadURL == "") {
		return errors.New("edge: workload_role_arn and workload_credentials_url go together")
	}
	if s.WorkloadRole == "" {
		return nil
	}
	if err := (workload.Config{RoleARN: s.WorkloadRole, Bucket: s.Bucket, CacheBucket: s.CacheBucket}).Validate(); err != nil {
		return fmt.Errorf("edge: %w", err)
	}
	if s.CacheRegion == "" {
		// The agent would take us-east-1 for a cache store URL naming no
		// region, wherever the bucket is.
		return errors.New("edge: workload identity needs cache_region, or AWS_REGION, for the cache store URL")
	}
	u, err := url.Parse(s.WorkloadURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Path != edgeworkload.Path || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("edge: workload_credentials_url must be an https URL whose path is %s, with no user, query or fragment, not %q", edgeworkload.Path, s.WorkloadURL)
	}
	return nil
}

// checkHeartbeat refuses a heartbeat interval the heartbeat-loss deadline
// doesn't leave room for: each heartbeat arms the deadline again, so one
// that comes less often than twice per loss window would lose healthy
// environments' jobs whenever a heartbeat is late
// (docs/adr/0003-events-and-deadlines.md).
func checkHeartbeat(s settings, after map[state.TimerKind]time.Duration) error {
	loss, armed := after[state.HeartbeatLossTimer]
	if s.Heartbeat <= 0 {
		return fmt.Errorf("edge: heartbeat_interval must be positive, got %d", s.Heartbeat)
	}
	if armed && 2*time.Duration(s.Heartbeat)*time.Second > loss {
		return fmt.Errorf("edge: heartbeat_interval %ds is over half the heartbeat-loss deadline, %s; lower it or raise %s", s.Heartbeat, loss, config.DeadlineVar(state.HeartbeatLossTimer))
	}
	return nil
}

// build wires the credential, job and log services to the store, the
// bucket and the key port.
func build(ctx context.Context, s settings) (*edge.Router, error) {
	after, err := config.Deadlines(nil)
	if err != nil {
		return nil, err
	}
	if err := checkHeartbeat(s, after); err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: store.Deadlines{After: after}})
	if err != nil {
		return nil, err
	}
	signing, signingKey, err := kms.Signing(ctx, s.KMSKeys, s.KeyFile)
	if errors.Is(err, kms.ErrNoSigningKey) {
		return nil, errors.New("edge: set THRESH_KMS_KEYS or THRESH_KEY_FILE")
	}
	if err != nil {
		return nil, err
	}
	svc := &creds.Service{Records: items.Credentials{Table: t}, Keys: signing, SigningKey: signingKey}
	rt := edge.New(edge.Options{Credentials: svc, MaxBody: s.MaxBody})
	err = lifecycle.Register(rt, lifecycle.Options{
		Agents:       &agent.Service{Store: items.Agents{Table: t}, Tokens: svc},
		Intervals:    lifecycle.Intervals{Ping: s.PingInterval, Heartbeat: s.Heartbeat, JobStatus: s.JobStatus},
		Organization: s.Organization,
	})
	if err != nil {
		return nil, err
	}
	jobs.Register(rt, jobs.Options{Jobs: &job.Service{
		Store:  items.Jobs{Table: t},
		Tokens: svc,
		Minute: time.Duration(s.TimeoutMinute) * time.Second,
		Org: job.Org{
			Slug: s.Organization, ChunksMaxSizeBytes: uint64(s.ChunksMaxSize),
			ChunksIntervalSeconds: s.ChunksInterval, LogMaxSizeBytes: uint64(s.LogMaxSize),
			Timeouts:       job.Timeouts{DefaultMinutes: s.TimeoutDefault, MaximumMinutes: s.TimeoutMaximum},
			CredentialsURL: s.WorkloadURL,
			CacheStore:     job.CacheStore{Bucket: s.CacheBucket, Endpoint: s.CacheEndpoint, Region: s.CacheRegion},
		},
	}})
	if s.WorkloadRole != "" {
		roles, err := adapterworkload.Open(ctx)
		if err != nil {
			return nil, err
		}
		edgeworkload.Register(rt, edgeworkload.Options{
			Jobs:   items.WorkloadJobs{Table: t},
			Issuer: &workload.Issuer{STS: roles, Config: workload.Config{RoleARN: s.WorkloadRole, Bucket: s.Bucket, CacheBucket: s.CacheBucket}},
		})
	}
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, defs.LogChunks.Tagging())
	if err != nil {
		return nil, err
	}
	edgelogs.Register(rt, edgelogs.Options{Logs: &logs.Service{
		Store:         items.Logs{Table: t},
		Blobs:         bucket,
		MaxJobRuntime: defs.MaxJobRuntime * time.Hour,
		MaxLogSize:    uint64(s.LogMaxSize),
		MaxChunkSize:  logs.DefaultMaxChunkSize,
	}})
	storage, err := artifacts.Open(ctx, s.Bucket, s.S3PathStyle, s.ArtifactEndpoint, time.Duration(s.ArtifactExpiry)*time.Second)
	if err != nil {
		return nil, err
	}
	edgeartifacts.Register(rt, edgeartifacts.Options{Artifacts: &artifact.Service{
		Store:     items.Artifacts{Table: t},
		Storage:   storage,
		Threshold: s.ArtifactThreshold,
		PartSize:  s.ArtifactPartSize,
		Retention: time.Duration(s.ArtifactRetention) * 24 * time.Hour,
	}})
	edgecache.Register(rt, edgecache.Options{Cache: &cache.Service{Store: items.Caches{Table: t}, Retention: cache.DefaultRetention}})
	edgemetadata.Register(rt, edgemetadata.Options{MetaData: &metadata.Service{Store: items.MetaDataStore{Table: t}}})
	edgeannotations.Register(rt, edgeannotations.Options{Annotations: &annotation.Service{Store: items.Annotations{Table: t}}})
	edgepipelines.Register(rt, edgepipelines.Options{Uploads: &domainbuild.Uploads{Store: items.Uploads{Table: t, Blobs: bucket}}})
	edgesteps.Register(rt, edgesteps.Options{
		Steps:    &step.Service{Store: items.Steps{Table: t, Blobs: bucket}, Receipts: store.Receipts{Table: t}},
		Canceler: &cancel.Service{Store: items.Builds{Table: t, Blobs: bucket}},
	})
	values, err := secrets.Open(ctx)
	if err != nil {
		return nil, err
	}
	secrets := &secret.Service{Values: values, Jobs: items.Secrets{Table: t}}
	if s.GitHubAppID != "" {
		// Without its key the edge mints no GITHUB_TOKEN, and serves the
		// rest.
		if app, err := github.Load(ctx, s.GitHubAppID, s.GitHubAppKey, values.Get); err != nil {
			log.New("edge").Error(ctx, "edge: minting GITHUB_TOKEN is off", "error", err.Error())
		} else {
			secrets.RepoTokens = app
		}
	}
	edgesecrets.Register(rt, edgesecrets.Options{Secrets: secrets})
	if s.OIDCIssuer != "" {
		edgeoidc.Register(rt, edgeoidc.Options{Issuer: &oidc.Issuer{
			URL: s.OIDCIssuer, Org: s.Organization, Keys: signing, SigningKey: signingKey, Jobs: items.OIDC{Table: t},
		}})
	}
	return rt, nil
}
