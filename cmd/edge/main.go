// Command edge is the Lambda serving the agent API under /v3
// (docs/adr/0006-ingress-and-native-api.md). With --addr it serves the
// same router over plain HTTP instead, for specs.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/jobs"
	"github.com/steading-ai/thresh/internal/edge/lifecycle"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// settings is the edge's configuration.
type settings struct {
	Addr             string   `config:"addr"`
	Table            string   `config:"table"`
	DynamoDBEndpoint string   `config:"dynamodb_endpoint"`
	KeyFile          string   `config:"key_file"`
	KMSKeys          []string `config:"kms_keys"`
	MaxBody          int64    `config:"max_body"`
	Organization     string   `config:"organization"`
	PingInterval     int      `config:"ping_interval"`
	Heartbeat        int      `config:"heartbeat_interval"`
	JobStatus        int      `config:"job_status_interval"`
	ChunksInterval   int      `config:"chunks_interval_seconds"`
	LogMaxSize       int64    `config:"log_max_size_bytes"`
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
	{Name: "log_max_size_bytes", Default: "1073741824", Usage: "the job log size past which the agent warns, in bytes"},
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

// build wires the credential service to the store and the key port.
func build(ctx context.Context, s settings) (*edge.Router, error) {
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint})
	if err != nil {
		return nil, err
	}
	svc := &creds.Service{Records: items.Credentials{Table: t}}
	switch {
	case len(s.KMSKeys) > 0:
		port, err := kms.Open(ctx, s.KMSKeys...)
		if err != nil {
			return nil, err
		}
		svc.Keys, svc.SigningKey = port, s.KMSKeys[0]
	case s.KeyFile != "":
		local, err := keys.OpenLocal(s.KeyFile)
		if err != nil {
			return nil, err
		}
		svc.Keys, svc.SigningKey = local, local.ID()
	default:
		return nil, errors.New("edge: set THRESH_KMS_KEYS or THRESH_KEY_FILE")
	}
	rt := edge.New(edge.Options{Credentials: svc, MaxBody: s.MaxBody})
	err = lifecycle.Register(rt, lifecycle.Options{
		Agents:       &agent.Service{Store: items.Agents{Table: t}, Tokens: svc},
		Intervals:    lifecycle.Intervals{Ping: s.PingInterval, Heartbeat: s.Heartbeat, JobStatus: s.JobStatus},
		Organization: s.Organization,
	})
	if err != nil {
		return nil, err
	}
	if s.ChunksInterval <= 0 {
		return nil, fmt.Errorf("edge: chunks_interval_seconds must be positive, got %d", s.ChunksInterval)
	}
	if s.LogMaxSize <= 0 {
		return nil, fmt.Errorf("edge: log_max_size_bytes must be positive, got %d", s.LogMaxSize)
	}
	jobs.Register(rt, jobs.Options{Jobs: &job.Service{
		Store:  items.Jobs{Table: t},
		Tokens: svc,
		Org: job.Org{
			Slug: s.Organization, ChunksMaxSizeBytes: job.ChunksMaxSizeBytes,
			ChunksIntervalSeconds: s.ChunksInterval, LogMaxSizeBytes: uint64(s.LogMaxSize),
		},
	}})
	return rt, nil
}
