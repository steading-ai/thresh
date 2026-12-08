// Command compactor is the Lambda consuming the log compaction queue,
// thresh-log-compaction (docs/adr/0008-log-storage.md "Compaction"): it
// writes each ended job's log to one object with its offset table, and
// records the log as compacted.
package main

import (
	"context"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/meter"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// settings is the compactor's configuration.
type settings struct {
	Table            string `config:"table"`
	DynamoDBEndpoint string `config:"dynamodb_endpoint"`
	Bucket           string `config:"bucket"`
	S3PathStyle      bool   `config:"s3_path_style"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding logs"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator needs"},
}}

// claimFor is how long a compaction's claim on a log lasts: past the
// function's timeout, so a claim outlives the invocation holding it.
const claimFor = defs.CompactorTimeout*time.Second + time.Minute

func main() {
	ctx := context.Background()
	lg := log.New("compactor")
	svc, err := wire(ctx, os.Args[1:], os.Getenv)
	if err != nil {
		lg.Error(ctx, "compactor stopped", "error", err.Error())
		os.Exit(1)
	}
	lambda.Start(meter.Invocation(lg.Info, "compactor", handlers.Compact(svc, lg)))
}

// wire reads the settings and wires the log service to the store and the
// bucket.
func wire(ctx context.Context, args []string, getenv func(string) string) (*logs.Service, error) {
	flags := pflag.NewFlagSet("compactor", pflag.ContinueOnError)
	if err := wsconfig.Bind(table, flags); err != nil {
		return nil, err
	}
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	s, _, err := wsconfig.Load[settings](table, flags, getenv)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint})
	if err != nil {
		return nil, err
	}
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, defs.LogChunks.Tagging())
	if err != nil {
		return nil, err
	}
	return &logs.Service{
		Store:         items.Logs{Table: t},
		Blobs:         bucket,
		MaxJobRuntime: defs.MaxJobRuntime * time.Hour,
		ClaimFor:      claimFor,
	}, nil
}
