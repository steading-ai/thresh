// Command api is the Lambda serving the native API
// (docs/adr/0006-ingress-and-native-api.md): every procedure, behind
// native API token authentication, and the development submission route
// under /dev/v1/ when configuration enables it. With --addr it serves the
// same handler over plain HTTP instead, for specs.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"connectrpc.com/connect/v2/connecthttp"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// settings is the function's configuration.
type settings struct {
	Addr             string `config:"addr"`
	Env              string `config:"env"`
	DevRoutes        bool   `config:"dev_routes"`
	DevToken         string `config:"dev_token"`
	Table            string `config:"table"`
	DynamoDBEndpoint string `config:"dynamodb_endpoint"`
	Bucket           string `config:"bucket"`
	S3PathStyle      bool   `config:"s3_path_style"`
}

var table = wsconfig.Table{Prefix: "THRESH", Keys: []wsconfig.Key{
	{Name: "addr", Flag: "addr", Usage: "serve plain HTTP on this address instead of running as a Lambda function; for specs only"},
	{Name: "env", Default: "local", Usage: "where the function runs: local, or aws in a deployment"},
	{Name: "dev_routes", Default: "false", Usage: "serve the development submission route under /dev/v1/; never in a deployment"},
	{Name: "dev_token", Usage: "the token the development route requires; required with dev_routes"},
	{Name: "table", Default: "thresh", Usage: "the DynamoDB table"},
	{Name: "dynamodb_endpoint", Usage: "the DynamoDB endpoint, when not AWS's"},
	{Name: "bucket", Default: defs.Store.Name, Usage: "the S3 bucket holding job logs"},
	{Name: "s3_path_style", Default: "false", Usage: "address the bucket by path, as an S3 emulator needs"},
}}

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv); err != nil {
		log.New("api").Error(context.Background(), "api stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	s, err := load(args, getenv)
	if err != nil {
		return err
	}
	h, err := wire(ctx, s)
	if err != nil {
		return err
	}
	if s.Addr == "" {
		lambda.Start(lambdahttp.HTTPAPI(h))
		return nil
	}
	srv := &http.Server{Addr: s.Addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	return srv.ListenAndServe()
}

// load reads and checks the settings before anything reaches the network,
// so a misconfigured function stops at once.
func load(args []string, getenv func(string) string) (settings, error) {
	flags := pflag.NewFlagSet("api", pflag.ContinueOnError)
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
	return s, check(s)
}

func check(s settings) error {
	switch {
	case s.Env != "local" && s.Env != "aws":
		return errors.New("api: THRESH_ENV must be local or aws")
	case s.DevRoutes && s.Env == "aws":
		return errors.New("api: THRESH_DEV_ROUTES is for development and is refused where THRESH_ENV is aws")
	case s.DevRoutes && s.DevToken == "":
		return errors.New("api: THRESH_DEV_ROUTES needs THRESH_DEV_TOKEN")
	}
	return nil
}

// wire builds the function's handler: the native API, the development
// route when enabled, and 404 for every other request.
func wire(ctx context.Context, s settings) (http.Handler, error) {
	after, err := config.Deadlines(nil)
	if err != nil {
		return nil, err
	}
	t, err := store.Open(ctx, store.Options{Table: s.Table, Endpoint: s.DynamoDBEndpoint, Deadlines: store.Deadlines{After: after}})
	if err != nil {
		return nil, err
	}
	newID := func() string { return ids.ULID(time.Now()) }
	mux := http.NewServeMux()
	mux.Handle("/", http.NotFoundHandler())
	connecthttp.Mount(mux, api.NewServer(api.Options{
		Tokens:   &apitoken.Service{Store: items.APITokens{Table: t}, NewID: newID},
		Receipts: items.Receipts{Table: t},
		Logger:   log.New("api"),
	}))
	if !s.DevRoutes {
		return mux, nil
	}
	bucket, err := blobs.Open(ctx, s.Bucket, s.S3PathStyle, defs.LogChunks.Tagging())
	if err != nil {
		return nil, err
	}
	dev := &devroute.Handler{
		Token:     s.DevToken,
		Submitter: &build.Submitter{Store: items.Submissions{Table: t}, NewID: newID},
		Builds:    items.Builds{Table: t},
		Logs:      &logs.Service{Store: items.Logs{Table: t}, Blobs: bucket, MaxJobRuntime: defs.MaxJobRuntime * time.Hour},
		Canceler:  &cancel.Service{Store: items.Builds{Table: t}},
		Unblocker: &build.Unblocker{Store: items.Builds{Table: t}},
	}
	mux.Handle(devroute.Prefix, dev.Routes())
	return mux, nil
}
