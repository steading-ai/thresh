// Command api is the Lambda serving the native API
// (docs/adr/0006-ingress-and-native-api.md): every procedure, behind
// native API token authentication, and the development submission route
// under /dev/v1/ when configuration enables it. THRESH_ENTRY picks the
// event it serves: the HTTP API's, the REST API's stream mapping, which
// carries the server-streaming procedures, or by default whichever it is
// invoked with, so one function serves both. With --addr it serves the
// stream mapping's handler over plain HTTP instead, for specs.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/cmd/api/apiserver"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv); err != nil {
		log.New("api").Error(context.Background(), "api stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	s, err := apiserver.Load(args, getenv)
	if err != nil {
		return err
	}
	buffered, streamed, err := apiserver.Handlers(ctx, s)
	if err != nil {
		return err
	}
	switch {
	case s.Addr != "":
		srv := &http.Server{Addr: s.Addr, Handler: streamed, ReadHeaderTimeout: 10 * time.Second}
		return srv.ListenAndServe()
	case s.Entry == "stream":
		lambda.Start(lambdahttp.RESTStream(streamed))
	case s.Entry == "http":
		lambda.Start(lambdahttp.HTTPAPI(buffered))
	default:
		lambda.Start(lambdahttp.Any(buffered, streamed))
	}
	return nil
}
