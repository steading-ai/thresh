// Command reactor is the Lambda consuming the table's DynamoDB stream
// (docs/adr/0003-events-and-deadlines.md "Reactor"). No domain handler is
// registered yet, so every record decodes and is acknowledged.
package main

import (
	"log/slog"
	"os"

	"github.com/aws/aws-lambda-go/lambda"

	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/store/items"
)

func main() {
	r := &reactor.Reactor{
		Codec:    items.StreamCodec{},
		Registry: &reactor.Registry{},
		Log:      slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	lambda.Start(r.Handle)
}
