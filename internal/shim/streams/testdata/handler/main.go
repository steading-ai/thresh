// Command handler is the Lambda the streams shim's specs invoke under the
// Runtime Interface Emulator. Each record's new image may carry a
// "behaviour" attribute:
//
//   - "fail-once": the first batch holding the record reports it as a
//     batch item failure; later batches succeed;
//   - "error": every batch holding the record fails with a function error;
//   - "empty-id": the batch reports a failure with an empty item
//     identifier.
//
// Every other record succeeds. The handler keeps what it has failed in
// memory, so a spec that relies on "fail-once" runs one replica.
package main

import (
	"context"
	"errors"
	"sync"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
)

var (
	mu     sync.Mutex
	failed = map[string]bool{}
)

func handle(_ context.Context, e events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	mu.Lock()
	defer mu.Unlock()
	var resp events.DynamoDBEventResponse
	for _, r := range e.Records {
		seq := r.Change.SequenceNumber
		switch r.Change.NewImage["behaviour"].String() {
		case "error":
			return resp, errors.New("handler: record " + seq + " always fails")
		case "empty-id":
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.DynamoDBBatchItemFailure{ItemIdentifier: ""})
			return resp, nil
		case "fail-once":
			if !failed[seq] {
				failed[seq] = true
				resp.BatchItemFailures = append(resp.BatchItemFailures, events.DynamoDBBatchItemFailure{ItemIdentifier: seq})
				return resp, nil
			}
		}
	}
	return resp, nil
}

func main() { lambda.Start(handle) }
