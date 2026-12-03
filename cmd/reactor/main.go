// Command reactor is the Lambda consuming the table's DynamoDB stream
// (docs/adr/0003-events-and-deadlines.md "Reactor"). No record maps to a
// domain event yet, so it acknowledges every batch.
package main

import (
	"context"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
)

func handle(context.Context, events.DynamoDBEvent) (events.DynamoDBEventResponse, error) {
	return events.DynamoDBEventResponse{}, nil
}

func main() { lambda.Start(handle) }
