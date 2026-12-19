// Package eventlog sends build and job changes to the events FIFO queue,
// whose consumer is each pipeline's one event-log writer
// (docs/adr/0003-events-and-deadlines.md, "Event history").
package eventlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/domain/event"
)

// API is what Queue calls of the SQS client.
type API interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Queue sends each event to the FIFO queue at URL, in its pipeline's
// message group. It is an event.Publisher.
type Queue struct {
	API API
	URL string
}

var _ event.Publisher = Queue{}

// Open returns the queue at url, with the AWS configuration the
// environment gives.
func Open(ctx context.Context, url string) (Queue, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Queue{}, fmt.Errorf("eventlog: AWS configuration: %w", err)
	}
	return Queue{API: sqs.NewFromConfig(cfg), URL: url}, nil
}

// Publish sends e in its pipeline's message group, deduplicated by the
// change it records, so a stream record delivered twice within the
// queue's deduplication interval is sent once.
func (q Queue) Publish(ctx context.Context, e event.Event) error {
	body, err := event.Marshal(e)
	if err != nil {
		return fmt.Errorf("eventlog: %s: %w", e.Key(), err)
	}
	sum := sha256.Sum256([]byte(e.Key()))
	_, err = q.API.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(q.URL), MessageBody: aws.String(string(body)),
		MessageGroupId: aws.String(e.PipelineID), MessageDeduplicationId: aws.String(hex.EncodeToString(sum[:])),
	})
	if err != nil {
		return fmt.Errorf("eventlog: publish %s of %s: %w", e.Key(), e.PipelineID, err)
	}
	return nil
}
