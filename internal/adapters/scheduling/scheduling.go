// Package scheduling sends "schedule queue Q" to the scheduling FIFO queue
// (docs/adr/0003-events-and-deadlines.md, "Scheduling serialization").
package scheduling

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/scheduler"
)

// API is what Queue calls of the SQS client.
type API interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Queue sends each pass to the FIFO queue at URL. It is a
// scheduler.Enqueuer.
type Queue struct {
	API API
	URL string
}

var _ scheduler.Enqueuer = Queue{}

// Open returns the queue at url, with the AWS configuration the
// environment gives.
func Open(ctx context.Context, url string) (Queue, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Queue{}, fmt.Errorf("scheduling: AWS configuration: %w", err)
	}
	return Queue{API: sqs.NewFromConfig(cfg), URL: url}, nil
}

// Enqueue sends "schedule queue" for queue, in queue's message group,
// deduplicated by dedup.
func (q Queue) Enqueue(ctx context.Context, queue, dedup string) error {
	_, err := q.API.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(q.URL), MessageBody: aws.String(scheduler.Encode(queue)),
		MessageGroupId: aws.String(queue), MessageDeduplicationId: aws.String(dedup),
	})
	if err != nil {
		return fmt.Errorf("scheduling: enqueue %s: %w", queue, err)
	}
	return nil
}
