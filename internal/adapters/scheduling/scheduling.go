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
// scheduler.Enqueuer and a scheduler.Retrier.
type Queue struct {
	API API
	URL string
}

var (
	_ scheduler.Enqueuer = Queue{}
	_ scheduler.Retrier  = Queue{}
)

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
	return q.Retry(ctx, scheduler.Message{QueueID: queue}, dedup)
}

// Retry sends m in its queue's message group, deduplicated by dedup.
func (q Queue) Retry(ctx context.Context, m scheduler.Message, dedup string) error {
	_, err := q.API.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(q.URL), MessageBody: aws.String(m.Encode()),
		MessageGroupId: aws.String(m.QueueID), MessageDeduplicationId: aws.String(dedup),
	})
	if err != nil {
		return fmt.Errorf("scheduling: enqueue %s: %w", m.QueueID, err)
	}
	return nil
}
