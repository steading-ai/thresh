// Package compaction sends log compactions to their SQS queue
// (docs/adr/0008-log-storage.md "Compaction").
package compaction

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/domain/logs"
)

// API is what Queue calls of the SQS client.
type API interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Queue sends each compaction to the queue at URL, delayed by Delay, at
// most SQS's 15 minutes.
type Queue struct {
	API   API
	URL   string
	Delay time.Duration
}

// Enqueue asks for jobID's log to be compacted after the delay.
func (q Queue) Enqueue(ctx context.Context, jobID string) error {
	body, err := json.Marshal(logs.Compaction{JobID: jobID})
	if err != nil {
		return err
	}
	_, err = q.API.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(q.URL), MessageBody: aws.String(string(body)), DelaySeconds: int32(q.Delay / time.Second),
	})
	if err != nil {
		return fmt.Errorf("compaction: enqueue %s: %w", jobID, err)
	}
	return nil
}
