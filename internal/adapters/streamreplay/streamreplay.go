// Package streamreplay replays the stream batches the reactor's
// event-source mapping gave up on. The mapping sends each such batch's
// shard and sequence-number range, not its records, to the stream-recovery
// queue (https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html);
// a replay reads those records back from the stream and invokes the
// reactor with them, as the mapping would have. The reactor's handlers
// are idempotent (R20), so a record handled before is handled again
// harmlessly.
//
// The streams shim (internal/shim/streams) is the repository's model of the
// event-source mapping: the failure record it sends, the event it builds
// from a batch and the filter it applies. A replay uses that model rather
// than a second copy, so it gives the reactor what the mapping would; a
// replay against a local stack also invokes the reactor through the
// shim's emulator pool.
package streamreplay

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

// Queue is what a replay calls of the SQS client.
type Queue interface {
	GetQueueUrl(ctx context.Context, in *sqs.GetQueueUrlInput, opts ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// Stream is what a replay calls of the DynamoDB Streams client.
type Stream interface {
	GetShardIterator(ctx context.Context, in *dynamodbstreams.GetShardIteratorInput, opts ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error)
	GetRecords(ctx context.Context, in *dynamodbstreams.GetRecordsInput, opts ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error)
}

// Replayer replays the batches in one recovery queue through one
// function.
type Replayer struct {
	Queue  Queue
	Stream Stream
	// Invoker invokes the reactor with one event; a function error is a
	// response streams.FunctionError recognizes, not an error.
	Invoker streams.Invoker
	// QueueName is the recovery queue's name, such as
	// thresh-prod-stream-recovery.
	QueueName string
	// Mapping is the event-source mapping whose batches these are: its
	// filter decides which of a range's records the reactor is given.
	Mapping defs.EventSourceMapping
	// DryRun reads each batch's records and invokes nothing, leaving
	// every message in the queue.
	DryRun bool
	// EmptyPause is how long a read of an open shard waits after an empty
	// page; zero means emptyPause.
	EmptyPause time.Duration
}

// Outcome is what became of one message.
type Outcome struct {
	MessageID string
	Shard     string
	Start     string
	End       string
	// Records is how many of the range's records the mapping's filter
	// passes, which the replay gives the reactor.
	Records int
	// Replayed is whether the reactor handled them and the message was
	// deleted. A message that wasn't is left in the queue, with Reason
	// saying why.
	Replayed bool
	Reason   string
}

// DryRunReason is the Reason of a message a dry run read whole and left.
const DryRunReason = "dry run"

// receiveWait is how long a receive waits for a message before the queue
// counts as drained.
const receiveWait = 2

// hold is how long a received message stays hidden while it is replayed,
// longer than reading its batch and one invocation take; a message left
// in the queue is made visible again when the run ends, or after hold
// when the run is killed.
const hold = int32((invokeTimeout + 5*time.Minute) / time.Second)

// Open returns a Replayer for queueName and the function named function,
// with the AWS configuration the environment gives.
func Open(ctx context.Context, queueName, function string) (*Replayer, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("streamreplay: AWS configuration: %w", err)
	}
	return &Replayer{
		Queue: sqs.NewFromConfig(cfg), Stream: dynamodbstreams.NewFromConfig(cfg),
		Invoker:   lambdaInvoker{api: lambda.NewFromConfig(cfg), function: function},
		QueueName: queueName, Mapping: defs.ReactorStream,
	}, nil
}

// Run replays every message the queue holds, one at a time, in the order
// SQS gives them, and returns what became of each. A message whose batch can't be
// read whole, or that the reactor doesn't handle whole, stays in the
// queue, visible again once Run returns. Run fails only when it can't
// reach the queue.
func (r *Replayer) Run(ctx context.Context) ([]Outcome, error) {
	q, err := r.Queue.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(r.QueueName)})
	if err != nil {
		return nil, fmt.Errorf("streamreplay: queue %s: %w", r.QueueName, err)
	}
	url := aws.ToString(q.QueueUrl)
	var out []Outcome
	var kept []string
	defer func() {
		// Make every message left behind visible again at once.
		for _, h := range kept {
			_, _ = r.Queue.ChangeMessageVisibility(context.WithoutCancel(ctx), &sqs.ChangeMessageVisibilityInput{
				QueueUrl: aws.String(url), ReceiptHandle: aws.String(h), VisibilityTimeout: 0,
			})
		}
	}()
	for {
		got, err := r.Queue.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(url), MaxNumberOfMessages: 1, WaitTimeSeconds: receiveWait, VisibilityTimeout: hold,
		})
		if err != nil {
			return out, fmt.Errorf("streamreplay: receive from %s: %w", r.QueueName, err)
		}
		if len(got.Messages) == 0 {
			return out, nil
		}
		for _, m := range got.Messages {
			o := r.replay(ctx, aws.ToString(m.Body))
			o.MessageID = aws.ToString(m.MessageId)
			if o.Replayed {
				if _, err := r.Queue.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle}); err != nil {
					o.Replayed, o.Reason = false, fmt.Sprintf("handled, but the message wasn't deleted: %v", err)
				}
			}
			if !o.Replayed {
				kept = append(kept, aws.ToString(m.ReceiptHandle))
			}
			out = append(out, o)
		}
	}
}

// replay replays one message's batch.
func (r *Replayer) replay(ctx context.Context, body string) Outcome {
	var f streams.OnFailure
	if err := json.Unmarshal([]byte(body), &f); err != nil || f.DDBStreamBatchInfo.ShardID == "" {
		return Outcome{Reason: "not a stream batch's failure record"}
	}
	info := f.DDBStreamBatchInfo
	o := Outcome{Shard: info.ShardID, Start: info.StartSequenceNumber, End: info.EndSequenceNumber}
	records, err := r.records(ctx, info)
	if err != nil {
		o.Reason = err.Error()
		return o
	}
	var passed []types.Record
	for _, rec := range records {
		if streams.Passes(r.Mapping.FilterSortKeys, r.Mapping.FilterPartitionKeys, "pk", rec) {
			passed = append(passed, rec)
		}
	}
	o.Records = len(passed)
	if r.DryRun {
		o.Reason = DryRunReason
		return o
	}
	if len(passed) > 0 {
		if err := r.invoke(ctx, info.StreamArn, passed); err != nil {
			o.Reason = err.Error()
			return o
		}
	}
	o.Replayed = true
	return o
}

// ErrRetention marks a batch whose records the stream no longer holds: a
// stream keeps a record 24 hours
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html).
var ErrRetention = errors.New("the stream no longer holds the batch's records")

// emptyPages bounds how many empty pages in a row a read of an open shard
// takes before giving up on reaching the batch's last record, with
// emptyPause between them unless the Replayer says otherwise.
const (
	emptyPages = 10
	emptyPause = 250 * time.Millisecond
)

// records reads the batch's records, from its first sequence number to
// its last, both included.
func (r *Replayer) records(ctx context.Context, info streams.DDBStreamBatchInfo) ([]types.Record, error) {
	start, ok1 := new(big.Int).SetString(info.StartSequenceNumber, 10)
	end, ok2 := new(big.Int).SetString(info.EndSequenceNumber, 10)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("sequence numbers %q to %q aren't numbers", info.StartSequenceNumber, info.EndSequenceNumber)
	}
	it, err := r.Stream.GetShardIterator(ctx, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: aws.String(info.StreamArn), ShardId: aws.String(info.ShardID),
		ShardIteratorType: types.ShardIteratorTypeAtSequenceNumber, SequenceNumber: aws.String(info.StartSequenceNumber),
	})
	if gone(err) {
		return nil, fmt.Errorf("%w: %v", ErrRetention, err)
	}
	if err != nil {
		return nil, fmt.Errorf("shard %s: %w", info.ShardID, err)
	}
	var out []types.Record
	iter, empty := it.ShardIterator, 0
	for iter != nil {
		page, err := r.Stream.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{ShardIterator: iter})
		if gone(err) {
			return nil, fmt.Errorf("%w: %v", ErrRetention, err)
		}
		if err != nil {
			return nil, fmt.Errorf("shard %s: %w", info.ShardID, err)
		}
		if len(page.Records) == 0 {
			if empty++; empty >= emptyPages {
				break
			}
			select {
			case <-time.After(cmp.Or(r.EmptyPause, emptyPause)):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		} else {
			empty = 0
		}
		for _, rec := range page.Records {
			n, ok := new(big.Int).SetString(sequence(rec), 10)
			if !ok {
				return nil, fmt.Errorf("record %s has no sequence number", aws.ToString(rec.EventID))
			}
			if n.Cmp(end) > 0 {
				return whole(out, start, end)
			}
			out = append(out, rec)
		}
		iter = page.NextShardIterator
	}
	return whole(out, start, end)
}

// whole returns records when they run from start to end, and otherwise
// says which end is missing: the first is missing once the stream has
// trimmed it.
func whole(records []types.Record, start, end *big.Int) ([]types.Record, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("%w: no record from %s to %s", ErrRetention, start, end)
	}
	first, _ := new(big.Int).SetString(sequence(records[0]), 10)
	last, _ := new(big.Int).SetString(sequence(records[len(records)-1]), 10)
	if first.Cmp(start) != 0 {
		return nil, fmt.Errorf("%w: the batch starts at %s, and the stream at %s", ErrRetention, start, first)
	}
	if last.Cmp(end) != 0 {
		return nil, fmt.Errorf("read to %s, short of the batch's last record %s", last, end)
	}
	return records, nil
}

func sequence(r types.Record) string {
	if r.Dynamodb == nil {
		return ""
	}
	return aws.ToString(r.Dynamodb.SequenceNumber)
}

// gone reports whether err says the stream no longer holds the records
// asked for: trimmed past its retention, or a shard it has removed, which
// a wrong stream ARN also gives.
func gone(err error) bool {
	var trimmed *types.TrimmedDataAccessException
	var missing *types.ResourceNotFoundException
	return errors.As(err, &trimmed) || errors.As(err, &missing)
}

// invoke gives the reactor records in one event and fails unless it
// handled them all.
func (r *Replayer) invoke(ctx context.Context, streamArn string, records []types.Record) error {
	e, err := streams.Event(streamArn, records)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(e)
	if err != nil {
		return err
	}
	resp, err := r.Invoker.Invoke(ctx, payload)
	if err != nil {
		return fmt.Errorf("invoking the reactor: %w", err)
	}
	if streams.FunctionError(resp) {
		return fmt.Errorf("the reactor failed: %s", resp)
	}
	var partial events.DynamoDBEventResponse
	if json.Unmarshal(resp, &partial) == nil && len(partial.BatchItemFailures) > 0 {
		return fmt.Errorf("the reactor failed %d of the batch's records, from %s", len(partial.BatchItemFailures), partial.BatchItemFailures[0].ItemIdentifier)
	}
	return nil
}

// lambdaInvoker invokes a Lambda function and returns its payload, which
// for a function error is the error's JSON, as streams.FunctionError
// reads it.
type lambdaInvoker struct {
	api interface {
		Invoke(ctx context.Context, in *lambda.InvokeInput, opts ...func(*lambda.Options)) (*lambda.InvokeOutput, error)
	}
	function string
}

// invokeTimeout bounds one invocation: the reactor's own timeout is the
// longest it runs.
const invokeTimeout = 15 * time.Minute

func (l lambdaInvoker) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, invokeTimeout)
	defer cancel()
	out, err := l.api.Invoke(ctx, &lambda.InvokeInput{FunctionName: aws.String(l.function), Payload: payload})
	if err != nil {
		return nil, err
	}
	if out.FunctionError != nil && !streams.FunctionError(out.Payload) {
		return nil, fmt.Errorf("function error %s: %s", aws.ToString(out.FunctionError), out.Payload)
	}
	return out.Payload, nil
}
