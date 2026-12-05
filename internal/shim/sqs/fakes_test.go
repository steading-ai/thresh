package sqs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// queue is an in-memory SQS queue. A received message is in flight until
// it is deleted, or until expire returns every in-flight message to the
// queue, as its visibility timeout passing would.
type queue struct {
	mu       sync.Mutex
	name     string
	visible  []types.Message
	inFlight []types.Message
	// receipts counts the receives, so each gets a new receipt handle.
	receipts int
	// received counts each message's deliveries by ID.
	received map[string]int
	// deleteErr, when set, is DeleteMessageBatch's answer.
	deleteErr error
	// onReceive, when set, runs during each receive.
	onReceive func()
}

// newQueue returns a queue named "work" holding bodies.
func newQueue(bodies ...string) *queue {
	q := &queue{name: "work", received: map[string]int{}}
	for i, b := range bodies {
		q.visible = append(q.visible, types.Message{
			MessageId: aws.String(fmt.Sprintf("m%d", i+1)), Body: aws.String(b),
			Attributes: map[string]string{"ApproximateReceiveCount": "1"},
		})
	}
	return q
}

func (q *queue) GetQueueUrl( //nolint:revive // sqs's client interface names it
	_ context.Context, in *sqs.GetQueueUrlInput, _ ...func(*sqs.Options),
) (*sqs.GetQueueUrlOutput, error) {
	if aws.ToString(in.QueueName) != q.name {
		return nil, &types.QueueDoesNotExist{}
	}
	return &sqs.GetQueueUrlOutput{QueueUrl: aws.String("http://sqs:9324/000000000000/" + q.name)}, nil
}

func (q *queue) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if q.onReceive != nil {
		q.onReceive()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	n := min(int(in.MaxNumberOfMessages), len(q.visible))
	out := slices.Clone(q.visible[:n])
	q.visible = q.visible[n:]
	for i := range out {
		q.receipts++
		out[i].ReceiptHandle = aws.String(fmt.Sprintf("r%d", q.receipts))
		q.received[aws.ToString(out[i].MessageId)]++
	}
	q.inFlight = append(q.inFlight, out...)
	return &sqs.ReceiveMessageOutput{Messages: out}, nil
}

func (q *queue) DeleteMessageBatch(_ context.Context, in *sqs.DeleteMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.deleteErr != nil {
		return nil, q.deleteErr
	}
	var out sqs.DeleteMessageBatchOutput
	for _, e := range in.Entries {
		i := slices.IndexFunc(q.inFlight, func(m types.Message) bool {
			return aws.ToString(m.ReceiptHandle) == aws.ToString(e.ReceiptHandle)
		})
		if i < 0 {
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{Id: e.Id})
			continue
		}
		q.inFlight = slices.Delete(q.inFlight, i, i+1)
		out.Successful = append(out.Successful, types.DeleteMessageBatchResultEntry{Id: e.Id})
	}
	return &out, nil
}

func (q *queue) ChangeMessageVisibilityBatch(_ context.Context, in *sqs.ChangeMessageVisibilityBatchInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out sqs.ChangeMessageVisibilityBatchOutput
	for _, e := range in.Entries {
		i := slices.IndexFunc(q.inFlight, func(m types.Message) bool {
			return aws.ToString(m.ReceiptHandle) == aws.ToString(e.ReceiptHandle)
		})
		if i < 0 || e.VisibilityTimeout != 0 {
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{Id: e.Id})
			continue
		}
		q.visible = append(q.visible, q.inFlight[i])
		q.inFlight = slices.Delete(q.inFlight, i, i+1)
		out.Successful = append(out.Successful, types.ChangeMessageVisibilityBatchResultEntry{Id: e.Id})
	}
	return &out, nil
}

// visibleIDs lists the IDs of the messages the queue would deliver now.
func (q *queue) visibleIDs() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []string
	for _, m := range q.visible {
		out = append(out, aws.ToString(m.MessageId))
	}
	return out
}

// expire returns the in-flight messages to the queue.
func (q *queue) expire() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.visible = append(q.visible, q.inFlight...)
	q.inFlight = nil
}

// remaining lists the IDs of the messages not deleted.
func (q *queue) remaining() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []string
	for _, m := range append(slices.Clone(q.visible), q.inFlight...) {
		out = append(out, aws.ToString(m.MessageId))
	}
	return out
}

// function records each event it is sent and answers with respond.
type function struct {
	mu      sync.Mutex
	events  []events.SQSEvent
	respond func(events.SQSEvent) ([]byte, error)
}

func (f *function) Invoke(_ context.Context, payload []byte) ([]byte, error) {
	var ev events.SQSEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.events = append(f.events, ev)
	f.mu.Unlock()
	return f.respond(ev)
}

// failing answers with a batch item failure for each message whose body
// is in bodies.
func failing(bodies ...string) func(events.SQSEvent) ([]byte, error) {
	return func(ev events.SQSEvent) ([]byte, error) {
		var resp events.SQSEventResponse
		for _, r := range ev.Records {
			if slices.Contains(bodies, r.Body) {
				resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: r.MessageId})
			}
		}
		return json.Marshal(resp)
	}
}
