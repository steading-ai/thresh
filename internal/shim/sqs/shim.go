package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/steading-ai/thresh/internal/shim/streams"
)

// API is the part of the SQS client the shim calls.
type API interface {
	GetQueueUrl(ctx context.Context, in *sqs.GetQueueUrlInput, opts ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessageBatch(ctx context.Context, in *sqs.DeleteMessageBatchInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error)
	ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error)
}

// Shim reads one queue for one function.
type Shim struct {
	cfg    Config
	api    API
	invoke streams.Invoker
	log    *slog.Logger
	// url and arn are the queue's, once Run or Once resolved them.
	mu       sync.Mutex
	url, arn string
	// invocations counts the function's invocations.
	invocations atomic.Int64
}

// New returns a shim for cfg, invoking the function through invoke.
func New(cfg Config, api API, invoke streams.Invoker, log *slog.Logger) *Shim {
	return &Shim{cfg: cfg, api: api, invoke: invoke, log: log}
}

// Invocations counts the function's invocations so far.
func (s *Shim) Invocations() int64 { return s.invocations.Load() }

// Handler serves GET /ping, which answers once the shim runs, and GET
// /invocations, which answers Invocations as a decimal number.
func (s *Shim) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /invocations", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strconv.FormatInt(s.Invocations(), 10))
	})
	return mux
}

// Run polls the queue with one poller for each of the function's
// replicas until ctx ends, waiting first for the queue to exist: the
// stack creates its queues after its containers start. It returns nil
// once ctx ends, and an error only when it can't look the queue up.
func (s *Shim) Run(ctx context.Context) error {
	if err := s.resolve(ctx, true); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	var wg sync.WaitGroup
	for range len(s.cfg.FunctionURLs) {
		wg.Go(func() {
			for ctx.Err() == nil {
				if _, err := s.Once(ctx); err != nil && ctx.Err() == nil {
					s.log.Error("polling the queue", "queue", s.cfg.Queue, "error", err)
					sleep(ctx, time.Second)
				}
			}
		})
	}
	wg.Wait()
	return nil
}

// Once receives one batch, invokes the function with it unless it is
// empty, and deletes the messages the function handled. It returns how
// many messages it received.
//
// A receive in flight when ctx ends runs to its wait time and answers
// what it received, and a shim stopping makes the messages of a batch it
// hasn't invoked the function with visible again at once
// (docs/adr/0007-local-emulation.md). A batch it invoked the function
// with waits for its visibility timeout whatever happened, as the
// function may still be running it.
func (s *Shim) Once(ctx context.Context) (int, error) {
	if err := s.resolve(ctx, false); err != nil {
		return 0, err
	}
	receive, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.WaitTime+receiveGrace)
	defer cancel()
	out, err := s.api.ReceiveMessage(receive, &sqs.ReceiveMessageInput{
		QueueUrl:                    &s.url,
		MaxNumberOfMessages:         int32(s.cfg.BatchSize),
		WaitTimeSeconds:             int32(s.cfg.WaitTime / time.Second),
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameAll},
		MessageAttributeNames:       []string{"All"},
	})
	if err != nil {
		return 0, err
	}
	if len(out.Messages) == 0 {
		return 0, nil
	}
	if ctx.Err() != nil {
		return len(out.Messages), s.release(out.Messages)
	}
	payload, err := json.Marshal(s.event(out.Messages))
	if err != nil {
		return len(out.Messages), err
	}
	s.invocations.Add(1)
	s.log.Info("invoked", "queue", s.cfg.Queue, "function", s.cfg.FunctionName, "messages", len(out.Messages))
	response, err := s.invoke.Invoke(ctx, payload)
	switch {
	case err != nil:
		// The function may or may not have run: the messages come back
		// once their visibility timeout passes.
		s.log.Warn("invocation failed; the batch returns to the queue", "queue", s.cfg.Queue, "messages", len(out.Messages), "error", err)
		return len(out.Messages), nil
	case streams.FunctionError(response):
		s.log.Warn("function error; the batch returns to the queue", "queue", s.cfg.Queue, "messages", len(out.Messages), "response", string(response))
		return len(out.Messages), nil
	}
	done, ok := s.handled(out.Messages, response)
	if !ok {
		s.log.Warn("invalid batch item failures; the batch returns to the queue", "queue", s.cfg.Queue, "response", string(response))
		return len(out.Messages), nil
	}
	// The function ran: delete what it handled even when the shim is
	// stopping, or the queue delivers it again.
	return len(out.Messages), s.delete(context.WithoutCancel(ctx), done)
}

// handled returns the messages the function handled: every one, unless
// ReportBatchItemFailures is set and the response names failures, which
// stay. A failure naming no message in the batch fails the whole batch, as
// Lambda treats it.
func (s *Shim) handled(msgs []types.Message, response []byte) ([]types.Message, bool) {
	if !s.cfg.ReportBatchItemFailures {
		return msgs, true
	}
	var resp events.SQSEventResponse
	if len(response) > 0 && string(response) != "null" {
		if err := json.Unmarshal(response, &resp); err != nil {
			return nil, false
		}
	}
	failed := map[string]bool{}
	for _, f := range resp.BatchItemFailures {
		known := false
		for _, m := range msgs {
			known = known || aws.ToString(m.MessageId) == f.ItemIdentifier
		}
		if !known {
			return nil, false
		}
		failed[f.ItemIdentifier] = true
	}
	var done []types.Message
	for _, m := range msgs {
		if !failed[aws.ToString(m.MessageId)] {
			done = append(done, m)
		}
	}
	return done, true
}

// receiveGrace is how long past its wait time a receive may take to
// answer, and releaseTimeout how long a release may take.
const (
	receiveGrace   = 5 * time.Second
	releaseTimeout = 5 * time.Second
)

// release makes msgs visible again at once, for a shim that is stopping.
func (s *Shim) release(msgs []types.Message) error {
	entries := make([]types.ChangeMessageVisibilityBatchRequestEntry, len(msgs))
	for i, m := range msgs {
		entries[i] = types.ChangeMessageVisibilityBatchRequestEntry{Id: m.MessageId, ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 0}
	}
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	out, err := s.api.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: &s.url, Entries: entries})
	if err != nil {
		return err
	}
	if len(out.Failed) > 0 {
		s.log.Warn("some messages weren't released; they return once their visibility timeout passes", "queue", s.cfg.Queue, "failed", len(out.Failed))
	}
	return nil
}

func (s *Shim) delete(ctx context.Context, msgs []types.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	entries := make([]types.DeleteMessageBatchRequestEntry, len(msgs))
	for i, m := range msgs {
		entries[i] = types.DeleteMessageBatchRequestEntry{Id: m.MessageId, ReceiptHandle: m.ReceiptHandle}
	}
	out, err := s.api.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: &s.url, Entries: entries})
	if err != nil {
		return err
	}
	if len(out.Failed) > 0 {
		// A message not deleted comes back, and at-least-once delivery
		// allows it.
		s.log.Warn("some handled messages weren't deleted", "queue", s.cfg.Queue, "failed", len(out.Failed))
	}
	return nil
}

// event is the SQS event Lambda sends for msgs
// (https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html).
func (s *Shim) event(msgs []types.Message) events.SQSEvent {
	ev := events.SQSEvent{Records: make([]events.SQSMessage, len(msgs))}
	for i, m := range msgs {
		attrs := map[string]events.SQSMessageAttribute{}
		for k, v := range m.MessageAttributes {
			attrs[k] = events.SQSMessageAttribute{
				StringValue: v.StringValue, BinaryValue: v.BinaryValue,
				StringListValues: v.StringListValues, BinaryListValues: v.BinaryListValues,
				DataType: aws.ToString(v.DataType),
			}
		}
		ev.Records[i] = events.SQSMessage{
			MessageId: aws.ToString(m.MessageId), ReceiptHandle: aws.ToString(m.ReceiptHandle),
			Body: aws.ToString(m.Body), Md5OfBody: aws.ToString(m.MD5OfBody),
			Md5OfMessageAttributes: aws.ToString(m.MD5OfMessageAttributes),
			Attributes:             m.Attributes, MessageAttributes: attrs,
			EventSource: "aws:sqs", EventSourceARN: s.arn, AWSRegion: s.cfg.Region,
		}
	}
	return ev
}

// resolve looks up the queue's URL and ARN once. With wait, it waits for a
// queue that doesn't exist yet.
func (s *Shim) resolve(ctx context.Context, wait bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.url != "" {
		return nil
	}
	for waited := false; ; waited = true {
		out, err := s.api.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &s.cfg.Queue})
		var missing *types.QueueDoesNotExist
		switch {
		case err == nil:
			s.url = aws.ToString(out.QueueUrl)
			s.arn = arn(s.cfg.Region, s.url, s.cfg.Queue)
			return nil
		case wait && errors.As(err, &missing):
			if !waited {
				s.log.Info("waiting for the queue", "queue", s.cfg.Queue)
			}
			if !sleep(ctx, time.Second) {
				return ctx.Err()
			}
		default:
			return err
		}
	}
}

// arn is the queue's ARN from its URL, https://<host>/<account>/<name>.
func arn(region, url, name string) string {
	account := "000000000000"
	if parts := strings.Split(strings.TrimRight(url, "/"), "/"); len(parts) >= 2 {
		account = parts[len(parts)-2]
	}
	return "arn:aws:sqs:" + region + ":" + account + ":" + name
}

// sleep waits d, and reports false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
