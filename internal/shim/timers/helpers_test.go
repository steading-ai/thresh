package timers_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/gomega"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// inMemory is a RoundTripper that serves each request with a handler, so
// the SDK client reaches the shim with no socket.
type inMemory struct{ h http.Handler }

func (t inMemory) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}

// client returns a Scheduler client against h at endpoint.
func client(h http.Handler, endpoint string) *scheduler.Client {
	return scheduler.New(scheduler.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", ""),
		HTTPClient:   &http.Client{Transport: inMemory{h}},
	})
}

// sent is one message the fake SQS was sent.
type sent struct {
	queueURL, body, group string
	at                    time.Time
}

// fakeSQS records sends, and fails the next fail of them.
type fakeSQS struct {
	mu   sync.Mutex
	sent []sent
	fail int
}

func (f *fakeSQS) GetQueueUrl( //nolint:revive // sqs's client interface names it
	_ context.Context, in *sqs.GetQueueUrlInput, _ ...func(*sqs.Options),
) (*sqs.GetQueueUrlOutput, error) {
	return &sqs.GetQueueUrlOutput{QueueUrl: aws.String("http://sqs/" + aws.ToString(in.QueueOwnerAWSAccountId) + "/" + aws.ToString(in.QueueName))}, nil
}

func (f *fakeSQS) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return nil, errors.New("queue unavailable")
	}
	f.sent = append(f.sent, sent{aws.ToString(in.QueueUrl), aws.ToString(in.MessageBody), aws.ToString(in.MessageGroupId), time.Now()})
	return &sqs.SendMessageOutput{}, nil
}

func (f *fakeSQS) Sent() []sent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sent(nil), f.sent...)
}

// at returns an at() expression for t, in UTC.
func at(t time.Time) string { return "at(" + t.UTC().Format("2006-01-02T15:04:05") + ")" }

// oneTime returns CreateSchedule input that sends input to queueArn at t
// and deletes itself, as the Timers adapter arms a deadline.
func oneTime(name, queueArn, input string, t time.Time) *scheduler.CreateScheduleInput {
	return &scheduler.CreateScheduleInput{
		Name:                  aws.String(name),
		ScheduleExpression:    aws.String(at(t)),
		FlexibleTimeWindow:    &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff},
		ActionAfterCompletion: types.ActionAfterCompletionDelete,
		Target:                &types.Target{Arn: aws.String(queueArn), RoleArn: aws.String("arn:aws:iam::000000000000:role/thresh-scheduler"), Input: aws.String(input)},
	}
}

// errorCode returns the API error code of err, or "".
func errorCode(err error) string {
	var nf *types.ResourceNotFoundException
	var c *types.ConflictException
	var v *types.ValidationException
	switch {
	case err == nil:
		return ""
	case errors.As(err, &nf):
		return "ResourceNotFoundException"
	case errors.As(err, &c):
		return "ConflictException"
	case errors.As(err, &v):
		return "ValidationException"
	}
	Expect(err).NotTo(HaveOccurred(), "an error that isn't one of the modelled API errors")
	return ""
}

// whole returns t rounded up to the next whole second, the most an at()
// expression can say.
func whole(t time.Time) time.Time { return t.Truncate(time.Second).Add(time.Second) }
