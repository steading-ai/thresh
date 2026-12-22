package streamreplay_test

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strconv"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/streamreplay"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// queue holds messages; a receive hands out each once.
type queue struct {
	bodies          map[string]string
	handed, deleted []string
	madeVisible     []string
}

// GetQueueUrl is the SDK client's name, which the Queue interface follows.
func (q *queue) GetQueueUrl( //nolint:revive // the SDK names it
	context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options),
) (*sqs.GetQueueUrlOutput, error) {
	return &sqs.GetQueueUrlOutput{QueueUrl: aws.String("url")}, nil
}

func (q *queue) ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	var out sqs.ReceiveMessageOutput
	for id, b := range q.bodies {
		if !contains(q.handed, id) {
			q.handed = append(q.handed, id)
			out.Messages = append(out.Messages, sqstypes.Message{MessageId: aws.String(id), ReceiptHandle: aws.String(id), Body: aws.String(b)})
		}
	}
	return &out, nil
}

func (q *queue) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	q.deleted = append(q.deleted, aws.ToString(in.ReceiptHandle))
	return &sqs.DeleteMessageOutput{}, nil
}

func (q *queue) ChangeMessageVisibility(_ context.Context, in *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	q.madeVisible = append(q.madeVisible, aws.ToString(in.ReceiptHandle))
	return &sqs.ChangeMessageVisibilityOutput{}, nil
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// stream is one shard holding records from sequence number first on; a
// trimmed stream refuses an iterator.
type stream struct {
	first   int
	sks     []string
	trimmed bool
}

func (s *stream) GetShardIterator(_ context.Context, in *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	if s.trimmed {
		return nil, &types.TrimmedDataAccessException{Message: aws.String("trimmed")}
	}
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: in.SequenceNumber}, nil
}

func (s *stream) GetRecords(_ context.Context, in *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	at, _ := strconv.Atoi(aws.ToString(in.ShardIterator))
	at = max(at, s.first)
	var out dynamodbstreams.GetRecordsOutput
	for i := at; i < s.first+len(s.sks) && len(out.Records) < 2; i++ {
		out.Records = append(out.Records, types.Record{EventID: aws.String(strconv.Itoa(i)), Dynamodb: &types.StreamRecord{
			SequenceNumber: aws.String(strconv.Itoa(i)),
			Keys: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: "J"}, "sk": &types.AttributeValueMemberS{Value: s.sks[i-s.first]},
			},
			NewImage: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: "J"}, "sk": &types.AttributeValueMemberS{Value: s.sks[i-s.first]},
			},
		}})
		at = i + 1
	}
	if at < s.first+len(s.sks) {
		out.NextShardIterator = aws.String(strconv.Itoa(at))
	}
	return &out, nil
}

// reactor records each invocation's sequence numbers and answers with
// response.
type reactor struct {
	batches  [][]string
	response string
}

func (r *reactor) Invoke(_ context.Context, payload []byte) ([]byte, error) {
	var e events.DynamoDBEvent
	Expect(json.Unmarshal(payload, &e)).To(Succeed())
	var seqs []string
	for _, rec := range e.Records {
		seqs = append(seqs, rec.Change.SequenceNumber)
	}
	r.batches = append(r.batches, seqs)
	return []byte(r.response), nil
}

func failure(start, end int) string {
	var f streams.OnFailure
	f.DDBStreamBatchInfo = streams.DDBStreamBatchInfo{ShardID: "shard", StartSequenceNumber: strconv.Itoa(start), EndSequenceNumber: strconv.Itoa(end), StreamArn: "arn"}
	b, err := json.Marshal(f)
	Expect(err).NotTo(HaveOccurred())
	return string(b)
}

var _ = Describe("replaying the stream-recovery queue", Label(testsupport.Unit, testsupport.Req(20)), func() {
	var (
		q  *queue
		s  *stream
		rx *reactor
		r  *streamreplay.Replayer
	)
	BeforeEach(func() {
		q = &queue{bodies: map[string]string{}}
		s = &stream{first: 10, sks: []string{"JOB", "CHUNK#1", "BUILD", "JOB", "JOB"}}
		rx = &reactor{response: `{"batchItemFailures":[]}`}
		r = &streamreplay.Replayer{Queue: q, Stream: s, Invoker: rx, QueueName: "recovery", Mapping: defs.ReactorStream}
	})

	It("invokes the reactor with the range's records the mapping's filter passes, and deletes the message", func(ctx SpecContext) {
		q.bodies["m"] = failure(10, 13)
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(rx.batches).To(Equal([][]string{{"10", "12", "13"}}))
		Expect(out).To(HaveLen(1))
		Expect(out[0].Replayed).To(BeTrue())
		Expect(out[0].Records).To(Equal(3))
		Expect(q.deleted).To(Equal([]string{"m"}))
	})

	It("keeps, and reports, a message whose records the stream has trimmed", func(ctx SpecContext) {
		q.bodies["m"] = failure(10, 11)
		s.trimmed = true
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeFalse())
		Expect(out[0].Reason).To(ContainSubstring(streamreplay.ErrRetention.Error()))
		Expect(rx.batches).To(BeEmpty())
		Expect(q.deleted).To(BeEmpty())
		Expect(q.madeVisible).To(Equal([]string{"m"}))
	})

	It("keeps a message whose first record the stream no longer holds", func(ctx SpecContext) {
		q.bodies["m"] = failure(8, 11)
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeFalse())
		Expect(out[0].Reason).To(ContainSubstring(streamreplay.ErrRetention.Error()))
		Expect(q.deleted).To(BeEmpty())
	})

	It("keeps a message whose records the reactor fails again, wholly or in part", func(ctx SpecContext) {
		q.bodies["m"] = failure(10, 10)
		rx.response = `{"batchItemFailures":[{"itemIdentifier":"10"}]}`
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeFalse())
		Expect(out[0].Reason).To(ContainSubstring("failed 1 of the batch's records"))

		q.handed = nil
		rx.response = `{"errorType":"errorString","errorMessage":"boom"}`
		out, err = r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Reason).To(ContainSubstring("the reactor failed"))
		Expect(q.deleted).To(BeEmpty())
	})

	It("invokes nothing and deletes nothing on a dry run", func(ctx SpecContext) {
		q.bodies["m"] = failure(10, 14)
		r.DryRun = true
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Records).To(Equal(4))
		Expect(rx.batches).To(BeEmpty())
		Expect(q.deleted).To(BeEmpty())
	})

	It("deletes a message whose range holds no record the filter passes, invoking nothing", func(ctx SpecContext) {
		q.bodies["m"] = failure(11, 11)
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeTrue())
		Expect(rx.batches).To(BeEmpty())
		Expect(q.deleted).To(Equal([]string{"m"}))
	})
})

// bigStream is one shard whose records' sequence numbers run from base,
// one apart, with the iterator naming the next record's index; open, it
// gives empty pages forever once its records are read.
type bigStream struct {
	base  *big.Int
	n     int
	open  bool
	pages int
}

func (s *bigStream) seq(i int) string { return new(big.Int).Add(s.base, big.NewInt(int64(i))).String() }

func (s *bigStream) GetShardIterator(_ context.Context, in *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	at, _ := new(big.Int).SetString(aws.ToString(in.SequenceNumber), 10)
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: aws.String(strconv.FormatInt(new(big.Int).Sub(at, s.base).Int64(), 10))}, nil
}

func (s *bigStream) GetRecords(_ context.Context, in *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	s.pages++
	at, _ := strconv.Atoi(aws.ToString(in.ShardIterator))
	var out dynamodbstreams.GetRecordsOutput
	if at < s.n {
		out.Records = append(out.Records, types.Record{EventID: aws.String(s.seq(at)), Dynamodb: &types.StreamRecord{
			SequenceNumber: aws.String(s.seq(at)),
			Keys:           map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "J"}, "sk": &types.AttributeValueMemberS{Value: "JOB"}},
			NewImage:       map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "J"}, "sk": &types.AttributeValueMemberS{Value: "JOB"}},
		}})
		at++
	}
	if at < s.n || s.open {
		out.NextShardIterator = aws.String(strconv.Itoa(at))
	}
	return &out, nil
}

func bigFailure(start, end string) string {
	var f streams.OnFailure
	f.DDBStreamBatchInfo = streams.DDBStreamBatchInfo{ShardID: "shard", StartSequenceNumber: start, EndSequenceNumber: end, StreamArn: "arn"}
	b, err := json.Marshal(f)
	Expect(err).NotTo(HaveOccurred())
	return string(b)
}

var _ = Describe("reading a batch's range from the stream", Label(testsupport.Unit, testsupport.Req(20)), func() {
	var (
		q  *queue
		rx *reactor
	)
	BeforeEach(func() {
		q = &queue{bodies: map[string]string{}}
		rx = &reactor{response: `{"batchItemFailures":[]}`}
	})

	It("compares sequence numbers above 2^63 as numbers, across a change in their length and a wrap of their low 64 bits", func(ctx SpecContext) {
		// 10^64 is a multiple of 2^64, so the range crosses from 64 digits
		// to 65 where its low 64 bits wrap to zero: neither a comparison
		// of the strings nor of their low 64 bits keeps its order.
		base := new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(64), nil), big.NewInt(2))
		s := &bigStream{base: base, n: 5}
		Expect(len(s.seq(1))).To(BeNumerically("<", len(s.seq(2))), "the range crosses from 64 digits to 65")
		q.bodies["m"] = bigFailure(s.seq(1), s.seq(3))
		r := &streamreplay.Replayer{Queue: q, Stream: s, Invoker: rx, QueueName: "recovery", Mapping: defs.ReactorStream}
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeTrue(), out[0].Reason)
		Expect(rx.batches).To(Equal([][]string{{s.seq(1), s.seq(2), s.seq(3)}}))
	})

	It("gives up on an open shard after its empty pages, keeping the message with a reason", func(ctx SpecContext) {
		base, _ := new(big.Int).SetString("2136600003888021811419237", 10)
		s := &bigStream{base: base, n: 2, open: true}
		q.bodies["m"] = bigFailure(s.seq(0), s.seq(4))
		r := &streamreplay.Replayer{Queue: q, Stream: s, Invoker: rx, QueueName: "recovery", Mapping: defs.ReactorStream, EmptyPause: 1}
		out, err := r.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out[0].Replayed).To(BeFalse())
		Expect(out[0].Reason).To(ContainSubstring("short of the batch's last record " + s.seq(4)))
		Expect(s.pages).To(Equal(2+streamreplay.EmptyPages), "its records' pages, then the empty ones")
		Expect(rx.batches).To(BeEmpty())
		Expect(q.deleted).To(BeEmpty())
	})
})

// lambdaAPI answers every invocation with out, or err.
type lambdaAPI struct {
	out *lambda.InvokeOutput
	err error
	in  *lambda.InvokeInput
}

func (l *lambdaAPI) Invoke(_ context.Context, in *lambda.InvokeInput, _ ...func(*lambda.Options)) (*lambda.InvokeOutput, error) {
	l.in = in
	return l.out, l.err
}

var _ = Describe("invoking the reactor through Lambda", Label(testsupport.Unit, testsupport.Req(20)), func() {
	It("returns the function's payload, naming the function", func(ctx SpecContext) {
		api := &lambdaAPI{out: &lambda.InvokeOutput{Payload: []byte(`{"batchItemFailures":[]}`)}}
		got, err := streamreplay.NewLambdaInvoker(api, "thresh-prod-reactor").Invoke(ctx, []byte(`{}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(got)).To(Equal(`{"batchItemFailures":[]}`))
		Expect(aws.ToString(api.in.FunctionName)).To(Equal("thresh-prod-reactor"))
	})

	It("returns a function error's payload, which carries its errorType, for the caller to read as a failure", func(ctx SpecContext) {
		payload := []byte(`{"errorType":"errorString","errorMessage":"boom"}`)
		api := &lambdaAPI{out: &lambda.InvokeOutput{FunctionError: aws.String("Unhandled"), Payload: payload}}
		got, err := streamreplay.NewLambdaInvoker(api, "f").Invoke(ctx, []byte(`{}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(streams.FunctionError(got)).To(BeTrue())
	})

	It("fails on a function error whose payload it doesn't recognise", func(ctx SpecContext) {
		api := &lambdaAPI{out: &lambda.InvokeOutput{FunctionError: aws.String("Unhandled"), Payload: []byte(`not json`)}}
		_, err := streamreplay.NewLambdaInvoker(api, "f").Invoke(ctx, []byte(`{}`))
		Expect(err).To(MatchError(ContainSubstring("function error Unhandled")))
	})

	It("fails when the invocation does", func(ctx SpecContext) {
		api := &lambdaAPI{err: errors.New("throttled")}
		_, err := streamreplay.NewLambdaInvoker(api, "f").Invoke(ctx, []byte(`{}`))
		Expect(err).To(MatchError("throttled"))
	})
})
