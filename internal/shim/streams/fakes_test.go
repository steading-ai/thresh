package streams_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/gomega"
)

const streamArn = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-12-03T00:00:00.000"

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// record returns a stream record for item pk, at sort key JOB, with
// sequence number seq.
func record(pk string, seq int) types.Record {
	return keyed(pk, "JOB", seq)
}

// keyed returns a stream record for the item at pk and sk with sequence
// number seq.
func keyed(pk, sk string, seq int) types.Record {
	created := time.Date(2026, 12, 3, 0, 0, seq, 0, time.UTC)
	return types.Record{
		EventID: aws.String("e" + strconv.Itoa(seq)), EventName: types.OperationTypeInsert,
		EventSource: aws.String("aws:dynamodb"), EventVersion: aws.String("1.1"), AwsRegion: aws.String("us-east-1"),
		Dynamodb: &types.StreamRecord{
			SequenceNumber:              aws.String(seqNum(seq)),
			ApproximateCreationDateTime: &created,
			Keys:                        map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}, "sk": &types.AttributeValueMemberS{Value: sk}},
			NewImage:                    map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}, "sk": &types.AttributeValueMemberS{Value: sk}},
			StreamViewType:              types.StreamViewTypeNewAndOldImages,
			SizeBytes:                   aws.Int64(10),
		},
	}
}

// removed returns the stream record of the removal of the item at pk and
// sk, as a TTL deletion's is: an old image and no new one.
func removed(pk, sk string, seq int) types.Record {
	r := keyed(pk, sk, seq)
	r.EventName = types.OperationTypeRemove
	r.Dynamodb.OldImage, r.Dynamodb.NewImage = r.Dynamodb.NewImage, nil
	r.UserIdentity = &types.Identity{Type: aws.String("Service"), PrincipalId: aws.String("dynamodb.amazonaws.com")}
	return r
}

func seqNum(seq int) string { return "1" + strconv.Itoa(1000+seq) }

func records(n int) []types.Record {
	out := make([]types.Record, n)
	for i := range out {
		out[i] = record("ITEM#"+strconv.Itoa(i), i+1)
	}
	return out
}

// invoker answers each invocation with respond, and records the sequence
// numbers of every batch it was sent.
type invoker struct {
	mu      sync.Mutex
	batches [][]string
	respond func(seqs []string) string
}

func (f *invoker) Invoke(_ context.Context, payload []byte) ([]byte, error) {
	var e events.DynamoDBEvent
	Expect(json.Unmarshal(payload, &e)).To(Succeed())
	seqs := make([]string, len(e.Records))
	for i, r := range e.Records {
		seqs[i] = r.Change.SequenceNumber
	}
	f.mu.Lock()
	f.batches = append(f.batches, seqs)
	f.mu.Unlock()
	return []byte(f.respond(seqs)), nil
}

func (f *invoker) Batches() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]string(nil), f.batches...)
}

func ok([]string) string { return `{"batchItemFailures":[]}` }

func failing(seq string) func([]string) string {
	return func(seqs []string) string {
		for _, s := range seqs {
			if s == seq {
				return `{"errorMessage":"boom","errorType":"errorString"}`
			}
		}
		return `{}`
	}
}

// queue records what the shim sends SQS.
type queue struct {
	mu     sync.Mutex
	bodies []string
}

func (q *queue) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.bodies = append(q.bodies, aws.ToString(in.MessageBody))
	return &sqs.SendMessageOutput{}, nil
}

func (q *queue) Bodies() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.bodies...)
}

// stream is an in-memory stream whose shards hold fixed records. An
// iterator is "<shard>/<offset>".
type stream struct {
	shards  []types.Shard
	records map[string][]types.Record
}

func (s *stream) DescribeStream(context.Context, *dynamodbstreams.DescribeStreamInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error) {
	return &dynamodbstreams.DescribeStreamOutput{StreamDescription: &types.StreamDescription{Shards: s.shards}}, nil
}

func (s *stream) GetShardIterator(_ context.Context, in *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	offset := 0
	if in.ShardIteratorType == types.ShardIteratorTypeAfterSequenceNumber {
		for i, r := range s.records[*in.ShardId] {
			if *r.Dynamodb.SequenceNumber == *in.SequenceNumber {
				offset = i + 1
			}
		}
	}
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: aws.String(*in.ShardId + "/" + strconv.Itoa(offset))}, nil
}

func (s *stream) GetRecords(_ context.Context, in *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	it := *in.ShardIterator
	i := len(it) - 1
	for it[i] != '/' {
		i--
	}
	shard, offset := it[:i], 0
	offset, _ = strconv.Atoi(it[i+1:])
	recs := s.records[shard][offset:]
	// Closed shards end; every shard here is closed.
	return &dynamodbstreams.GetRecordsOutput{Records: recs}, nil
}
