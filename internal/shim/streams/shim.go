package streams

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// StreamsAPI is the part of the DynamoDB Streams client the shim calls.
type StreamsAPI interface {
	DescribeStream(context.Context, *dynamodbstreams.DescribeStreamInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error)
	GetShardIterator(context.Context, *dynamodbstreams.GetShardIteratorInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error)
	GetRecords(context.Context, *dynamodbstreams.GetRecordsInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error)
}

// SQSAPI is the part of the SQS client the shim calls.
type SQSAPI interface {
	SendMessage(context.Context, *sqs.SendMessageInput, ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Timings the shim polls and retries at. Lambda polls each shard four
// times a second (https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html).
var (
	PollInterval     = 250 * time.Millisecond
	DiscoverInterval = time.Second
	InvokeRetryDelay = 500 * time.Millisecond
)

// Shim is one event-source mapping.
type Shim struct {
	cfg          Config
	streamArn    string
	partitionKey string
	streams      StreamsAPI
	sqs          SQSAPI
	invoker      Invoker
	log          *slog.Logger
	now          func() time.Time
}

// New returns the mapping cfg describes, reading the stream streamArn of a
// table whose partition key attribute is partitionKey. Records with the
// same partition key are delivered in order, one batch at a time.
func New(cfg Config, streamArn, partitionKey string, streams StreamsAPI, queue SQSAPI, invoker Invoker, log *slog.Logger) *Shim {
	return &Shim{
		cfg: cfg, streamArn: streamArn, partitionKey: partitionKey,
		streams: streams, sqs: queue, invoker: invoker, log: log, now: time.Now,
	}
}

// Run reads the stream until ctx ends. It starts a shard once its parent
// is finished, or once its parent is no longer in the stream, so a key's
// records are delivered in order across a shard split.
func (s *Shim) Run(ctx context.Context) error {
	type shard struct {
		id, parent string
		done       chan struct{}
	}
	shards := map[string]*shard{}
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(DiscoverInterval)
	defer ticker.Stop()
	first := true
	for {
		found, err := s.describe(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.log.Error("describe stream", "error", err)
		}
		var started []*shard
		for _, sh := range found {
			id := aws.ToString(sh.ShardId)
			if _, ok := shards[id]; ok {
				continue
			}
			me := &shard{id: id, parent: aws.ToString(sh.ParentShardId), done: make(chan struct{})}
			shards[id] = me
			started = append(started, me)
		}
		start := TrimHorizon
		if first {
			start = s.cfg.StartingPosition
		}
		for _, me := range started {
			parent := shards[me.parent]
			wg.Go(func() {
				defer close(me.done)
				if parent != nil {
					select {
					case <-parent.done:
					case <-ctx.Done():
						return
					}
				}
				s.readShard(ctx, me.id, start)
			})
		}
		first = false
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// describe lists every shard of the stream, following pagination.
func (s *Shim) describe(ctx context.Context) ([]types.Shard, error) {
	var shards []types.Shard
	var start *string
	for {
		out, err := s.streams.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{StreamArn: &s.streamArn, ExclusiveStartShardId: start})
		if err != nil {
			return shards, err
		}
		shards = append(shards, out.StreamDescription.Shards...)
		start = out.StreamDescription.LastEvaluatedShardId
		if start == nil {
			return shards, nil
		}
	}
}

// readShard reads one shard from position to its end, handing each record
// to the lane its partition key hashes to, and returns once every lane has
// delivered what it was given.
func (s *Shim) readShard(ctx context.Context, shardID, position string) {
	lanes := make([]chan types.Record, s.cfg.ParallelizationFactor)
	var wg sync.WaitGroup
	for i := range lanes {
		lanes[i] = make(chan types.Record, s.cfg.BatchSize)
		wg.Go(func() { s.lane(ctx, shardID, lanes[i]) })
	}
	defer func() {
		for _, l := range lanes {
			close(l)
		}
		wg.Wait()
	}()

	iterator, err := s.iterator(ctx, shardID, position, "")
	var last string
	for {
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.Error("read shard", "shard", shardID, "error", err)
			if !sleep(ctx, InvokeRetryDelay) {
				return
			}
			iterator, err = s.iterator(ctx, shardID, position, last)
			continue
		}
		var out *dynamodbstreams.GetRecordsOutput
		out, err = s.streams.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{ShardIterator: iterator, Limit: aws.Int32(1000)})
		if err != nil {
			var expired *types.ExpiredIteratorException
			if errors.As(err, &expired) {
				iterator, err = s.iterator(ctx, shardID, position, last)
			}
			continue
		}
		for _, r := range out.Records {
			select {
			case lanes[s.laneOf(r)] <- r:
			case <-ctx.Done():
				return
			}
			last = aws.ToString(r.Dynamodb.SequenceNumber)
		}
		if out.NextShardIterator == nil {
			return
		}
		iterator = out.NextShardIterator
		if len(out.Records) == 0 && !sleep(ctx, PollInterval) {
			return
		}
	}
}

// iterator returns an iterator after the last record read, or at
// position when none has been.
func (s *Shim) iterator(ctx context.Context, shardID, position, after string) (*string, error) {
	in := &dynamodbstreams.GetShardIteratorInput{StreamArn: &s.streamArn, ShardId: &shardID, ShardIteratorType: types.ShardIteratorType(position)}
	if after != "" {
		in.ShardIteratorType = types.ShardIteratorTypeAfterSequenceNumber
		in.SequenceNumber = &after
	}
	out, err := s.streams.GetShardIterator(ctx, in)
	if err != nil {
		return nil, err
	}
	return out.ShardIterator, nil
}

// laneOf returns the lane a record's partition key hashes to.
func (s *Shim) laneOf(r types.Record) int {
	h := fnv.New32a()
	if r.Dynamodb != nil {
		_, _ = fmt.Fprintf(h, "%v", r.Dynamodb.Keys[s.partitionKey])
	}
	return int(h.Sum32() % uint32(s.cfg.ParallelizationFactor))
}

// lane delivers the records it receives in batches, one batch at a time.
// A batch closes when it is full, when the batching window since its first
// record has passed, or, with no window, when no more records are waiting.
func (s *Shim) lane(ctx context.Context, shardID string, in <-chan types.Record) {
	for {
		first, ok := <-in
		if !ok {
			return
		}
		batch := []types.Record{first}
		var window <-chan time.Time
		if s.cfg.MaximumBatchingWindow > 0 {
			window = time.After(s.cfg.MaximumBatchingWindow)
		}
	fill:
		for len(batch) < s.cfg.BatchSize {
			if window == nil {
				select {
				case r, ok := <-in:
					if !ok {
						break fill
					}
					batch = append(batch, r)
				default:
					break fill
				}
				continue
			}
			select {
			case r, ok := <-in:
				if !ok {
					break fill
				}
				batch = append(batch, r)
			case <-window:
				break fill
			}
		}
		s.deliver(ctx, shardID, batch)
		if ctx.Err() != nil {
			return
		}
	}
}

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
