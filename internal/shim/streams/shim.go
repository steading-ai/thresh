package streams

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// API is the part of the DynamoDB Streams client the shim calls.
type API interface {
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
	// RetryDelay is the pause before retrying a batch the function failed.
	RetryDelay = 100 * time.Millisecond
)

// Shim is one event-source mapping.
type Shim struct {
	cfg          Config
	streamArn    string
	partitionKey string
	streams      API
	sqs          SQSAPI
	invoker      Invoker
	log          *slog.Logger
	now          func() time.Time
}

// New returns the mapping cfg describes, reading the stream streamArn of a
// table whose partition key attribute is partitionKey. Records with the
// same partition key are delivered in order, one batch at a time.
func New(cfg Config, streamArn, partitionKey string, streams API, queue SQSAPI, invoker Invoker, log *slog.Logger) *Shim {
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
		if err == nil {
			first = false
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// describe lists every shard of the stream, following pagination, or
// none when any page fails.
func (s *Shim) describe(ctx context.Context) ([]types.Shard, error) {
	var shards []types.Shard
	var start *string
	for {
		out, err := s.streams.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{StreamArn: &s.streamArn, ExclusiveStartShardId: start})
		if err != nil {
			// A partial list could start a child whose parent is on a
			// page not read.
			return nil, err
		}
		shards = append(shards, out.StreamDescription.Shards...)
		start = out.StreamDescription.LastEvaluatedShardId
		if start == nil {
			return shards, nil
		}
	}
}

// readShard reads one shard from position to its end, handing each lane
// the records of each read whose partition keys hash to it, and returns
// once every lane has delivered what it was given.
func (s *Shim) readShard(ctx context.Context, shardID, position string) {
	lanes := make([]chan []types.Record, s.cfg.ParallelizationFactor)
	var wg sync.WaitGroup
	for i := range lanes {
		lanes[i] = make(chan []types.Record, 1)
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
		chunks := make([][]types.Record, len(lanes))
		for _, r := range out.Records {
			last = aws.ToString(r.Dynamodb.SequenceNumber)
			if !s.passes(r) {
				continue
			}
			i := s.laneOf(r)
			chunks[i] = append(chunks[i], r)
		}
		for i, c := range chunks {
			if len(c) == 0 {
				continue
			}
			select {
			case lanes[i] <- c:
			case <-ctx.Done():
				return
			}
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

// passes reports whether r gets through the mapping's filter.
func (s *Shim) passes(r types.Record) bool {
	return Passes(s.cfg.FilterSortKeys, s.cfg.FilterPartitionKeys, s.partitionKey, r)
}

// Passes reports whether a mapping filtering on sortKeys and
// partitionKeys, the values of sk and of partitionKey a record's new
// image may hold, delivers r: any record when both are empty, else one
// whose new image holds one of them, which a removal's record never does.
func Passes(sortKeys, partitionKeys []string, partitionKey string, r types.Record) bool {
	if len(sortKeys) == 0 && len(partitionKeys) == 0 {
		return true
	}
	if r.Dynamodb == nil {
		return false
	}
	image := r.Dynamodb.NewImage
	if sk, ok := image["sk"].(*types.AttributeValueMemberS); ok && slices.Contains(sortKeys, sk.Value) {
		return true
	}
	pk, ok := image[partitionKey].(*types.AttributeValueMemberS)
	return ok && slices.Contains(partitionKeys, pk.Value)
}

// lane delivers the records it receives in batches, one batch at a time.
// A batch is at most BatchSize records; it closes when it is full, when the
// batching window since it opened has passed, or, with no window, when no
// more records are waiting.
func (s *Shim) lane(ctx context.Context, shardID string, in <-chan []types.Record) {
	var buf []types.Record
	for {
		if len(buf) == 0 {
			chunk, ok := <-in
			if !ok {
				return
			}
			buf = chunk
		}
		var window <-chan time.Time
		if s.cfg.MaximumBatchingWindow > 0 && len(buf) < s.cfg.BatchSize {
			window = time.After(s.cfg.MaximumBatchingWindow)
		}
	fill:
		for in != nil && len(buf) < s.cfg.BatchSize {
			if window == nil {
				select {
				case c, ok := <-in:
					if !ok {
						in = nil
						break fill
					}
					buf = append(buf, c...)
				default:
					break fill
				}
				continue
			}
			select {
			case c, ok := <-in:
				if !ok {
					in = nil
					break fill
				}
				buf = append(buf, c...)
			case <-window:
				break fill
			}
		}
		n := min(len(buf), s.cfg.BatchSize)
		s.deliver(ctx, shardID, buf[:n:n])
		buf = buf[n:]
		if ctx.Err() != nil || (in == nil && len(buf) == 0) {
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
