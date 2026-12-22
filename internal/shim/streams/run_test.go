package streams_test

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("reading a stream", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	run := func(ctx context.Context, cfg streams.Config, s *stream, inv *invoker, want int) {
		ctx, cancel := context.WithCancel(ctx)
		shim := streams.New(cfg, streamArn, "pk", s, &queue{}, inv, discard)
		done := make(chan struct{})
		go func() { defer close(done); _ = shim.Run(ctx) }()
		Eventually(func() int {
			n := 0
			for _, b := range inv.Batches() {
				n += len(b)
			}
			return n
		}).WithTimeout(5 * time.Second).Should(Equal(want))
		cancel()
		Eventually(done).WithTimeout(5 * time.Second).Should(BeClosed())
	}

	It("reads a parent shard to its end before its child", func(ctx SpecContext) {
		cfg := streams.FromMapping(defs.ReactorStream)
		s := &stream{
			// The child is listed first, as nothing promises the order.
			shards: []types.Shard{
				{ShardId: aws.String("child"), ParentShardId: aws.String("parent")},
				{ShardId: aws.String("parent")},
			},
			records: map[string][]types.Record{
				"parent": {record("A", 1), record("A", 2)},
				"child":  {record("A", 3)},
			},
		}
		inv := &invoker{respond: ok}
		run(ctx, cfg, s, inv, 3)
		var order []string
		for _, b := range inv.Batches() {
			order = append(order, b...)
		}
		Expect(order).To(Equal([]string{seqNum(1), seqNum(2), seqNum(3)}))
	})

	It("passes over the records the filter refuses, delivering the rest in order", func(ctx SpecContext) {
		cfg := streams.FromMapping(defs.ReactorStream)
		s := &stream{
			shards: []types.Shard{{ShardId: aws.String("s")}},
			records: map[string][]types.Record{
				"s": {keyed("LOG#j", "CHUNK#0000000001", 1), record("JOB#j", 2), keyed("LOG#j", "CHUNK#0000000002", 3), record("JOB#j", 4)},
			},
		}
		inv := &invoker{respond: ok}
		run(ctx, cfg, s, inv, 2)
		var order []string
		for _, b := range inv.Batches() {
			order = append(order, b...)
		}
		Expect(order).To(Equal([]string{seqNum(2), seqNum(4)}))
	})

	It("passes over every removal, such as a TTL deletion of an ended job, whose record has no new image", func(ctx SpecContext) {
		cfg := streams.FromMapping(defs.ReactorStream)
		s := &stream{
			shards: []types.Shard{{ShardId: aws.String("s")}},
			records: map[string][]types.Record{
				"s": {removed("JOB#j", "JOB", 1), removed("CAPACITY#GLOBAL", "COUNTER", 2), record("JOB#k", 3)},
			},
		}
		inv := &invoker{respond: ok}
		run(ctx, cfg, s, inv, 1)
		var order []string
		for _, b := range inv.Batches() {
			order = append(order, b...)
		}
		Expect(order).To(Equal([]string{seqNum(3)}))
	})

	It("keeps each partition key's records in order while keys proceed in parallel", func(ctx SpecContext) {
		cfg := streams.FromMapping(defs.ReactorStream)
		cfg.BatchSize = 1
		var recs []types.Record
		for i := range 60 {
			recs = append(recs, record("KEY#"+strconv.Itoa(i%6), i+1))
		}
		s := &stream{shards: []types.Shard{{ShardId: aws.String("s")}}, records: map[string][]types.Record{"s": recs}}
		inv := &invoker{respond: ok}
		run(ctx, cfg, s, inv, 60)
		seen := map[string][]string{}
		for _, b := range inv.Batches() {
			for _, seq := range b {
				n, _ := strconv.Atoi(seq[1:])
				key := "KEY#" + strconv.Itoa((n-1000-1)%6)
				seen[key] = append(seen[key], seq)
			}
		}
		Expect(seen).To(HaveLen(6))
		for key, seqs := range seen {
			Expect(slices.IsSorted(seqs)).To(BeTrue(), key)
		}
	})
})

var _ = Describe("the mapping's settings", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	env := func(vars map[string]string) func(string) string {
		return func(k string) string { return vars[k] }
	}

	It("default to CreateEventSourceMapping's defaults", func() {
		c, err := streams.FromEnv(env(map[string]string{"EVENT_SOURCE_TABLE": "t", "FUNCTION_URL": "http://f"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(c.BatchSize).To(Equal(100))
		Expect(c.MaximumRetryAttempts).To(Equal(-1))
		Expect(c.ParallelizationFactor).To(Equal(1))
		Expect(c.StartingPosition).To(Equal("TRIM_HORIZON"))
		Expect(c.BisectBatchOnFunctionError).To(BeFalse())
		Expect(c.ReportBatchItemFailures).To(BeFalse())
		Expect(c.FunctionURLs).To(Equal([]string{"http://f"}))
	})

	It("read the filter's sort and partition keys from comma-separated lists", func() {
		c, err := streams.FromEnv(env(map[string]string{"EVENT_SOURCE_TABLE": "t", "FUNCTION_URL": "http://f", "FILTER_SORT_KEYS": "JOB, ENV,", "FILTER_PARTITION_KEYS": "CAPACITY#GLOBAL"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(c.FilterSortKeys).To(Equal([]string{"JOB", "ENV"}))
		Expect(c.FilterPartitionKeys).To(Equal([]string{"CAPACITY#GLOBAL"}))
	})

	It("expand a replica template into one URL per replica", func() {
		c, err := streams.FromEnv(env(map[string]string{"EVENT_SOURCE_TABLE": "t", "FUNCTION_URL": "http://p-reactor-{n}:8080/x", "FUNCTION_REPLICAS": "3"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(c.FunctionURLs).To(Equal([]string{"http://p-reactor-1:8080/x", "http://p-reactor-2:8080/x", "http://p-reactor-3:8080/x"}))
	})

	It("refuse values CreateEventSourceMapping refuses, naming each", func() {
		_, err := streams.FromEnv(env(map[string]string{
			"FUNCTION_URL": "http://f", "FUNCTION_REPLICAS": "2", "BATCH_SIZE": "0", "PARALLELIZATION_FACTOR": "11",
			"MAXIMUM_RECORD_AGE_IN_SECONDS": "30", "FUNCTION_RESPONSE_TYPES": "Nope", "STARTING_POSITION": "AT_TIMESTAMP",
		}))
		Expect(err).To(MatchError(And(
			ContainSubstring("FUNCTION_URL has no {n} for 2 replicas"),
			ContainSubstring("MAXIMUM_RECORD_AGE_IN_SECONDS=30"),
			ContainSubstring(`unknown response type "Nope"`),
		)))
		_, err = streams.FromEnv(env(map[string]string{"FUNCTION_URL": "http://f", "BATCH_SIZE": "0", "PARALLELIZATION_FACTOR": "11", "STARTING_POSITION": "AT_TIMESTAMP"}))
		Expect(err).To(MatchError(And(
			ContainSubstring("no stream"),
			ContainSubstring("batch size 0"),
			ContainSubstring("parallelization factor 11"),
			ContainSubstring(`starting position "AT_TIMESTAMP"`),
		)))
	})
})
