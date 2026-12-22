package streams_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const queueURL = "http://sqs/000000000000/recovery"

var _ = Describe("delivering a batch", Label(testsupport.Unit, testsupport.Req(34), testsupport.Req(20)), func() {
	var (
		cfg streams.Config
		inv *invoker
		q   *queue
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		cfg = streams.FromMapping(defs.ReactorStream)
		cfg.OnFailureQueueURL = queueURL
		inv = &invoker{respond: ok}
		q = &queue{}
	})

	deliver := func(ctx context.Context) {
		s := streams.New(cfg, streamArn, "pk", nil, q, inv, discard)
		s.Deliver(ctx, "shard-1", records(5))
	}

	It("delivers the records, in order, in one invocation when the function succeeds", func(ctx SpecContext) {
		deliver(ctx)
		Expect(inv.Batches()).To(Equal([][]string{{seqNum(1), seqNum(2), seqNum(3), seqNum(4), seqNum(5)}}))
		Expect(q.Bodies()).To(BeEmpty())
	})

	It("resumes from the lowest record a partial failure names, and never redelivers those before it", func(ctx SpecContext) {
		inv.respond = func(_ []string) string {
			if len(inv.Batches()) == 1 {
				return `{"batchItemFailures":[{"itemIdentifier":"` + seqNum(4) + `"},{"itemIdentifier":"` + seqNum(3) + `"}]}`
			}
			return `{}`
		}
		deliver(ctx)
		Expect(inv.Batches()).To(Equal([][]string{
			{seqNum(1), seqNum(2), seqNum(3), seqNum(4), seqNum(5)},
			{seqNum(3), seqNum(4), seqNum(5)},
		}))
	})

	It("treats an empty or unknown item identifier as a failure of the whole batch", func(ctx SpecContext) {
		cfg.BisectBatchOnFunctionError = false
		for _, id := range []string{"", "999"} {
			inv = &invoker{}
			inv.respond = func([]string) string {
				if len(inv.Batches()) == 1 {
					return `{"batchItemFailures":[{"itemIdentifier":"` + id + `"}]}`
				}
				return `{}`
			}
			deliver(ctx)
			Expect(inv.Batches()).To(HaveLen(2), "identifier %q", id)
			Expect(inv.Batches()[1]).To(HaveLen(5), "identifier %q", id)
		}
	})

	It("ignores a partial response when ReportBatchItemFailures is off", func(ctx SpecContext) {
		cfg.ReportBatchItemFailures = false
		inv.respond = func([]string) string { return `{"batchItemFailures":[{"itemIdentifier":""}]}` }
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(1))
	})

	It("bisects on a function error until it isolates the failing record, then discards it after the retries", func(ctx SpecContext) {
		cfg.MaximumRetryAttempts = 2
		inv.respond = failing(seqNum(3))
		deliver(ctx)
		batches := inv.Batches()
		// The poison record alone: once after bisecting, then two retries.
		alone := 0
		for _, b := range batches {
			if len(b) == 1 && b[0] == seqNum(3) {
				alone++
			}
		}
		Expect(alone).To(Equal(3))
		delivered := map[string]bool{}
		for _, b := range batches {
			if len(b) == 1 && b[0] == seqNum(3) {
				continue
			}
			ok := true
			for _, s := range b {
				ok = ok && s != seqNum(3)
			}
			if ok {
				for _, s := range b {
					delivered[s] = true
				}
			}
		}
		Expect(delivered).To(HaveLen(4), "every other record succeeded")

		Expect(q.Bodies()).To(HaveLen(1))
		var f streams.OnFailure
		Expect(json.Unmarshal([]byte(q.Bodies()[0]), &f)).To(Succeed())
		Expect(f.RequestContext.Condition).To(Equal("RetryAttemptsExhausted"))
		Expect(f.RequestContext.FunctionArn).To(Equal("arn:aws:lambda:us-east-1:123456789012:function:reactor"))
		Expect(f.ResponseContext.FunctionError).To(Equal("Unhandled"))
		Expect(f.Version).To(Equal("1.0"))
		Expect(f.DDBStreamBatchInfo).To(Equal(streams.DDBStreamBatchInfo{
			ShardID: "shard-1", StartSequenceNumber: seqNum(3), EndSequenceNumber: seqNum(3),
			ApproximateArrivalOfFirstRecord: "2026-12-03T00:00:03Z", ApproximateArrivalOfLastRecord: "2026-12-03T00:00:03Z",
			BatchSize: 1, StreamArn: streamArn,
		}))
		// The batch, the half holding the poison, the poison alone, then
		// its two retries.
		Expect(f.RequestContext.ApproximateInvokeCount).To(Equal(5))
	})

	It("retries the whole batch without bisecting, then discards it whole", func(ctx SpecContext) {
		cfg.BisectBatchOnFunctionError = false
		cfg.MaximumRetryAttempts = 1
		inv.respond = failing(seqNum(3))
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(2))
		Expect(q.Bodies()).To(HaveLen(1))
		var f streams.OnFailure
		Expect(json.Unmarshal([]byte(q.Bodies()[0]), &f)).To(Succeed())
		Expect(f.DDBStreamBatchInfo.StartSequenceNumber).To(Equal(seqNum(1)))
		Expect(f.DDBStreamBatchInfo.EndSequenceNumber).To(Equal(seqNum(5)))
		Expect(f.DDBStreamBatchInfo.BatchSize).To(Equal(5))
		Expect(f.RequestContext.ApproximateInvokeCount).To(Equal(2))
	})

	It("discards what remains after a partial failure once the retries are spent", func(ctx SpecContext) {
		cfg.MaximumRetryAttempts = 1
		inv.respond = func(_ []string) string {
			return `{"batchItemFailures":[{"itemIdentifier":"` + seqNum(4) + `"}]}`
		}
		deliver(ctx)
		Expect(inv.Batches()).To(Equal([][]string{
			{seqNum(1), seqNum(2), seqNum(3), seqNum(4), seqNum(5)},
			{seqNum(4), seqNum(5)},
		}))
		var f streams.OnFailure
		Expect(q.Bodies()).To(HaveLen(1))
		Expect(json.Unmarshal([]byte(q.Bodies()[0]), &f)).To(Succeed())
		Expect(f.ResponseContext.FunctionError).To(BeEmpty())
		Expect(f.DDBStreamBatchInfo.StartSequenceNumber).To(Equal(seqNum(4)))
		Expect(f.DDBStreamBatchInfo.BatchSize).To(Equal(2))
	})

	It("treats the emulator's timeout reply as a function error", func(ctx SpecContext) {
		cfg.BisectBatchOnFunctionError = false
		cfg.MaximumRetryAttempts = 0
		inv.respond = func([]string) string { return "Task timed out after 1.00 seconds" }
		deliver(ctx)
		Expect(q.Bodies()).To(HaveLen(1))
		var f streams.OnFailure
		Expect(json.Unmarshal([]byte(q.Bodies()[0]), &f)).To(Succeed())
		Expect(f.ResponseContext.FunctionError).To(Equal("Unhandled"))
	})

	It("resumes after a partial failure without bisecting, even with bisect on", func(ctx SpecContext) {
		inv.respond = func([]string) string {
			if len(inv.Batches()) == 1 {
				return `{"batchItemFailures":[{"itemIdentifier":"` + seqNum(2) + `"}]}`
			}
			return `{}`
		}
		deliver(ctx)
		Expect(inv.Batches()).To(Equal([][]string{
			{seqNum(1), seqNum(2), seqNum(3), seqNum(4), seqNum(5)},
			{seqNum(2), seqNum(3), seqNum(4), seqNum(5)},
		}))
	})

	It("delivers every batch twice with redelivery fault injection", func(ctx SpecContext) {
		cfg.RedeliverOnce = true
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(2))
		Expect(inv.Batches()[0]).To(Equal(inv.Batches()[1]))
	})

	It("delivers every batch twice while the redelivery file exists, and once otherwise", func(ctx SpecContext) {
		cfg.RedeliverFile = filepath.Join(GinkgoT().TempDir(), "redeliver")
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(1))
		Expect(os.WriteFile(cfg.RedeliverFile, nil, 0o600)).To(Succeed())
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(3))
		Expect(inv.Batches()[1]).To(Equal(inv.Batches()[2]))
		Expect(os.Remove(cfg.RedeliverFile)).To(Succeed())
		deliver(ctx)
		Expect(inv.Batches()).To(HaveLen(4))
	})

	It("discards records older than the maximum record age without invoking", func(ctx SpecContext) {
		cfg.MaximumRecordAge = time.Minute
		s := streams.New(cfg, streamArn, "pk", nil, q, inv, discard)
		s.SetNow(func() time.Time { return time.Date(2026, 12, 3, 0, 1, 2, 500_000_000, time.UTC) })
		s.Deliver(ctx, "shard-1", records(5))
		Expect(inv.Batches()).To(Equal([][]string{{seqNum(3), seqNum(4), seqNum(5)}}))
		var f streams.OnFailure
		Expect(q.Bodies()).To(HaveLen(1))
		Expect(json.Unmarshal([]byte(q.Bodies()[0]), &f)).To(Succeed())
		Expect(f.RequestContext.Condition).To(Equal("RecordAgeExceeded"))
		Expect(f.DDBStreamBatchInfo.BatchSize).To(Equal(2))
	})

	It("sends the function the DynamoDBEvent shape", func(ctx SpecContext) {
		var payload []byte
		raw := &rawInvoker{fn: func(p []byte) []byte { payload = p; return []byte(`{}`) }}
		s := streams.New(cfg, streamArn, "pk", nil, q, raw, discard)
		s.Deliver(ctx, "shard-1", records(1))
		Expect(payload).To(MatchJSON(`{"Records":[{
			"awsRegion":"us-east-1","eventID":"e1","eventName":"INSERT","eventSource":"aws:dynamodb","eventVersion":"1.1",
			"eventSourceARN":"` + streamArn + `",
			"dynamodb":{"ApproximateCreationDateTime":1796256001,"Keys":{"pk":{"S":"ITEM#0"},"sk":{"S":"JOB"}},"NewImage":{"pk":{"S":"ITEM#0"},"sk":{"S":"JOB"}},
				"SequenceNumber":"` + seqNum(1) + `","SizeBytes":10,"StreamViewType":"NEW_AND_OLD_IMAGES"}}]}`))
	})
})

type rawInvoker struct{ fn func([]byte) []byte }

func (r *rawInvoker) Invoke(_ context.Context, p []byte) ([]byte, error) { return r.fn(p), nil }
