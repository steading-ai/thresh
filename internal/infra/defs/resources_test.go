package defs_test

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the queue, bucket and function definitions", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("name every FIFO queue, and only those, with .fifo", func() {
		for _, q := range defs.Queues {
			Expect(strings.HasSuffix(q.Name, ".fifo")).To(Equal(q.FIFO), q.Name)
			Expect(q.HighThroughput && !q.FIFO).To(BeFalse(), "%s: high throughput is a FIFO mode", q.Name)
		}
	})

	It("list each dead-letter queue before the queues that use it, with a receive limit", func() {
		seen := map[string]defs.Queue{}
		for _, q := range defs.Queues {
			if q.DeadLetter != "" {
				Expect(seen).To(HaveKey(q.DeadLetter), q.Name)
				Expect(seen[q.DeadLetter].FIFO).To(Equal(q.FIFO), "%s: a dead-letter queue has its source's type", q.Name)
				Expect(q.MaxReceives).To(BeNumerically(">", 0), q.Name)
			}
			seen[q.Name] = q
		}
	})

	It("give every function memory within Lambda's range, and a timeout no queue that invokes it would cut short", func() {
		// Lambda's memory is 128 to 10,240 MB, and its timeout at most 900
		// seconds (https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html).
		// A queue's visibility timeout must be at least the timeout of the
		// function its event-source mapping invokes
		// (https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html).
		timeout := map[string]int{}
		for _, f := range defs.Functions {
			Expect(f.Memory).To(BeNumerically(">=", 128), f.Name)
			Expect(f.Memory).To(BeNumerically("<=", 10240), f.Name)
			Expect(f.DeployedTimeout()).To(BeNumerically("<=", 900), f.Name)
			timeout[f.Name] = f.DeployedTimeout()
		}
		for _, m := range defs.QueueMappings {
			var q defs.Queue
			for _, c := range defs.Queues {
				if c.Name == m.Queue {
					q = c
				}
			}
			Expect(q.Name).To(Equal(m.Queue))
			visibility := q.VisibilityTimeout
			if visibility == 0 {
				visibility = defs.DefaultVisibilityTimeout
			}
			Expect(visibility).To(BeNumerically(">=", timeout[m.Function]), "%s invokes %s", m.Queue, m.Function)
		}
	})

	It("give every function an entry point under cmd/ and at least one local replica", func() {
		for _, f := range defs.Functions {
			Expect("../../../cmd/" + f.Name).To(BeADirectory())
			Expect(f.LocalReplicas).To(BeNumerically(">=", 1), f.Name)
		}
	})

	It("give a mapping's filter as Lambda's patterns over the new image's sort key and partition key, and none when it has none", func() {
		m := defs.EventSourceMapping{FilterSortKeys: []string{"JOB", "ENV"}, FilterPartitionKeys: []string{"CAPACITY#GLOBAL"}}
		got := m.FilterCriteria()
		Expect(got).To(HaveLen(2))
		Expect(got[0]).To(MatchJSON(`{"dynamodb":{"NewImage":{"sk":{"S":["JOB","ENV"]}}}}`))
		Expect(got[1]).To(MatchJSON(`{"dynamodb":{"NewImage":{"pk":{"S":["CAPACITY#GLOBAL"]}}}}`))
		Expect(defs.EventSourceMapping{}.FilterCriteria()).To(BeEmpty())
	})

	It("expire log chunk objects no sooner than their items, in whole days, on the store bucket", func() {
		items := time.Duration(defs.MaxJobRuntime)*time.Hour + logs.ExpiryMargin
		Expect(time.Duration(defs.LogChunks.Days) * 24 * time.Hour).To(BeNumerically(">=", items))
		Expect(time.Duration(defs.LogChunks.Days-1)*24*time.Hour).To(BeNumerically("<", items), "the fewest whole days that cover them")
		Expect(defs.Store.Expiry).To(ContainElement(defs.LogChunks))
		Expect(defs.LogChunks.Tagging()).To(Equal("thresh-object=log-chunk"))
	})

	It("expire cache archives no sooner than the entries naming them, in the cache bucket the jobs reach", func() {
		Expect(time.Duration(defs.CacheBlobs.Days) * 24 * time.Hour).To(BeNumerically(">=", cache.DefaultRetention+cache.UploadLifetime))
		Expect(time.Duration(defs.CacheBlobs.Days-1)*24*time.Hour).To(BeNumerically("<", cache.DefaultRetention+cache.UploadLifetime), "the fewest whole days that cover them")
		Expect(defs.Cache.Expiry).To(ConsistOf(defs.CacheBlobs))
		Expect(defs.Cache.JobReached).To(BeTrue())
		Expect(defs.Store.JobReached).To(BeFalse())
	})

	It("name at least one bucket", func() {
		Expect(defs.Buckets).NotTo(BeEmpty())
	})
})
