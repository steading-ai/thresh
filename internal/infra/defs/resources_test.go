package defs_test

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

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

	It("give every function an entry point under cmd/ and at least one local replica", func() {
		for _, f := range defs.Functions {
			Expect("../../../cmd/" + f.Name).To(BeADirectory())
			Expect(f.LocalReplicas).To(BeNumerically(">=", 1), f.Name)
		}
	})

	It("name at least one bucket", func() {
		Expect(defs.Buckets).NotTo(BeEmpty())
	})
})
