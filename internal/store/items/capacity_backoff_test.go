package items_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The backoff of transactions on the capacity counters", Label(testsupport.Unit, testsupport.Req(12)), func() {
	It("starts at 20 ms and doubles, capped at 500 ms", func() {
		var waits []time.Duration
		for attempt := 1; attempt <= items.CapacityRetries+4; attempt++ {
			waits = append(waits, items.CapacityWait(attempt))
		}
		ms := time.Millisecond
		Expect(waits).To(Equal([]time.Duration{20 * ms, 40 * ms, 80 * ms, 160 * ms, 320 * ms, 500 * ms, 500 * ms, 500 * ms, 500 * ms, 500 * ms, 500 * ms, 500 * ms}))
		Expect(items.CapacityWait(1 << 20)).To(Equal(500 * ms))
	})

	It("waits about 2 s at most over every retry, well inside the reactor's and the scheduler's timeouts", func() {
		var total time.Duration
		for attempt := 1; attempt <= items.CapacityRetries; attempt++ {
			total += items.CapacityWait(attempt)
		}
		Expect(total).To(Equal(2120 * time.Millisecond))
		Expect(total).To(BeNumerically("<", time.Duration(defs.DefaultFunctionTimeout)*time.Second/10))
		Expect(total).To(BeNumerically("<", time.Duration(defs.SchedulerTimeout)*time.Second/10))
	})

	It("draws each wait with full jitter, below its bound", func() {
		for attempt := 1; attempt <= items.CapacityRetries; attempt++ {
			bound := items.CapacityWait(attempt)
			seen := map[time.Duration]bool{}
			for range 200 {
				d := items.CapacityDelay(attempt)
				Expect(d).To(BeNumerically(">=", 0))
				Expect(d).To(BeNumerically("<", bound))
				seen[d] = true
			}
			Expect(len(seen)).To(BeNumerically(">", 1), "attempt %d's waits vary", attempt)
		}
	})
})
