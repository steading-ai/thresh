package synthetic_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The delays docs/specs/014-error-handling-and-reliability.md tabulates,
// "Retry matrix" and the strategy table under it.
var _ = Describe("The agent's retry delays", Label(testsupport.Unit, testsupport.Req(36)), func() {
	within := func(lo, hi float64) OmegaMatcher {
		return And(HaveField("Min", BeNumerically(">=", lo)), HaveField("Max", BeNumerically("<", hi)))
	}

	It("waits 1, 2, 4, 8, 16, 32 s between start's attempts", Label(testsupport.Op("job.start")), func() {
		d := synthetic.Delays("start", 6)
		for i, want := range []float64{1, 2, 4, 8, 16, 32} {
			Expect(d[i]).To(Equal(synthetic.Range{Min: want, Max: want}), "after %d failures", i+1)
		}
	})

	It("waits [0,6), [1,7), [3,9) s and on between acquire's attempts", Label(testsupport.Op("job.acquire")), func() {
		d := synthetic.Delays("acquire", 6)
		for i, lo := range []float64{0, 1, 3, 7, 15, 31} {
			Expect(d[i]).To(within(lo, lo+6), "after %d failures", i+1)
		}
	})

	It("waits in [limit/2, limit) between register's attempts, the limit doubling from 2 s to 30 s", Label(testsupport.Op("agent.register")), func() {
		d := synthetic.Delays("register", 6)
		for i, limit := range []float64{2, 4, 8, 16, 30, 30} {
			Expect(d[i]).To(within(limit/2, limit), "after %d failures", i+1)
		}
	})
})
