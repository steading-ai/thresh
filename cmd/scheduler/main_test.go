package main

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the scheduler's configuration", Label(testsupport.Unit, testsupport.Req(17)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	env := func(kv ...string) func(string) string {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) string { return m[k] }
	}

	It("names the store's table and the default aging threshold", func() {
		s, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Table).To(Equal(defs.Thresh.Name))
		Expect(s.Aging).To(Equal(int(scheduler.DefaultAging)))
	})

	DescribeTable("refuses to start",
		func(getenv func(string) string, want string) {
			_, err := load(nil, getenv)
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		Entry("without the scheduling queue", env(), "THRESH_SCHEDULING_QUEUE_URL is required"),
		Entry("with an aging threshold that isn't positive", env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_AGING_ROUNDS", "0"), "aging_rounds must be positive"),
	)
})
