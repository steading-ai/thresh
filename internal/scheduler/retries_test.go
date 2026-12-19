package scheduler_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Retrying a failed pass", Label(testsupport.Unit, testsupport.Req(16)), func() {
	It("tries a pass as many times as the scheduling queue receives a message before its dead-letter queue", func() {
		Expect(scheduler.MaxRetries + 1).To(Equal(defs.Scheduling.MaxReceives))
	})
})
