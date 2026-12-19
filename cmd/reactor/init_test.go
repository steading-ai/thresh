package main

import (
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The reactor's cold start", Label(testsupport.Unit, testsupport.Req(12), testsupport.Op("job.acquire")), func() {
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		GinkgoT().Setenv("AWS_REGION", "us-east-1")
	})

	vars := func() map[string]string {
		return map[string]string{
			"THRESH_GLOBAL_ENV_LIMIT":     "5",
			"THRESH_BACKEND":              "fake",
			"THRESH_EDGE_ENDPOINT":        "http://edge/v3",
			"THRESH_COMPACTION_QUEUE_URL": "http://sqs/q",
			"THRESH_SCHEDULING_QUEUE_URL": "http://sqs/s.fifo",
			"THRESH_EVENTS_QUEUE_URL":     "http://sqs/000000000000/thresh-events.fifo",
			"THRESH_TIMERS_QUEUE_URL":     "http://sqs/000000000000/thresh-timers",
			"THRESH_TIMERS_QUEUE_ARN":     "arn:aws:sqs:us-east-1:000000000000:thresh-timers",
			"THRESH_TIMERS_ROLE_ARN":      "arn:aws:iam::000000000000:role/thresh-timers",
			"THRESH_SCHEDULE_GROUP":       "thresh",
			"THRESH_KEY_FILE":             filepath.Join(GinkgoT().TempDir(), "signing.pem"),
		}
	}

	It("starts without writing a global counter that has its limit, though every write of it conflicts", func(ctx SpecContext) {
		db := &itemstest.BusyGlobalCounter{Limit: 5}
		fn, err := wire(ctx, nil, env(vars()), db)
		Expect(err).NotTo(HaveOccurred())
		Expect(fn.reactor).NotTo(BeNil())
		Expect(db.Writes).To(BeZero())
	})

	It("stops with the conflict when the limit is to change and every write conflicts", func(ctx SpecContext) {
		db := &itemstest.BusyGlobalCounter{Limit: 4}
		_, err := wire(ctx, nil, env(vars()), db)
		Expect(err).To(MatchError(ContainSubstring("TransactionConflict")))
		Expect(db.Writes).To(BeNumerically(">", 1))
	})
})
