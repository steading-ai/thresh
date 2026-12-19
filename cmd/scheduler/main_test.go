package main

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/exec/local"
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
		s, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo", "THRESH_BACKEND", "fake", "THRESH_SCHEDULE_GROUP", "thresh"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Table).To(Equal(defs.Thresh.Name))
		Expect(s.Aging).To(Equal(int(scheduler.DefaultAging)))
		Expect(s.DeadLetterQueue).To(Equal(defs.SchedulingDLQ.Name))
	})

	It("takes the dead-letter queue's name a deployment renames it to", func() {
		s, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo", "THRESH_BACKEND", "fake", "THRESH_DEAD_LETTER_QUEUE", "deploy-scheduling-dlq.fifo", "THRESH_SCHEDULE_GROUP", "thresh"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.DeadLetterQueue).To(Equal("deploy-scheduling-dlq.fifo"))
	})

	It("caps a pass at the Burst of each backend it may be configured with", Label(testsupport.Req(19)), func() {
		Expect(limits).To(Equal(map[string]exec.Limits{ec2.Name: ec2.DefaultLimits, "local": local.DefaultLimits, "fake": fake.DefaultLimits}))
		for name, l := range limits {
			Expect(l.Burst).To(BeNumerically(">", 0), name)
		}
	})

	It("keeps its schedules in the group THRESH_SCHEDULE_GROUP names", func() {
		s, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_BACKEND", "fake", "THRESH_SCHEDULE_GROUP", "thresh-stead"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.ScheduleGroup).To(Equal("thresh-stead"))
	})

	DescribeTable("refuses to start",
		func(getenv func(string) string, want string) {
			_, err := load(nil, getenv)
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		Entry("without the scheduling queue", env("THRESH_BACKEND", "fake"), "THRESH_SCHEDULING_QUEUE_URL is required"),
		Entry("with an aging threshold that isn't positive", env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_BACKEND", "fake", "THRESH_AGING_ROUNDS", "0"), "aging_rounds must be positive"),
		Entry("without a backend, whose Burst caps a pass", Label(testsupport.Req(19)), env("THRESH_SCHEDULING_QUEUE_URL", "q"), "THRESH_BACKEND must be ec2, local or fake"),
		Entry("with an unknown backend", env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_BACKEND", "ecs"), "THRESH_BACKEND must be ec2, local or fake"),
		Entry("without a schedule group, rather than share the account's default group", env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_BACKEND", "fake"), "THRESH_SCHEDULE_GROUP is required"),
		Entry("with a schedule group Scheduler can't name", env("THRESH_SCHEDULING_QUEUE_URL", "q", "THRESH_BACKEND", "fake", "THRESH_SCHEDULE_GROUP", "thresh/stead"), "THRESH_SCHEDULE_GROUP"),
	)
})
