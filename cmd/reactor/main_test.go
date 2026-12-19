package main

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// env is a lookup over vars, as os.LookupEnv.
func env(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := vars[k]; return v, ok }
}

var _ = Describe("The reactor's configuration", Label(testsupport.Unit, testsupport.Req(12), testsupport.Op("job.acquire")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	required := func() map[string]string {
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
		}
	}

	It("loads with the global limit, a backend and the edge endpoint", func() {
		s, limit, err := load(nil, env(required()))
		Expect(err).NotTo(HaveOccurred())
		Expect(limit).To(Equal(5))
		Expect(s.EnvLifetime).To(Equal(14400))
		Expect(s.TokenTTL).To(Equal(600))
		Expect(s.TriggerDepth).To(Equal(build.DefaultTriggerDepth))
	})

	It("keeps its schedules in the group THRESH_SCHEDULE_GROUP names, and refuses to start without one", func() {
		vars := required()
		vars["THRESH_SCHEDULE_GROUP"] = "thresh-stead"
		s, _, err := load(nil, env(vars))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.ScheduleGroup).To(Equal("thresh-stead"))
		delete(vars, "THRESH_SCHEDULE_GROUP")
		_, _, err = load(nil, env(vars))
		Expect(err).To(MatchError(ContainSubstring("THRESH_SCHEDULE_GROUP is required")), "not the account's default group")
	})

	It("refuses to start without THRESH_GLOBAL_ENV_LIMIT, before reaching anything", func(ctx SpecContext) {
		vars := required()
		delete(vars, "THRESH_GLOBAL_ENV_LIMIT")
		_, err := wire(ctx, nil, env(vars), nil)
		Expect(err).To(MatchError(ContainSubstring("THRESH_GLOBAL_ENV_LIMIT is required")))
	})

	DescribeTable("refuses the ec2 backend without its network and identity",
		func(missing string) {
			vars := required()
			vars["THRESH_BACKEND"], vars["THRESH_RUN_ID"] = "ec2", "thresh-stead"
			vars["THRESH_EC2_SUBNET_IDS"], vars["THRESH_EC2_SECURITY_GROUP_ID"] = "subnet-1,subnet-2", "sg-1"
			vars["THRESH_EC2_INSTANCE_PROFILE_ARN"] = "arn:aws:iam::000000000000:instance-profile/thresh-stead-environment"
			s, _, err := load(nil, env(vars))
			Expect(err).NotTo(HaveOccurred())
			Expect(s.EC2Subnets).To(Equal([]string{"subnet-1", "subnet-2"}))
			Expect(s.EC2Agent).To(Equal(AgentVersion))
			delete(vars, missing)
			_, _, err = load(nil, env(vars))
			Expect(err).To(MatchError(ContainSubstring(missing)))
		},
		Entry(nil, "THRESH_EC2_SUBNET_IDS"),
		Entry(nil, "THRESH_EC2_SECURITY_GROUP_ID"),
		Entry(nil, "THRESH_EC2_INSTANCE_PROFILE_ARN"),
	)

	It("refuses the ec2 backend a deployment name too long for its launch template's client token", func() {
		vars := required()
		vars["THRESH_BACKEND"], vars["THRESH_RUN_ID"] = "ec2", strings.Repeat("x", fleet.MaxDeployment)
		vars["THRESH_EC2_SUBNET_IDS"], vars["THRESH_EC2_SECURITY_GROUP_ID"] = "subnet-1", "sg-1"
		vars["THRESH_EC2_INSTANCE_PROFILE_ARN"] = "arn:aws:iam::000000000000:instance-profile/p"
		_, _, err := load(nil, env(vars))
		Expect(err).NotTo(HaveOccurred())
		vars["THRESH_RUN_ID"] += "x"
		_, _, err = load(nil, env(vars))
		Expect(err).To(MatchError(ContainSubstring("at most 47 characters")))
	})

	DescribeTable("refuses to start misconfigured",
		func(key, value, message string) {
			vars := required()
			if value == "" {
				delete(vars, key)
			} else {
				vars[key] = value
			}
			_, _, err := load(nil, env(vars))
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("a limit below 1", "THRESH_GLOBAL_ENV_LIMIT", "0", "at least 1"),
		Entry("no backend", "THRESH_BACKEND", "", "THRESH_BACKEND must be ec2, local or fake"),
		Entry("an unknown backend", "THRESH_BACKEND", "ecs", "THRESH_BACKEND must be ec2, local or fake"),
		Entry("local without a run ID", "THRESH_BACKEND", "local", "THRESH_RUN_ID"),
		Entry("ec2 without a run ID", "THRESH_BACKEND", "ec2", "the ec2 backend requires THRESH_RUN_ID"),
		Entry("no edge endpoint", "THRESH_EDGE_ENDPOINT", "", "THRESH_EDGE_ENDPOINT is required"),
		Entry("a lifetime that isn't positive", "THRESH_ENV_LIFETIME_SECONDS", "0", "env_lifetime_seconds must be positive"),
		Entry("a trigger depth limit that isn't positive", "THRESH_TRIGGER_DEPTH_LIMIT", "0", "trigger_depth_limit must be positive"),
		Entry("a negative trigger depth limit", "THRESH_TRIGGER_DEPTH_LIMIT", "-1", "trigger_depth_limit must be positive"),
		Entry("a lifetime past the longest a job may run", "THRESH_ENV_LIFETIME_SECONDS", "14401", "over the longest a job may run, 14400"),
		Entry("no compaction queue", "THRESH_COMPACTION_QUEUE_URL", "", "THRESH_COMPACTION_QUEUE_URL is required"),
		Entry("no scheduling queue", "THRESH_SCHEDULING_QUEUE_URL", "", "THRESH_SCHEDULING_QUEUE_URL is required"),
		Entry("no events queue", "THRESH_EVENTS_QUEUE_URL", "", "THRESH_EVENTS_QUEUE_URL is required"),
		Entry("no timers queue", "THRESH_TIMERS_QUEUE_URL", "", "THRESH_TIMERS_QUEUE_URL"),
		Entry("no timers queue ARN", "THRESH_TIMERS_QUEUE_ARN", "", "THRESH_TIMERS_QUEUE_ARN"),
		Entry("no role for Scheduler", "THRESH_TIMERS_ROLE_ARN", "", "THRESH_TIMERS_ROLE_ARN"),
		Entry("a schedule group Scheduler can't name", "THRESH_SCHEDULE_GROUP", "thresh stead", "THRESH_SCHEDULE_GROUP"),
		Entry("a schedule group over 64 characters", "THRESH_SCHEDULE_GROUP", strings.Repeat("g", 65), "THRESH_SCHEDULE_GROUP"),
	)
})
