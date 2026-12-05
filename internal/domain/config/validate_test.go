package config_test

import (
	"reflect"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var template = config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}

var _ = Describe("validating operator configuration", Label(testsupport.Unit, testsupport.Req(12), testsupport.Req(13)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	Context("the global limits", func() {
		It("are equal by value, and unequal when any field differs, a spending limit of 0 from none among them", Label(testsupport.Req(18)), func() {
			g := config.GlobalLimits{Environments: 2, SpendingMicros: new(int64(0)), Version: 3}
			Expect(g.Equal(config.GlobalLimits{Environments: 2, SpendingMicros: new(int64(0)), Version: 3})).To(BeTrue(), "the same limit at another address")
			Expect(reflect.TypeFor[config.GlobalLimits]().NumField()).To(Equal(3), "Equal compares every field; compare a new one there and here")
			for _, o := range []config.GlobalLimits{
				{Environments: 3, SpendingMicros: new(int64(0)), Version: 3},
				{Environments: 2, Version: 3},
				{Environments: 2, SpendingMicros: new(int64(1)), Version: 3},
				{Environments: 2, SpendingMicros: new(int64(0)), Version: 4},
			} {
				Expect(g.Equal(o)).To(BeFalse(), "%+v", o)
				Expect(o.Equal(g)).To(BeFalse(), "%+v", o)
			}
		})

		It("accepts an environment limit with no spending limit", func() {
			Expect(config.GlobalLimits{Environments: 1}.Validate()).To(Succeed())
		})

		DescribeTable("refuses a missing or non-positive environment limit, naming the global environment limit",
			func(n int) {
				err := config.GlobalLimits{Environments: n}.Validate()
				Expect(err).To(MatchError(config.ErrInvalid))
				Expect(err).To(MatchError(ContainSubstring("global environment limit")))
			},
			Entry("missing", 0),
			Entry("negative", -3),
		)

		It("refuses a negative spending limit", func() {
			Expect(config.GlobalLimits{Environments: 1, SpendingMicros: new(int64(-1))}.Validate()).To(MatchError(ContainSubstring("spending limit")))
		})
	})

	Context("a queue", func() {
		valid := config.Queue{ClusterID: "c", Key: "linux", Template: template, Limit: 10}

		It("accepts a keyed queue of a cluster with a template", func() {
			Expect(valid.Validate()).To(Succeed())
		})

		DescribeTable("refuses",
			func(change func(*config.Queue), says string) {
				q := valid
				change(&q)
				Expect(q.Validate()).To(SatisfyAll(MatchError(config.ErrInvalid), MatchError(ContainSubstring(says))))
			},
			Entry("no cluster", func(q *config.Queue) { q.ClusterID = "" }, "needs a cluster"),
			Entry("disk past 32 bits", func(q *config.Queue) { q.Template.Resources.DiskMiB = 3_000_000_000 }, "MiB of disk"),
			Entry("a limit past 32 bits", func(q *config.Queue) { q.Limit = 1 << 31 }, "limit must be from 1"),
			Entry("a description past 1000 bytes", func(q *config.Queue) { q.Description = strings.Repeat("d", 1001) }, "description must be at most 1000 bytes"),
			Entry("an empty key", func(q *config.Queue) { q.Key = "" }, "queue key"),
			Entry("a key with a space", func(q *config.Queue) { q.Key = "big box" }, "queue key"),
			Entry("no image", func(q *config.Queue) { q.Template.Image = "" }, "needs an image"),
			Entry("a backend name with capitals", func(q *config.Queue) { q.Template.Backend = "Synthetic" }, "backend must be"),
			Entry("a negative hourly price", func(q *config.Queue) { q.Template.HourlyPriceMicros = -1 }, "hourly price"),
			Entry("an hourly price over the most", func(q *config.Queue) { q.Template.HourlyPriceMicros = config.MaxHourlyPriceMicros + 1 }, "hourly price"),
			Entry("a negative expected duration", func(q *config.Queue) { q.Template.ExpectedMinutes = -1 }, "expected duration"),
			Entry("an expected duration over a week", func(q *config.Queue) { q.Template.ExpectedMinutes = config.MaxExpectedMinutes + 1 }, "expected duration"),
			Entry("no CPU", func(q *config.Queue) { q.Template.Resources.MilliCPU = 0 }, "milli-CPU"),
			Entry("no memory", func(q *config.Queue) { q.Template.Resources.MemoryMiB = 0 }, "memory"),
			Entry("an unknown architecture", func(q *config.Queue) { q.Template.Resources.Arch = "sparc" }, "architecture"),
			Entry("a negative limit", func(q *config.Queue) { q.Limit = -1 }, "limit"),
			Entry("a queue tag", func(q *config.Queue) { q.Template.Tags = map[string]string{"queue": "other"} }, "can't set the tag queue"),
			Entry("a tag name with a space", func(q *config.Queue) { q.Template.Tags = map[string]string{"big box": "1"} }, "tag name"),
			Entry("an empty tag value", func(q *config.Queue) { q.Template.Tags = map[string]string{"os": ""} }, "tag os"),
			Entry("a wildcard tag value", func(q *config.Queue) { q.Template.Tags = map[string]string{"os": "*"} }, "tag os"),
			Entry("a tag value with =", func(q *config.Queue) { q.Template.Tags = map[string]string{"os": "a=b"} }, "tag os"),
			Entry("a tag value with a comma, which splits BUILDKITE_AGENT_TAGS", func(q *config.Queue) { q.Template.Tags = map[string]string{"os": "a,b"} }, "tag os"),
			Entry("a tag whose variable is the queue's", func(q *config.Queue) { q.Template.Tags = map[string]string{"Queue": "x"} }, "tag Queue has the variable name of tag queue"),
			Entry("two tags with one variable", func(q *config.Queue) { q.Template.Tags = map[string]string{"node.pool": "a", "node_pool": "b"} }, "tag node_pool has the variable name of tag node.pool"),
		)

		It("accepts tags", func() {
			q := valid
			q.Template.Tags = map[string]string{"os": "linux", "gpu": "a10"}
			Expect(q.Validate()).To(Succeed())
		})

		It("names every rule it breaks at once", func() {
			var verr *config.ValidationError
			Expect(config.Queue{}.Validate()).To(BeAssignableToTypeOf(verr))
			Expect(config.Queue{}.Validate().(*config.ValidationError).Problems).To(HaveLen(6))
		})
	})

	Context("a pipeline", func() {
		valid := config.Pipeline{ClusterID: "c", Slug: "web", Repository: "git://git/web.git", DefaultBranch: "main"}

		It("accepts a slugged pipeline of a cluster with a repository", func() {
			Expect(valid.Validate()).To(Succeed())
		})

		DescribeTable("refuses",
			func(change func(*config.Pipeline), says string) {
				p := valid
				change(&p)
				Expect(p.Validate()).To(SatisfyAll(MatchError(config.ErrInvalid), MatchError(ContainSubstring(says))))
			},
			Entry("no cluster", func(p *config.Pipeline) { p.ClusterID = "" }, "needs a cluster"),
			Entry("a bad slug", func(p *config.Pipeline) { p.Slug = "-web" }, "pipeline slug"),
			Entry("no repository", func(p *config.Pipeline) { p.Repository = "" }, "repository"),
			Entry("a name with surrounding space", func(p *config.Pipeline) { p.Name = " Web" }, "name must be at most"),
			Entry("steps that don't parse", func(p *config.Pipeline) { p.Steps = "steps: [{" }, "steps:"),
			Entry("steps that aren't valid", func(p *config.Pipeline) { p.Steps = "steps:\n  - {key: a, command: x}\n  - {key: a, command: y}\n" }, "steps:"),
			Entry("steps past 64 KiB", func(p *config.Pipeline) { p.Steps = strings.Repeat("s", config.MaxSteps+1) }, "steps must be at most"),
			Entry("no default branch", func(p *config.Pipeline) { p.DefaultBranch = "" }, "default branch"),
			Entry("a negative limit", func(p *config.Pipeline) { p.Limit = -2 }, "limit"),
			Entry("a priority past 32 bits", func(p *config.Pipeline) { p.Priority = 1 << 40 }, "priority"),
			Entry("a negative timeout", func(p *config.Pipeline) { p.MaximumTimeout = -1 }, "timeouts"),
			Entry("a blank OIDC audience", func(p *config.Pipeline) { p.OIDCAudiences = []string{" "} }, "OIDC audiences"),
			Entry("an OIDC audience named twice", func(p *config.Pipeline) { p.OIDCAudiences = []string{"a", "a"} }, `names OIDC audience "a" twice`),
			Entry("too many OIDC audiences", func(p *config.Pipeline) { p.OIDCAudiences = make([]string, config.MaxOIDCAudiences+1) }, "at most 100 OIDC audiences"),
		)
	})

	It("refuses a cluster with no name, or with a description past 1000 bytes", func() {
		Expect(config.Cluster{Name: " "}.Validate()).To(MatchError(ContainSubstring("cluster name")))
		Expect(config.Cluster{Name: "c", Description: strings.Repeat("d", 1001)}.Validate()).To(MatchError(ContainSubstring("description")))
	})
})
