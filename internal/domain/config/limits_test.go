package config_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the limits that apply to a pipeline on a queue", Label(testsupport.Unit, testsupport.Req(13)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("caps a pipeline whose YAML asks for 50 concurrent jobs at the queue's operator limit of 10", func() {
		linux := config.Queue{Key: "linux", Limit: 10}
		l := config.EffectiveLimits(config.Pipeline{Slug: "web"}, linux, 50)
		Expect(l.Min()).To(Equal(config.Limit(10)))
		Expect(l.Queue).To(Equal(config.Limit(10)), "YAML never touches the queue's limit")
	})

	DescribeTable("never raises the limit above the operator's",
		func(operator, declared, want config.Limit) {
			l := config.EffectiveLimits(config.Pipeline{Limit: operator}, config.Queue{}, declared)
			Expect(l.Pipeline).To(Equal(want))
			if operator > 0 {
				Expect(l.Pipeline).To(BeNumerically("<=", operator))
			}
		},
		Entry("YAML asks for more than the operator's pipeline limit", config.Limit(5), config.Limit(50), config.Limit(5)),
		Entry("YAML asks for less", config.Limit(5), config.Limit(2), config.Limit(2)),
		Entry("YAML asks for nothing", config.Limit(5), config.Limit(0), config.Limit(5)),
		Entry("no operator pipeline limit, so the YAML's own applies", config.Limit(0), config.Limit(7), config.Limit(7)),
		Entry("no limit at all", config.Limit(0), config.Limit(0), config.Limit(0)),
	)

	It("is the tightest of the queue's and the pipeline's limits", func() {
		Expect(config.EffectiveLimits(config.Pipeline{Limit: 3}, config.Queue{Limit: 10}, 0).Min()).To(Equal(config.Limit(3)))
		Expect(config.EffectiveLimits(config.Pipeline{}, config.Queue{}, 0).Min()).To(BeZero())
	})
})
