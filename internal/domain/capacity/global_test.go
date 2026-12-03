package capacity_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the global limit", Label(testsupport.Unit, testsupport.Req(12)), func() {
	lookup := func(v string, ok bool) func(string) (string, bool) {
		return func(string) (string, bool) { return v, ok }
	}

	It("is read from THRESH_GLOBAL_ENV_LIMIT", func() {
		Expect(capacity.GlobalLimit(lookup("5", true))).To(Equal(5))
	})

	DescribeTable("is refused unless it is a whole number of at least 1",
		func(v string, ok bool) {
			_, err := capacity.GlobalLimit(lookup(v, ok))
			Expect(err).To(MatchError(ContainSubstring(capacity.GlobalLimitVar)))
		},
		Entry("unset", "", false),
		Entry("empty", "", true),
		Entry("zero", "0", true),
		Entry("negative", "-1", true),
		Entry("not a number", "five", true),
	)
})
