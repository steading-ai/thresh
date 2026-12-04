package e2e_test

import (
	"regexp"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var headLine = regexp.MustCompile(`head=([0-9a-f]{40})`)

var _ = Describe("Meta-data", Label(testsupport.E2E, testsupport.Req(7)), func() {
	It("hands a value from one job to another, answers a missing key's default, and keeps the checkout's commit",
		Label(testsupport.Op("metadata.set"), testsupport.Op("metadata.get"), testsupport.Op("metadata.exists")),
		func(ctx SpecContext) {
			b := submit(ctx, "metadata.yml")
			Expect(b.Jobs).To(HaveLen(2))
			var log string
			for _, j := range b.Jobs {
				if l := string(output(ctx, j.ID)); headLine.MatchString(l) {
					log = l
				}
			}
			Expect(log).NotTo(BeEmpty(), "no job printed the commit it checked out")
			Expect(b.State).To(Equal("passed"), "the reading job's log:\n%s", log)
			Expect(log).To(ContainSubstring("release=1.2.3\n"))
			Expect(log).To(ContainSubstring("missing=x\n"))
			head := headLine.FindStringSubmatch(log)[1]
			Expect(log).To(MatchRegexp(`(?s)commit-begin\s*\ncommit %s\n.*Add the fixture pipeline.*commit-end`, head))
		}, SpecTimeout(10*time.Minute))
})
