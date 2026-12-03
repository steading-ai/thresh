package main

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var labels = Label(testsupport.Unit, testsupport.Req(10), testsupport.Req(17), testsupport.Op("logs.chunk.upload"))

var _ = Describe("The cost model", labels, func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("is what ADR 0008 carries", func() {
		doc, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "adr", "0008-log-storage.md"))
		Expect(err).NotTo(HaveOccurred())
		const begin, end = "<!-- logcost: the output of go run ./internal/tools/logcost -->\n", "<!-- end of logcost output -->"
		s := string(doc)
		i, j := strings.Index(s, begin), strings.Index(s, end)
		Expect(i).To(BeNumerically(">=", 0))
		Expect(j).To(BeNumerically(">", i))
		var out strings.Builder
		Expect(Write(&out, Workload)).To(Succeed())
		Expect(s[i+len(begin):j]).To(Equal("\n"+out.String()), "run go run ./internal/tools/logcost and paste its output between the ADR's markers")
	})

	It("sums tiers at their boundaries", func() {
		tiers := []tier{{0, 2}, {10, 1}}
		Expect(tiered(5, tiers)).To(Equal(10.0))
		Expect(tiered(10, tiers)).To(Equal(20.0))
		Expect(tiered(15, tiers)).To(Equal(25.0))
		Expect(tiered(0, tiers)).To(Equal(0.0))
	})

	It("splits a chunk over 400 KB into items, and bills writes by the kilobyte", func() {
		Expect(itemsFor(100*kib, 200)).To(Equal(1.0))
		Expect(itemsFor(1024*kib, 200)).To(Equal(3.0))
		Expect(wru(1024)).To(Equal(1.0))
		Expect(wru(1025)).To(Equal(2.0))
	})

	It("costs the hybrid as the cheaper of its two paths at sizes outside the band between the inline limit and the crossover", func() {
		for size := 256.0; size <= 2048*kib; size *= 2 {
			l := Load{Rate: 200, Bytes: size}
			hybridCost := Total(hybrid(l, Workload))
			Expect(hybridCost).To(BeNumerically("<=", Total(dynamoItems(l, Workload))), "at %v bytes", size)
			Expect(hybridCost).To(BeNumerically("<=", Total(s3Objects(l, Workload))), "at %v bytes", size)
		}
	})

	It("puts the inline limit at or below the crossover", func() {
		Expect(Workload.InlineMax).To(BeNumerically("<=", Crossover(Workload)))
	})

	It("prices idle as storage alone, the same for every candidate", func() {
		for _, c := range Candidates {
			Expect(Total(c.Bill(Load{Rate: 0, Bytes: 100 * kib}, Workload))).To(BeZero(), c.Name)
		}
		Expect(Idle(100)).To(BeNumerically("~", 2.30, 0.001))
	})
})
