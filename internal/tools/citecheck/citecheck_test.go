package main

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var labels = Label(testsupport.Unit, testsupport.Docs, testsupport.Req(36), testsupport.Req(17))

// analysis is a document with every section, each holding body.
func analysis(body string) string {
	var b strings.Builder
	b.WriteString("# Capacity\n\nThe header 1,000 needs nothing.\n\n")
	for _, s := range Sections {
		b.WriteString("## " + s + "\n\n" + body + "\n\n")
	}
	return b.String()
}

const source = "[^lambda]: Lambda quotas, <https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>, read 2026-12-08.\n"

var _ = Describe("The citation check", labels, func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("passes figures cited by a source, a report row, another document or a formula", func() {
		doc := analysis("Concurrency is 1,000 by default.[^lambda]\n\n"+
			"| Operation | Rate |\n|---|---:|\n| `job.acquire` | 1.7 a second, [Saturation](load/report.md#saturation) |\n\n"+
			"The interval is 60 seconds ([ADR 0002](adr/0002-execution-model.md)).\n\n"+
			"The edge defaults to 5 ([`cmd/edge`](../cmd/edge/main.go)).\n\n"+
			"Edge requests are `R = 1,000 × 1.2` a second.\n\n"+
			"Text with only `code 42` and no figure.\n\n"+
			"S3 and EC2 hold the logs, as ADR 0008 and R17 say.") + source
		Expect(Check(doc, []string{"saturation"})).To(BeEmpty())
	})

	It("names a figure with no source, a source with no date, a missing heading and a missing section", func() {
		doc := strings.Replace(analysis("Edge requests are 1,227 a second.\n\nSee [the report](load/report.md#nowhere) for 3.[^nodate]\n"), "## Headroom", "## Elsewhere", 1) +
			"[^nodate]: <https://aws.amazon.com/lambda/pricing/>\n"
		problems := Check(doc, []string{"saturation"})
		var why []string
		for _, p := range problems {
			why = append(why, p.Why)
		}
		Expect(why).To(ContainElements(
			"a figure with no source",
			"the report has no heading nowhere",
			"a source names no AWS page with the date it was read",
			"missing section",
		))
		Expect(problems).To(ContainElement(HaveField("Text", "Edge requests are 1,227 a second.")))
	})

	It("takes no web page but an AWS one as a source", func() {
		Expect(Check(analysis("Concurrency is 1,000 ([a blog](https://example.com/limits.md)).")+source, nil)).To(ContainElement(HaveField("Why", "a figure with no source")))
	})

	It("checks each table cell and each sentence on its own", func() {
		problems := Check(analysis("| `job.acquire` | 1.7 a second | `J = 1.67` |\n\n"+
			"Concurrency is 1,000.[^lambda] The burst is 5,000.")+source, nil)
		Expect(problems).To(HaveLen(2*len(Sections)), "two in each section")
		Expect(problems).To(ContainElements(HaveField("Text", "1.7 a second"), HaveField("Text", "The burst is 5,000.")))
	})

	It("takes no comparison for a formula, no report link without a scenario, and finds numbers spelled out", func() {
		for _, body := range []string{"Writes are 5,000 a second, `>= 4,000`.", "Reads are 12 a job ([report](load/report.md)).", "Chunks are two thirds of the writes."} {
			Expect(Check(analysis(body), []string{"saturation"})).To(ContainElement(HaveField("Why", "a figure with no source")), body)
		}
		Expect(Check(analysis("See [the report](load/report.md)."), nil)).To(ContainElement(HaveField("Why", "a link to the report names no scenario")))
	})

	It("finds a footnote with no definition", func() {
		Expect(Check(analysis("Burst is 1,000.[^missing]"), nil)).To(ContainElement(HaveField("Why", "footnote missing has no definition")))
	})

	It("makes GitHub's anchors", func() {
		Expect(Anchors("# Load report\n## Burst and drain\n### Edge operations\n### Edge operations\n")).To(Equal([]string{"load-report", "burst-and-drain", "edge-operations", "edge-operations-1"}))
	})

	It("passes docs/capacity.md", func() {
		root := filepath.Join("..", "..", "..")
		doc, err := os.ReadFile(filepath.Join(root, "docs", "capacity.md"))
		Expect(err).NotTo(HaveOccurred())
		report, err := os.ReadFile(filepath.Join(root, "docs", "load", "report.md"))
		Expect(err).NotTo(HaveOccurred())
		Expect(Check(string(doc), Anchors(string(report)))).To(BeEmpty(), "go run ./internal/tools/citecheck lists them")
	})
})
