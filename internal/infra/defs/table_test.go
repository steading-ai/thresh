package defs_test

import (
	"os"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// dataModel is docs/data-model.md, relative to this package.
const dataModel = "../../../docs/data-model.md"

// section returns the lines of the "## <title>" section.
func section(doc, title string) []string {
	_, rest, found := strings.Cut(doc, "\n## "+title+"\n")
	Expect(found).To(BeTrue(), "docs/data-model.md has no %q section", title)
	if body, _, more := strings.Cut(rest, "\n## "); more {
		rest = body
	}
	return strings.Split(rest, "\n")
}

// rows returns the cells of the section's first table, header and
// separator dropped, with backticks removed.
func rows(lines []string) [][]string {
	var out [][]string
	for _, line := range lines {
		if !strings.HasPrefix(line, "|") {
			if len(out) > 0 {
				break
			}
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		for i, c := range cells {
			cells[i] = strings.TrimSpace(strings.ReplaceAll(c, "`", ""))
		}
		out = append(out, cells)
	}
	Expect(len(out)).To(BeNumerically(">", 2), "expected a table with rows")
	return out[2:]
}

func plain(s string) string { return strings.ReplaceAll(s, "`", "") }

var _ = Describe("the table definitions", Label(testsupport.Unit, testsupport.Req(12), testsupport.Req(34)), func() {
	var doc string
	BeforeEach(func() {
		data, err := os.ReadFile(dataModel)
		Expect(err).NotTo(HaveOccurred())
		doc = string(data)
	})

	It("match the documented table", func() {
		table := strings.Join(section(doc, "Table"), "\n")
		t := defs.Thresh
		Expect(table).To(ContainSubstring("Name: `" + t.Name + "`"))
		Expect(table).To(ContainSubstring("partition key `" + t.PartitionKey + "` and sort key `" + t.SortKey + "`"))
		Expect(table).To(ContainSubstring("Stream: `" + t.StreamView + "`"))
		Expect(table).To(ContainSubstring("TTL attribute: `" + t.TTLAttribute + "`"))
	})

	It("match every documented item key, in order", func() {
		var documented []defs.ItemKey
		for _, r := range rows(section(doc, "Keys")) {
			documented = append(documented, defs.ItemKey{Item: r[0], PartitionKey: r[1], SortKey: r[2]})
		}
		var defined []defs.ItemKey
		for _, k := range defs.Items {
			defined = append(defined, defs.ItemKey{Item: k.Item, PartitionKey: plain(k.PartitionKey), SortKey: plain(k.SortKey)})
		}
		Expect(defined).To(Equal(documented))
	})

	It("match every documented index, in order", func() {
		var documented []defs.Index
		for _, r := range rows(section(doc, "Indexes")) {
			documented = append(documented, defs.Index{Name: r[0], PartitionKey: r[1], SortKey: r[2]})
		}
		Expect(defs.Thresh.Indexes).To(Equal(documented))
	})

	It("give every index its own key attributes", func() {
		seen := map[string]string{defs.Thresh.PartitionKey: "table", defs.Thresh.SortKey: "table"}
		for _, ix := range defs.Thresh.Indexes {
			for _, attr := range []string{ix.PartitionKey, ix.SortKey} {
				Expect(seen).NotTo(HaveKey(attr), "%s reuses %s", ix.Name, attr)
				seen[attr] = ix.Name
			}
		}
	})
})
