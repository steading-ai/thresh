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
			if strings.HasPrefix(r[3], "not an item") {
				continue
			}
			documented = append(documented, defs.ItemKey{Item: r[0], PartitionKey: r[1], SortKey: r[2]})
		}
		Expect(defs.Items).To(Equal(documented))
	})

	It("match every documented index, in order", func() {
		var documented []defs.Index
		for _, r := range rows(section(doc, "Indexes")) {
			documented = append(documented, defs.Index{Name: r[0], PartitionKey: r[1], SortKey: r[2]})
		}
		Expect(defs.Thresh.Indexes).To(Equal(documented))
	})

	It("give no two indexes the same partition and sort key, and none the table's keys", func() {
		tableKeys := []string{defs.Thresh.PartitionKey, defs.Thresh.SortKey}
		keys := map[[2]string]string{}
		for _, ix := range defs.Thresh.Indexes {
			Expect(tableKeys).NotTo(ContainElement(ix.PartitionKey), ix.Name)
			Expect(tableKeys).NotTo(ContainElement(ix.SortKey), ix.Name)
			key := [2]string{ix.PartitionKey, ix.SortKey}
			Expect(keys).NotTo(HaveKey(key), "%s has the same keys as %s", ix.Name, keys[key])
			keys[key] = ix.Name
		}
	})
})
