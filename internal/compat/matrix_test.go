package compat_test

import (
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/compat"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const root = "../.."

func load() (compat.Matrix, compat.Manifest) {
	GinkgoHelper()
	var m compat.Matrix
	var manifest compat.Manifest
	Expect(compat.Load(root+"/docs/compatibility/matrix.yaml", &m)).To(Succeed())
	Expect(compat.Load(root+"/docs/specs/coverage-manifest.yaml", &manifest)).To(Succeed())
	return m, manifest
}

func entry(m compat.Matrix, id string) compat.Entry {
	GinkgoHelper()
	i := slices.IndexFunc(m.Operations, func(e compat.Entry) bool { return e.ID == id })
	Expect(i).NotTo(Equal(-1), "no entry for %s", id)
	return m.Operations[i]
}

var _ = Describe("The compatibility matrix", Label(testsupport.Unit, testsupport.Req(6), testsupport.Req(7)), func() {
	It("answers every operation of the manifest, in order, with a valid entry", func() {
		m, manifest := load()
		Expect(m.Operations).To(HaveLen(55))
		Expect(compat.Check(m, manifest, root)).To(Succeed())
	})

	It("excludes dispatch, finds pause and resume inapplicable, and supports the cache registry and entries", func() {
		m, manifest := load()
		Expect(entry(m, "dispatch.stream_pings").Disposition).To(Equal("excluded"))
		Expect(entry(m, "job.accept").Disposition).To(Equal("excluded"))
		Expect(entry(m, "agent.pause").Disposition).To(Equal("inapplicable"))
		Expect(entry(m, "agent.resume").Disposition).To(Equal("inapplicable"))
		for _, id := range manifest.IDs() {
			if strings.HasPrefix(id, "cache.registry.") || strings.HasPrefix(id, "cache.entry.") {
				Expect(entry(m, id).Disposition).To(Equal("supported"), id)
			}
		}
		Expect(entry(m, "metadata.exists").Note).To(ContainSubstring("45 s"))
	})

	It("leaves every tests list for its owner to fill", func() {
		m, _ := load()
		for _, e := range m.Operations {
			Expect(e.Tests).To(BeEmpty(), e.ID)
		}
	})
})

var _ = Describe("The completeness check", Label(testsupport.Unit, testsupport.Req(6)), func() {
	It("names an operation deleted from the matrix", func() {
		m, manifest := load()
		m.Operations = slices.DeleteFunc(m.Operations, func(e compat.Entry) bool { return e.ID == "job.finish" })
		Expect(compat.Check(m, manifest, root)).To(MatchError("job.finish: in the manifest but not the matrix"))
	})

	It("names an operation the manifest gains", func() {
		m, manifest := load()
		manifest.Operations = append(manifest.Operations, struct {
			ID string `yaml:"id"`
		}{ID: "jobs.teleport"})
		Expect(compat.Check(m, manifest, root)).To(MatchError("jobs.teleport: in the manifest but not the matrix"))
	})

	It("names an entry the manifest doesn't list", func() {
		m, manifest := load()
		m.Operations = append(m.Operations, compat.Entry{ID: "jobs.teleport", Disposition: "supported", Milestone: "M1", Owner: "t-x"})
		Expect(compat.Check(m, manifest, root)).To(MatchError("jobs.teleport: not an operation of the manifest"))
	})

	DescribeTable("refuses an invalid entry",
		func(change func(*compat.Entry), want string) {
			m, manifest := load()
			i := slices.IndexFunc(m.Operations, func(e compat.Entry) bool { return e.ID == "job.accept" })
			change(&m.Operations[i])
			Expect(compat.Check(m, manifest, root)).To(MatchError(ContainSubstring("job.accept: " + want)))
		},
		Entry("a disposition outside the set", func(e *compat.Entry) { e.Disposition = "maybe" }, `disposition "maybe" isn't one of`),
		Entry("no reason for a non-supported entry", func(e *compat.Entry) { e.Reason = "" }, "is excluded but gives no reason"),
		Entry("a reason citing no spec", func(e *compat.Entry) { e.Reason = "because" }, "reason cites no docs/specs/ file"),
		Entry("a reason citing a missing spec", func(e *compat.Entry) { e.Reason = "see docs/specs/099-nothing.md" }, "reason cites docs/specs/099-nothing.md, which doesn't exist"),
		Entry("no owner", func(e *compat.Entry) { e.Owner = "" }, "has no owner"),
		Entry("a milestone outside M1 to M5", func(e *compat.Entry) { e.Milestone = "M9" }, `milestone "M9" isn't M1 to M5`),
	)

	It("refuses a matrix out of the manifest's order", func() {
		m, manifest := load()
		m.Operations[0], m.Operations[1] = m.Operations[1], m.Operations[0]
		Expect(compat.Check(m, manifest, root)).To(MatchError("the matrix isn't in the manifest's order"))
	})
})
