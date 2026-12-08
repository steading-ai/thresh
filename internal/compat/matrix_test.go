package compat_test

import (
	"os"
	"path/filepath"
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
	m, err := compat.LoadMatrix(root + "/docs/compatibility/matrix.yaml")
	Expect(err).NotTo(HaveOccurred())
	manifest, err := compat.LoadManifest(root + "/docs/specs/coverage-manifest.yaml")
	Expect(err).NotTo(HaveOccurred())
	return m, manifest
}

func entry(m compat.Matrix, id string) compat.Entry {
	GinkgoHelper()
	i := slices.IndexFunc(m.Operations, func(e compat.Entry) bool { return e.ID == id })
	Expect(i).NotTo(Equal(-1), "no entry for %s", id)
	return m.Operations[i]
}

var _ = Describe("The compatibility matrix", Label(testsupport.Unit, testsupport.Req(6)), func() {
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
		Expect(entry(m, "metadata.exists").Note).To(ContainSubstring("buildkite:git:commit"))
	})

	It("names, in each tests entry, a spec labelled with its operation", func() {
		m, _ := load()
		var listed int
		for _, e := range m.Operations {
			listed += len(e.Tests)
		}
		Expect(listed).To(BeNumerically(">", 0))
	})
})

var _ = Describe("The completeness check", Label(testsupport.Unit, testsupport.Req(6)), func() {
	It("names a tests entry whose file, description or label is missing", func() {
		m, manifest := load()
		for i := range m.Operations {
			if m.Operations[i].ID == "pipeline.upload" {
				m.Operations[i].Tests = []string{
					"internal/edge/pipelines/pipelines_test.go: teleports a pipeline",
					"internal/edge/nowhere_test.go: does anything",
					"internal/edge/metadata/metadata_test.go: answers every message without a suffix the agent retries on",
					"no separator",
				}
			}
		}
		err := compat.Check(m, manifest, root)
		Expect(err).To(MatchError(ContainSubstring("has no spec described so")))
		Expect(err).To(MatchError(ContainSubstring("nowhere_test.go")))
		Expect(err).To(MatchError(ContainSubstring("labels no spec op:pipeline.upload")))
		Expect(err).To(MatchError(ContainSubstring("isn't <spec file>: <spec description>")))
	})

	It("names an operation deleted from the matrix", func() {
		m, manifest := load()
		m.Operations = slices.DeleteFunc(m.Operations, func(e compat.Entry) bool { return e.ID == "job.finish" })
		Expect(compat.Check(m, manifest, root)).To(MatchError("job.finish: in the manifest but not the matrix"))
	})

	It("names an operation the manifest gains", func() {
		m, manifest := load()
		manifest.Operations = append(manifest.Operations, compat.Operation{ID: "jobs.teleport"})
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

	It("names a supported operation with no e2e spec, or no conformance spec", Label(testsupport.Req(7)), func() {
		m, manifest := load()
		i := slices.IndexFunc(m.Operations, func(e compat.Entry) bool { return e.ID == "metadata.get" })
		tests := m.Operations[i].Tests
		m.Operations[i].Tests = slices.DeleteFunc(slices.Clone(tests), func(t string) bool { return strings.HasPrefix(t, compat.E2EDir) })
		Expect(compat.Check(m, manifest, root)).To(MatchError(ContainSubstring("metadata.get: is supported but names no e2e spec")))
		m.Operations[i].Tests = slices.DeleteFunc(slices.Clone(tests), func(t string) bool { return !strings.HasPrefix(t, compat.E2EDir) })
		Expect(compat.Check(m, manifest, root)).To(MatchError(ContainSubstring("metadata.get: is supported but names no conformance spec")))
	})

	It("refuses a matrix field it doesn't define", func() {
		path := filepath.Join(GinkgoT().TempDir(), "matrix.yaml")
		Expect(os.WriteFile(path, []byte("operations:\n  - id: token.identity\n    tets: []\n"), 0o600)).To(Succeed())
		_, err := compat.LoadMatrix(path)
		Expect(err).To(MatchError(ContainSubstring("field tets not found")))
	})

	It("refuses a matrix out of the manifest's order", func() {
		m, manifest := load()
		m.Operations[0], m.Operations[1] = m.Operations[1], m.Operations[0]
		Expect(compat.Check(m, manifest, root)).To(MatchError("the matrix isn't in the manifest's order"))
	})
})

var _ = Describe("The supported job-token operations", Label(testsupport.Unit, testsupport.Req(25)), func() {
	It("are those the manifest lets a job token call, alone or among other kinds, that the matrix supports", func() {
		m, manifest := load()
		ops := compat.Supported(manifest, m, compat.JobToken)
		Expect(ops).To(ContainElements("job.start", "job.finish", "agent.stop", "metadata.set", "cache.entry.peek"), "a list of kinds counts")
		Expect(ops).NotTo(ContainElement("agent.pause"), "an inapplicable operation")
		Expect(ops).NotTo(ContainElement("repository.access_token"), "a third-party operation")
		Expect(ops).NotTo(ContainElement("agent.connect"), "an agent-token operation")
	})
})
