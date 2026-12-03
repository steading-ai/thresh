package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// The fixture module is testdata/repo. Each directory of testdata/bad is
// a package of one bad label, copied into a copy of the fixture as bad/.
// Fixture Go files and go.mod are stored with the suffix .txt, so the
// module's own tools leave them alone, and copied without it.

// fixture copies testdata/repo, and the bad package c unless it is "",
// into a new directory, and returns it.
func fixture(c string) string {
	GinkgoHelper()
	root := GinkgoT().TempDir()
	copyFixture(filepath.Join("testdata", "repo"), root)
	if c != "" {
		copyFixture(filepath.Join("testdata", "bad", c), filepath.Join(root, "bad"))
	}
	return root
}

func copyFixture(from, to string) {
	GinkgoHelper()
	Expect(filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		dst := filepath.Join(to, strings.TrimSuffix(rel, ".txt"))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})).To(Succeed())
}

// tracereq runs the command and returns its status, stdout and stderr.
func tracereq(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	status := run(args, &stdout, &stderr)
	return status, stdout.String(), stderr.String()
}

// at returns file:line for the line of the fixture file under root that
// holds marker.
func at(root, file, marker string) string {
	GinkgoHelper()
	b, err := os.ReadFile(filepath.Join(root, file))
	Expect(err).NotTo(HaveOccurred())
	for i, line := range strings.Split(string(b), "\n") {
		if strings.Contains(line, marker) {
			return fmt.Sprintf("%s:%d", file, i+1)
		}
	}
	Fail(file + " has no line holding " + marker)
	return ""
}

func report(root string) Coverage {
	GinkgoHelper()
	status, out, errOut := tracereq("-root", root, "-o", "json")
	Expect(status).To(Equal(0), errOut)
	var rep Coverage
	Expect(json.Unmarshal([]byte(out), &rep)).To(Succeed(), out)
	return rep
}

func coveredBy(rep Coverage, id string) []string {
	GinkgoHelper()
	for _, i := range rep.IDs {
		if i.ID == id {
			return i.CoveredBy
		}
	}
	Fail("the report has no " + id)
	return nil
}

var _ = Describe("tracereq", Label(testsupport.Unit, testsupport.Req(37)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	const specs = "specs/specs_test.go"
	var root string
	BeforeEach(func() { root = fixture("") })

	It("credits a container's label to every spec inside it", func() {
		Expect(coveredBy(report(root), "R1")).To(Equal([]string{at(root, specs, "spec: inherited"), at(root, specs, "spec: nested")}))
	})

	It("reads labels on an It, an Entry, in package-level variables, and from a package named unlike its directory", func() {
		rep := report(root)
		Expect(coveredBy(rep, "job.acquire")).To(Equal([]string{at(root, specs, "spec: operation")}))
		Expect(coveredBy(rep, "R2")).To(Equal([]string{at(root, specs, "spec: held")}))
		Expect(coveredBy(rep, "job.finish")).To(Equal([]string{at(root, specs, "spec: finish"), at(root, specs, "spec: helper")}))
		Expect(coveredBy(rep, "R3")).To(Equal([]string{at(root, specs, "spec: entry")}))
	})

	It("reads a suite declared outside a test file, with local labels and append, and ignores a method named Describe", func() {
		rep := report(root)
		Expect(coveredBy(rep, "agent.pause")).To(Equal([]string{at(root, "shared/shared.go", "spec: shared")}))
		Expect(coveredBy(rep, "R4")).To(BeEmpty())
	})

	It("lists the uncovered requirements and supported operations, crediting nothing to a pending spec, a Pending decorator or a pending container", func() {
		rep := report(root)
		Expect(rep.Uncovered).To(Equal([]string{"R4"}))
		Expect(rep.Problems).To(BeEmpty())
	})

	It("credits a table's labels to the table when its entries are declared outside it", func() {
		Expect(coveredBy(report(root), "R5")).To(Equal([]string{at(root, specs, "spec: table")}))
	})

	It("leaves a nested module alone", func() {
		Expect(report(root).Problems).To(BeEmpty())
	})

	It("names the file it can't parse", func() {
		Expect(os.WriteFile(filepath.Join(root, "specs", "broken.go"), []byte("package specs_test\nfunc {"), 0o644)).To(Succeed())
		status, _, errOut := tracereq("-root", root)
		Expect(status).To(Equal(2))
		Expect(errOut).To(ContainSubstring("can't parse " + filepath.Join(root, "specs", "broken.go")))
	})

	It("lists a Label argument it can't evaluate", func() {
		Expect(report(root).Unresolved).To(Equal([]string{at(root, specs, "label: unresolved")}))
		_, out, _ := tracereq("-root", root)
		Expect(out).To(ContainSubstring("neither checked nor credited: " + at(root, specs, "label: unresolved")))
	})

	It("passes with uncovered IDs, and fails with -strict, naming them", func() {
		status, _, _ := tracereq("-root", root, "-q")
		Expect(status).To(Equal(0))
		status, out, errOut := tracereq("-root", root, "-q", "-strict")
		Expect(status).To(Equal(1))
		Expect(out).To(BeEmpty())
		Expect(errOut).To(Equal("tracereq: no spec covers R4\n"))
	})

	It("prints a table marking what is uncovered", func() {
		status, out, _ := tracereq("-root", root)
		Expect(status).To(Equal(0))
		Expect(out).To(MatchRegexp(`(?m)^R4\s+requirement\s+UNCOVERED\s*$`))
		Expect(out).To(MatchRegexp(`(?m)^agent\.pause\s+operation \(inapplicable\)\s+covered\s+shared/shared\.go:\d+$`))
		Expect(out).To(ContainSubstring("4 of 5 requirements and 2 of 2 supported operations have a spec."))
	})

	DescribeTable("fails on a bad label, naming its file, line and ID",
		func(c, want string) {
			root := fixture(c)
			status, _, errOut := tracereq("-root", root, "-q")
			Expect(status).To(Equal(1))
			Expect(errOut).To(Equal(at(root, "bad/bad_test.go", "spec: bad") + ": " + want + "\n"))
		},
		Entry("an unknown requirement", "unknown_requirement",
			`unknown requirement R99 in label "req:R99": docs/requirements.md has no R99`),
		Entry("an unknown operation", "unknown_operation",
			`unknown operation job.teleport in label "op:job.teleport": docs/compatibility/matrix.yaml has no job.teleport`),
		Entry("a malformed requirement", "malformed",
			`malformed label "req:12": a requirement label is req:R<n>`),
		Entry("a typo, the letter O for a zero", "typo",
			`malformed label "req:R1O": a requirement label is req:R<n>`),
	)

	DescribeTable("tells a label to check from one to leave alone",
		func(v, kind string) { Expect(prefix(v)).To(Equal(kind)) },
		Entry(nil, "req:R1", "req"),
		Entry(nil, "Req:R1", "req"),
		Entry(nil, "req-R1", "req"),
		Entry(nil, "op:job.acquire", "op"),
		Entry(nil, "unit", ""),
		Entry(nil, "operator", ""),
		Entry(nil, "required", ""),
	)

	It("refuses an unknown output format", func() {
		status, _, errOut := tracereq("-root", root, "-o", "xml")
		Expect(status).To(Equal(2))
		Expect(errOut).To(ContainSubstring("-o is table or json"))
	})
})
