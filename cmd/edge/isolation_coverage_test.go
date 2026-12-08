package main

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/compat"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The isolation suite's coverage check", Label(testsupport.Unit, "isolation", testsupport.Req(25)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	rows := isolationOperations(func() target { return target{} }, func() target { return target{} })

	It("fails when the matrix supports a job-token operation the suite has no row for", func() {
		manifest, err := compat.LoadManifest("../../docs/specs/coverage-manifest.yaml")
		Expect(err).NotTo(HaveOccurred())
		matrix, err := compat.LoadMatrix("../../docs/compatibility/matrix.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(uncovered(rows, compat.Supported(manifest, matrix, compat.JobToken))).To(BeEmpty(), "every supported operation has a row")

		By("flipping agent.pause, a job-token operation without a row, to supported in a copy of the matrix")
		raw, err := os.ReadFile("../../docs/compatibility/matrix.yaml")
		Expect(err).NotTo(HaveOccurred())
		from := "- id: agent.pause\n    disposition: inapplicable\n"
		Expect(strings.Count(string(raw), from)).To(Equal(1))
		flipped := filepath.Join(GinkgoT().TempDir(), "matrix.yaml")
		Expect(os.WriteFile(flipped, []byte(strings.Replace(string(raw), from, "- id: agent.pause\n    disposition: supported\n", 1)), 0o600)).To(Succeed())
		m, err := compat.LoadMatrix(flipped)
		Expect(err).NotTo(HaveOccurred())
		Expect(uncovered(rows, compat.Supported(manifest, m, compat.JobToken))).To(ConsistOf("agent.pause"))
	})
})
