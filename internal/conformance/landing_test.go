package conformance_test

import (
	"os"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// landing is the landing convention every agent follows, word for word.
var landing = []string{
	"1. Branch `thresh-<node number>` from a current `main`.",
	"2. Commit small, coherent changes with conventional-commit messages.",
	"3. Run `hk check --all` and the test labels the node names until they pass.",
	"4. Rebase onto `main` and fast-forward `main` to the branch.",
	"5. Never push. Never add a remote.",
}

var _ = Describe("AGENTS.md", Label(testsupport.Unit), func() {
	It("keeps the five landing steps verbatim and in order", func() {
		data, err := os.ReadFile("../../AGENTS.md")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(data)).To(ContainSubstring("## Landing work\n\nEach unit of work is a skift node, and its number names the branch. Follow these steps exactly:\n\n" + strings.Join(landing, "\n") + "\n"))
	})
})
