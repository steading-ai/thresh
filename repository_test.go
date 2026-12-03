package thresh_test

import (
	"os"
	"os/exec"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"golang.org/x/mod/modfile"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// steadingReplaces returns each replace directive in the go.mod data that
// replaces a github.com/steading-ai module, as written.
func steadingReplaces(data []byte) ([]string, error) {
	f, err := modfile.Parse("go.mod", data, nil)
	if err != nil {
		return nil, err
	}
	var found []string
	for _, r := range f.Replace {
		if strings.HasPrefix(r.Old.Path, "github.com/steading-ai/") {
			found = append(found, "replace "+r.Old.String()+" => "+r.New.String())
		}
	}
	return found, nil
}

// Thresh reaches Workshop only at released versions through the file
// proxy (docs/development.md, "Updating Workshop").
var _ = Describe("the module", Label(testsupport.Unit), func() {
	It("replaces no github.com/steading-ai module", func() {
		data, err := os.ReadFile("go.mod")
		Expect(err).NotTo(HaveOccurred())
		found, err := steadingReplaces(data)
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeEmpty(), "go.mod replaces a Steading module; release it through Workshop instead (docs/development.md, \"Updating Workshop\")")
	})

	It("is no part of a workspace", func() {
		Expect("go.work").NotTo(BeAnExistingFile(), "remove go.work; Workshop is consumed only at released versions (docs/development.md, \"Updating Workshop\")")
		// go env GOWORK names the go.work Go would use, found in a parent
		// directory or set in the environment, or prints nothing or off.
		out, err := exec.Command("go", "env", "GOWORK").Output()
		Expect(err).NotTo(HaveOccurred())
		Expect(strings.TrimSpace(string(out))).To(Or(BeEmpty(), Equal("off")), "Go would use this workspace; remove it or set GOWORK=off (docs/development.md, \"Updating Workshop\")")
	})

	It("names a replace of a Steading module, in either form, and ignores others", func() {
		found, err := steadingReplaces([]byte(`module example.com/m

replace github.com/steading-ai/workshop => ../workshop

replace (
	github.com/steading-ai/other v0.1.0 => example.com/fork v0.2.0
	golang.org/x/mod => ../mod
)
`))
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(Equal([]string{
			"replace github.com/steading-ai/workshop => ../workshop",
			"replace github.com/steading-ai/other@v0.1.0 => example.com/fork@v0.2.0",
		}))
	})
})
