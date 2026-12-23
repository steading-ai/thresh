package nativecli

import (
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the MCP server's tools", Label(testsupport.Unit, testsupport.Req(29)), func() {
	It("leaves out list_job_errors, which the API doesn't serve yet", func() {
		s, err := Server(&Connection{env: func(string) string { return "" }}, "", nil)
		Expect(err).NotTo(HaveOccurred())
		var described struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		}
		Expect(json.Unmarshal(s.Describe(), &described)).To(Succeed())
		var names []string
		for _, t := range described.Tools {
			names = append(names, t.Name)
		}
		Expect(names).To(ContainElements("get_log", "list_annotations"))
		Expect(names).NotTo(ContainElement("list_job_errors"))
	})
})
