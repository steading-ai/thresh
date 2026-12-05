package defs_test

import (
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The job-runner role", Label(testsupport.Unit, testsupport.Req(28)), func() {
	It("is the one compose.yaml's edge serves sessions of, over the gateway's HTTPS", func() {
		data, err := os.ReadFile("../../../compose.yaml")
		Expect(err).NotTo(HaveOccurred())
		var doc struct {
			Services map[string]struct {
				Environment map[string]string `yaml:"environment"`
			} `yaml:"services"`
		}
		Expect(yaml.Unmarshal(data, &doc)).To(Succeed())
		edge := doc.Services["edge"].Environment
		Expect(edge).To(HaveKeyWithValue("THRESH_WORKLOAD_ROLE_ARN", defs.JobRunner.ARN(defs.LocalAccount)))
		Expect(edge).To(HaveKeyWithValue("THRESH_WORKLOAD_CREDENTIALS_URL", "https://shim-gateway"+doc.Services["shim-gateway"].Environment["SHIM_TLS_LISTEN"]+"/env/credentials"))
	})
})
