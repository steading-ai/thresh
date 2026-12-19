package defs_test

import (
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The schedule group", Label(testsupport.Unit, testsupport.Req(23)), func() {
	It("is the one compose.yaml's functions, and the gateway shim that runs the api in process, keep their schedules in, and its timers shim serves", func() {
		data, err := os.ReadFile("../../../compose.yaml")
		Expect(err).NotTo(HaveOccurred())
		var doc struct {
			Services map[string]struct {
				Environment map[string]string `yaml:"environment"`
			} `yaml:"services"`
		}
		Expect(yaml.Unmarshal(data, &doc)).To(Succeed())
		for _, fn := range []string{"reactor", "scheduler", "api", "shim-gateway"} {
			Expect(doc.Services[fn].Environment).To(HaveKeyWithValue("THRESH_SCHEDULE_GROUP", defs.ScheduleGroup), fn)
		}
		Expect(doc.Services["shim-timers"].Environment).To(HaveKeyWithValue("SHIM_SCHEDULE_GROUPS", defs.ScheduleGroup))
	})
})
