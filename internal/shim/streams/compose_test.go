package streams_test

import (
	"os"
	"regexp"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// service is the part of a Compose service the specs read.
type service struct {
	Image       string            `yaml:"image"`
	Environment map[string]string `yaml:"environment"`
	Deploy      struct {
		Replicas int `yaml:"replicas"`
	} `yaml:"deploy"`
}

var _ = Describe("the reactor profile in compose.yaml", Label(testsupport.Unit, testsupport.Req(34)), func() {
	var services map[string]service

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		data, err := os.ReadFile("../../../compose.yaml")
		Expect(err).NotTo(HaveOccurred())
		var doc struct {
			Services map[string]service `yaml:"services"`
		}
		Expect(yaml.Unmarshal(data, &doc)).To(Succeed())
		services = doc.Services
	})

	It("runs the reactor and the shim on the emulator image devstack pulls", func() {
		Expect(services["reactor"].Image).To(Equal(devstack.RIEImage))
		Expect(services["shim-streams"].Image).To(Equal(devstack.RIEImage))
	})
	replicas := func(name string) int {
		for _, f := range defs.Functions {
			if f.Name == name {
				return f.LocalReplicas
			}
		}
		Fail("no function " + name)
		return 0
	}

	It("runs the reactor's LocalReplicas", func() {
		Expect(services).To(HaveKey("reactor"))
		Expect(services["reactor"].Deploy.Replicas).To(Equal(replicas("reactor")))
	})

	It("gives the shim defs.ReactorStream's settings, one URL per reactor replica", func() {
		env := services["shim-streams"].Environment
		Expect(env).NotTo(BeEmpty())
		// A variable defaulted to empty is unset in a stack no test
		// configures, so Compose makes it empty.
		unsetEmpty := regexp.MustCompile(`\$\{[A-Z0-9_]+:-\}`)
		got, err := streams.FromEnv(func(k string) string {
			return unsetEmpty.ReplaceAllString(strings.ReplaceAll(env[k], "${COMPOSE_PROJECT_NAME}", "p"), "")
		})
		Expect(err).NotTo(HaveOccurred())
		want := streams.FromMapping(defs.ReactorStream)
		Expect(got.FunctionURLs).To(HaveLen(replicas(defs.ReactorStream.Function)))
		Expect(got.FunctionURLs[0]).To(HavePrefix("http://p-reactor-1:8080/"))
		Expect(got.OnFailureQueueURL).To(HaveSuffix("/" + defs.ReactorStream.OnFailure))
		got.FunctionURLs, got.OnFailureQueueURL = nil, ""
		Expect(got).To(Equal(want))
	})
})
