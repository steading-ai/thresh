package gateway_test

import (
	"os"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/shim/gateway"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The gateway shim's settings", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("expands each function's replicas into invoke URLs", func() {
		env := map[string]string{
			gateway.EnvFunctions:   "edge=2, api=1",
			gateway.EnvFunctionURL: "http://p-{function}-{n}:8080/invoke",
		}
		c, err := gateway.FromEnv(func(k string) string { return env[k] })
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Listen).To(Equal(":8080"))
		Expect(c.FunctionURLs).To(Equal(map[string][]string{
			"edge": {"http://p-edge-1:8080/invoke", "http://p-edge-2:8080/invoke"},
			"api":  {"http://p-api-1:8080/invoke"},
		}))
	})

	DescribeTable("refuses settings it can't use",
		func(functions, url string) {
			env := map[string]string{gateway.EnvFunctions: functions, gateway.EnvFunctionURL: url}
			_, err := gateway.FromEnv(func(k string) string { return env[k] })
			Expect(err).To(HaveOccurred())
		},
		Entry("a URL without {n}", "edge=1", "http://{function}:8080/"),
		Entry("a replica count that isn't a number", "edge=many", "http://{function}-{n}/"),
		Entry("no replicas", "edge=0", "http://{function}-{n}/"),
		Entry("a function without a count", "edge", "http://{function}-{n}/"),
	)

	It("runs in compose.yaml with one URL per replica of each function it invokes", func() {
		type service struct {
			Image       string            `yaml:"image"`
			Environment map[string]string `yaml:"environment"`
			Profiles    []string          `yaml:"profiles"`
			Deploy      struct {
				Replicas int `yaml:"replicas"`
			} `yaml:"deploy"`
		}
		data, err := os.ReadFile("../../../compose.yaml")
		Expect(err).NotTo(HaveOccurred())
		var doc struct {
			Services map[string]service `yaml:"services"`
		}
		Expect(yaml.Unmarshal(data, &doc)).To(Succeed())
		shim := doc.Services["shim-gateway"]
		Expect(shim.Image).To(Equal(devstack.RIEImage))
		Expect(shim.Profiles).To(BeEmpty())
		c, err := gateway.FromEnv(func(k string) string {
			return strings.ReplaceAll(shim.Environment[k], "${COMPOSE_PROJECT_NAME}", "p")
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.FunctionURLs).NotTo(BeEmpty())
		replicas := map[string]int{}
		for _, f := range defs.Functions {
			replicas[f.Name] = f.LocalReplicas
		}
		for name, urls := range c.FunctionURLs {
			Expect(doc.Services).To(HaveKey(name))
			Expect(doc.Services[name].Image).To(Equal(devstack.RIEImage))
			Expect(doc.Services[name].Deploy.Replicas).To(Equal(replicas[name]), name)
			Expect(urls).To(HaveLen(replicas[name]), name)
			Expect(urls[0]).To(HavePrefix("http://p-" + name + "-1:8080/"))
			Expect(devstack.Profiles).To(HaveKeyWithValue(name, ContainElement(name)))
		}
		Expect(devstack.Base).To(ContainElement("shim-gateway"))
		served := map[string]bool{}
		for _, r := range routes.Routes {
			served[r.Function] = true
		}
		for name := range c.FunctionURLs {
			Expect(served).To(HaveKey(name))
		}
	})
})
