package terraform_test

import (
	"os"
	"path/filepath"
	"regexp"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// routing names each resource type that adds a route or an integration to
// an API Gateway API.
var routing = []string{
	"aws_apigatewayv2_route", "aws_apigatewayv2_integration",
	"aws_api_gateway_resource", "aws_api_gateway_method", "aws_api_gateway_integration",
}

var _ = Describe("the ingress module's routes", Label(testsupport.Unit, testsupport.Req(34)), func() {
	// tests/ingress.tftest.hcl reads every route the module builds back
	// against defs.json; this spec keeps every route-building resource
	// among those it reads, so no route is declared outside defs.json.
	It("builds routes and integrations only from defs.json, in modules/ingress", func() {
		resource := regexp.MustCompile(`(?m)^resource "([a-z0-9_]+)" "([a-z0-9_]+)"`)
		// A REST API's OpenAPI body declares routes of its own.
		body := regexp.MustCompile(`(?m)^\s*body\s*=`)
		var found []string
		Expect(filepath.WalkDir(".", func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || filepath.Ext(path) != ".tf" {
				return err
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			Expect(body.Match(b)).To(BeFalse(), "%s sets an OpenAPI body", path)
			for _, m := range resource.FindAllStringSubmatch(string(b), -1) {
				for _, t := range routing {
					if m[1] == t {
						found = append(found, path+" "+m[1]+"."+m[2])
					}
				}
			}
			return nil
		})).To(Succeed())
		Expect(found).To(ConsistOf(
			"modules/ingress/main.tf aws_apigatewayv2_integration.http",
			"modules/ingress/main.tf aws_apigatewayv2_route.http",
			"modules/ingress/main.tf aws_api_gateway_resource.proxy",
			"modules/ingress/main.tf aws_api_gateway_method.proxy",
			"modules/ingress/main.tf aws_api_gateway_integration.proxy",
		))
	})
})
