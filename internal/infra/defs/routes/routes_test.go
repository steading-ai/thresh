package routes_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The route table", Label(testsupport.Unit, testsupport.Req(34)), func() {
	DescribeTable("routes a request as ADR 0006's topology does",
		func(method, path, function string, integration routes.Integration, seen string) {
			r, rest, ok := routes.Match(routes.Routes, method, path)
			Expect(ok).To(BeTrue())
			Expect(r.Function).To(Equal(function))
			Expect(r.Integration).To(Equal(integration))
			Expect(rest).To(Equal(seen))
		},
		Entry("an agent chunk upload", "POST", "/v3/jobs/J/chunks", "edge", routes.HTTPAPI, "/v3/jobs/J/chunks"),
		Entry("OpenID discovery", "GET", "/.well-known/openid-configuration", "edge", routes.HTTPAPI, "/.well-known/openid-configuration"),
		Entry("container credentials", "GET", "/env/credentials", "edge", routes.HTTPAPI, "/env/credentials"),
		Entry("a unary Connect procedure", "POST", "/thresh.v1.BuildService/GetBuild", "api", routes.HTTPAPI, "/thresh.v1.BuildService/GetBuild"),
		Entry("a POST to the credentials path, which only GET routes", "POST", "/env/credentials", "api", routes.HTTPAPI, "/env/credentials"),
		Entry("/v3 alone, which {proxy+} doesn't match", "GET", "/v3", "api", routes.HTTPAPI, "/v3"),
		Entry("a streaming procedure, with the mapping stripped", "POST", "/stream/thresh.v1.LogService/WatchLog", "api", routes.RESTStream, "/thresh.v1.LogService/WatchLog"),
		Entry("a path that only starts with the mapping's name", "POST", "/streamer", "api", routes.HTTPAPI, "/streamer"),
	)

	It("names only functions defs.Functions defines", func() {
		names := map[string]bool{}
		for _, f := range defs.Functions {
			names[f.Name] = true
		}
		for _, r := range routes.Routes {
			Expect(names).To(HaveKey(r.Function), "route %s %s", r.Method, r.Path)
		}
	})
})
