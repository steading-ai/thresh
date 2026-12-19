package testsupport_test

import (
	"context"
	"net"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("labels", Label(testsupport.Unit), func() {
	It("names requirements and operations as AGENTS.md specifies", func() {
		Expect(testsupport.Req(9)).To(Equal("req:R9"))
		Expect(testsupport.Op("job.acquire")).To(Equal("op:job.acquire"))
	})
})

var _ = Describe("ForbidNetwork", Label(testsupport.Unit), func() {
	It("fails HTTP requests and lookups for the rest of the spec", func() {
		testsupport.ForbidNetwork()

		_, err := http.Get("http://192.0.2.1/")
		Expect(err).To(MatchError(testsupport.ErrNetworkForbidden))

		_, err = net.DefaultResolver.LookupHost(context.Background(), "example.invalid")
		Expect(err).To(MatchError(ContainSubstring(testsupport.ErrNetworkForbidden.Error())))
	})

	It("restores the exact transport and resolver it replaced", func() {
		transport, resolver := http.DefaultTransport, net.DefaultResolver

		restore := testsupport.BlockNetwork()
		Expect(http.DefaultTransport).NotTo(BeIdenticalTo(transport))
		Expect(net.DefaultResolver).NotTo(BeIdenticalTo(resolver))

		restore()
		Expect(http.DefaultTransport).To(BeIdenticalTo(transport))
		Expect(net.DefaultResolver).To(BeIdenticalTo(resolver))
	})
})

var _ = Describe("Uploaded", Label(testsupport.Unit), func() {
	It("wraps a pipeline in an upload step whose heredoc holds it unchanged", func() {
		Expect(testsupport.Uploaded("steps:\n  - command: echo $HOME\n")).To(Equal("steps:\n" +
			"  - label: upload\n" +
			"    command: |\n" +
			"      buildkite-agent pipeline upload --no-interpolation <<'THRESH_M2'\n" +
			"      steps:\n" +
			"        - command: echo $HOME\n" +
			"      THRESH_M2\n"))
	})
})
