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

	It("restores the defaults after the spec", func() {
		transport, ok := http.DefaultTransport.(*http.Transport)
		Expect(ok).To(BeTrue())
		Expect(transport.DialContext).NotTo(BeNil())
		Expect(net.DefaultResolver.Dial).To(BeNil())
	})
})
