package main

import (
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("pincheck", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("names a service whose image is referenced by tag only", func() {
		msgs, err := Unpinned("compose.yaml", []byte(`
services:
  pinned:
    image: example/one@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  tagged:
    image: example/two:1.0
  built:
    build: .
`))
		Expect(err).NotTo(HaveOccurred())
		Expect(msgs).To(ConsistOf(`compose.yaml: service tagged: image "example/two:1.0" has no @sha256: digest`))
	})

	It("passes the repository's Compose files", func() {
		for _, file := range []string{"../../../compose.yaml", "../../../compose.offline.yaml"} {
			data, err := os.ReadFile(file)
			Expect(err).NotTo(HaveOccurred())
			msgs, err := Unpinned(file, data)
			Expect(err).NotTo(HaveOccurred())
			Expect(msgs).To(BeEmpty())
		}
	})
})
