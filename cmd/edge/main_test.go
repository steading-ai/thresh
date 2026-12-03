package main

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The edge's configuration", Label(testsupport.Unit, testsupport.Req(34), testsupport.Op("logs.chunk.upload")), func() {
	It("loads from its defaults alone, as the function starts with no settings", func() {
		testsupport.ForbidNetwork()
		flags := pflag.NewFlagSet("edge", pflag.ContinueOnError)
		Expect(wsconfig.Bind(table, flags)).To(Succeed())
		s, _, err := wsconfig.Load[settings](table, flags, func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(s.LogMaxSize).To(Equal(int64(1 << 30)))
	})
})
