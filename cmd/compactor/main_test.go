package main

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The compactor's configuration", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	It("loads from its defaults alone, naming the store's table and bucket", func() {
		testsupport.ForbidNetwork()
		flags := pflag.NewFlagSet("compactor", pflag.ContinueOnError)
		Expect(wsconfig.Bind(table, flags)).To(Succeed())
		s, _, err := wsconfig.Load[settings](table, flags, func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Table).To(Equal(defs.Thresh.Name))
		Expect(s.Bucket).To(Equal(defs.Store.Name))
	})

	It("claims a log for longer than the function may run, so no claim lapses under a running compaction", func() {
		Expect(claimFor).To(BeNumerically(">", defs.CompactorTimeout*time.Second))
	})
})
