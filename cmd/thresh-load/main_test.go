package main

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"

	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The load driver's settings", Label(testsupport.Unit, testsupport.Req(36)), func() {
	read := func(env map[string]string, args ...string) (settings, error) {
		return load(pflag.NewFlagSet("thresh-load", pflag.ContinueOnError), args, func(k string) string { return env[k] })
	}

	It("defaults to the synthetic backend's limits on :8090", func() {
		s, err := read(nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(s).To(Equal(settings{Listen: ":8090", Rate: int(synthetic.DefaultLimits.Rate), Burst: synthetic.DefaultLimits.Burst}))
	})

	It("takes --healthcheck, the flag its container's healthcheck passes", func() {
		flags := pflag.NewFlagSet("thresh-load", pflag.ContinueOnError)
		health := flags.Bool("healthcheck", false, "")
		_, err := load(flags, []string{"--healthcheck"}, func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(*health).To(BeTrue())
	})

	It("reads its environment, and refuses limits that admit nothing", func() {
		s, err := read(map[string]string{"THRESH_LOAD_LISTEN": ":9000", "THRESH_LOAD_RATE": "5"})
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Listen).To(Equal(":9000"))
		Expect(s.Rate).To(Equal(5))
		_, err = read(map[string]string{"THRESH_LOAD_BURST": "0"})
		Expect(err).To(MatchError(ContainSubstring("must be positive")))
	})
})
