package main

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the timers function's configuration", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	env := func(kv ...string) func(string) (string, bool) {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}

	It("names the store's table and the deadlines its consequences arm", func() {
		s, d, err := load(nil, env(config.DeadlineVar(state.TerminationGraceTimer), "30"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Table).To(Equal(defs.Thresh.Name))
		Expect(d.After).To(Equal(map[state.TimerKind]time.Duration{state.TerminationGraceTimer: 30 * time.Second}))
	})

	It("refuses a deadline it can't read, before reaching anything", func() {
		_, _, err := load(nil, env(config.DeadlineVar(state.TerminationGraceTimer), "soon"))
		Expect(err).To(MatchError(ContainSubstring("THRESH_DEADLINE_TERMINATION_GRACE_SECONDS")))
	})
})
