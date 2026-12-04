package config_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the configured deadlines", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	env := func(vars map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := vars[k]; return v, ok }
	}

	It("names each kind whose variable is set, in seconds, and leaves the rest unarmed but the termination grace", func() {
		d, err := config.Deadlines(env(nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(d).To(Equal(map[state.TimerKind]time.Duration{state.TerminationGraceTimer: time.Minute}), "R1 holds without configuration")

		d, err = config.Deadlines(env(map[string]string{
			"THRESH_DEADLINE_TERMINATION_GRACE_SECONDS": "30",
			"THRESH_DEADLINE_ACQUIRE_WINDOW_SECONDS":    "",
		}))
		Expect(err).NotTo(HaveOccurred())
		Expect(d).To(Equal(map[state.TimerKind]time.Duration{state.TerminationGraceTimer: 30 * time.Second}))
	})

	It("refuses a value that isn't a positive whole number, naming each variable", func() {
		_, err := config.Deadlines(env(map[string]string{
			"THRESH_DEADLINE_TERMINATION_GRACE_SECONDS": "0",
			"THRESH_DEADLINE_ENV_LIFETIME_SECONDS":      "1h",
		}))
		Expect(err).To(MatchError(config.ErrInvalid))
		Expect(err.Error()).To(ContainSubstring("THRESH_DEADLINE_TERMINATION_GRACE_SECONDS"))
		Expect(err.Error()).To(ContainSubstring("THRESH_DEADLINE_ENV_LIFETIME_SECONDS"))
	})

	It("doesn't configure the job timeout, which comes from the step", func() {
		Expect(config.ConfigurableDeadlines()).NotTo(ContainElement(state.JobTimeoutTimer))
		d, err := config.Deadlines(env(map[string]string{"THRESH_DEADLINE_JOB_TIMEOUT_SECONDS": "60"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(d).NotTo(HaveKey(state.JobTimeoutTimer))
	})
})
