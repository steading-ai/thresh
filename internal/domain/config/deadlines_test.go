package config_test

import (
	"maps"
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

	It("names each kind whose variable is set, in seconds, gives the defaulted kinds their default, and leaves the rest unarmed", Label(testsupport.Req(21)), func() {
		defaults := map[state.TimerKind]time.Duration{
			state.TerminationGraceTimer: time.Minute, state.HeartbeatLossTimer: 3 * time.Minute,
			state.AcquireWindowTimer: 10 * time.Minute, state.AcceptedNotStartedTimer: 2 * time.Minute,
			state.TeardownGraceTimer: 5 * time.Minute, state.JobExpiryTimer: 30 * 24 * time.Hour,
		}
		d, err := config.Deadlines(env(nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(d).To(Equal(defaults), "R1 and R21 hold without configuration")

		d, err = config.Deadlines(env(map[string]string{
			"THRESH_DEADLINE_TERMINATION_GRACE_SECONDS": "30",
			"THRESH_DEADLINE_ACQUIRE_WINDOW_SECONDS":    "",
			"THRESH_DEADLINE_JOB_EXPIRY_SECONDS":        "3600",
		}))
		Expect(err).NotTo(HaveOccurred())
		want := maps.Clone(defaults)
		want[state.TerminationGraceTimer], want[state.JobExpiryTimer] = 30*time.Second, time.Hour
		Expect(d).To(Equal(want))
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

	It("takes a job expiry from a minute to 30 days, and refuses one outside that", Label(testsupport.Req(15)), func() {
		v := config.DeadlineVar(state.JobExpiryTimer)
		for _, ok := range []string{"60", "2592000"} {
			d, err := config.Deadlines(env(map[string]string{v: ok}))
			Expect(err).NotTo(HaveOccurred(), ok)
			Expect(d).To(HaveKey(state.JobExpiryTimer))
		}
		for _, bad := range []string{"0", "59", "2592001"} {
			_, err := config.Deadlines(env(map[string]string{v: bad}))
			Expect(err).To(MatchError(config.ErrInvalid), bad)
			Expect(err.Error()).To(ContainSubstring(v))
		}
	})

	It("doesn't configure the job timeout, which comes from the step", func() {
		Expect(config.ConfigurableDeadlines()).NotTo(ContainElement(state.JobTimeoutTimer))
		d, err := config.Deadlines(env(map[string]string{"THRESH_DEADLINE_JOB_TIMEOUT_SECONDS": "60"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(d).NotTo(HaveKey(state.JobTimeoutTimer))
	})
})
