package synthetic_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Selecting a behaviour", Label(testsupport.Unit, testsupport.Req(36)), func() {
	DescribeTable("maps a job's command to what the agent does",
		func(command string, want synthetic.Behaviour) {
			Expect(synthetic.Select(command)).To(Equal(want))
		},
		Entry("normal with its defaults", "synthetic:normal",
			synthetic.Behaviour{Kind: synthetic.Normal, Duration: time.Second, BytesPerSecond: 1000}),
		Entry("normal with a duration and a rate", "synthetic:normal:30s:2kbps",
			synthetic.Behaviour{Kind: synthetic.Normal, Duration: 30 * time.Second, BytesPerSecond: 2000}),
		Entry("fail with an exit status", "synthetic:fail:3",
			synthetic.Behaviour{Kind: synthetic.Fail, Exit: 3, Duration: time.Second, BytesPerSecond: 1000}),
		Entry("fail with a duration and rate in bytes", "synthetic:fail:-1:2s:500bps",
			synthetic.Behaviour{Kind: synthetic.Fail, Exit: -1, Duration: 2 * time.Second, BytesPerSecond: 500}),
		Entry("crash after start", "synthetic:crash_after:start",
			synthetic.Behaviour{Kind: synthetic.CrashAfter, Phase: synthetic.AfterStart, Duration: time.Second, BytesPerSecond: 1000}),
		Entry("crash after start on the first attempt only", "synthetic:crash_after:start:first",
			synthetic.Behaviour{Kind: synthetic.CrashAfter, Phase: synthetic.AfterStart, FirstOnly: true, Duration: time.Second, BytesPerSecond: 1000}),
		Entry("stall", "synthetic:stall_heartbeat",
			synthetic.Behaviour{Kind: synthetic.StallHeartbeat, Duration: time.Second, BytesPerSecond: 1000}),
		Entry("duplicate finish", "synthetic:duplicate_finish:0s",
			synthetic.Behaviour{Kind: synthetic.DuplicateFinish, BytesPerSecond: 1000}),
		Entry("slow acquire at a megabyte a second", "synthetic:slow_acquire:5s:1s:1mbps",
			synthetic.Behaviour{Kind: synthetic.SlowAcquire, Delay: 5 * time.Second, Duration: time.Second, BytesPerSecond: 1_000_000}),
	)

	DescribeTable("refuses a command it can't read, naming why",
		func(command, says string) {
			_, err := synthetic.Select(command)
			Expect(err).To(MatchError(ContainSubstring(says)))
		},
		Entry("not synthetic", "make test", `doesn't start with "synthetic:"`),
		Entry("an unknown behaviour", "synthetic:explode", "unknown behaviour explode"),
		Entry("fail without a status", "synthetic:fail", "needs an exit status"),
		Entry("an unknown phase", "synthetic:crash_after:upload", "isn't acquire, start or finish"),
		Entry("a crash with an unknown qualifier", "synthetic:crash_after:start:always", "optionally first"),
		Entry("a bad duration", "synthetic:normal:soon", "duration soon"),
		Entry("a rate without a unit", "synthetic:normal:1s:2000", "no bps, kbps or mbps suffix"),
		Entry("a rate too high", "synthetic:normal:1s:200mbps", "up to 100mbps"),
		Entry("too many arguments", "synthetic:normal:1s:1kbps:extra", "too many arguments"),
	)

	It("crashes a first-attempt-only job on its first attempt, and runs its retries as normal ones", func() {
		b, err := synthetic.Select("synthetic:crash_after:start:first")
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Attempt("0")).To(Equal(b))
		Expect(b.Attempt("1")).To(Equal(synthetic.Behaviour{Kind: synthetic.Normal, Duration: time.Second, BytesPerSecond: 1000}))
		always, err := synthetic.Select("synthetic:crash_after:start")
		Expect(err).NotTo(HaveOccurred())
		Expect(always.Attempt("1")).To(Equal(always))
	})

	It("logs numbered lines whose prefixes are the log's first bytes", func() {
		whole := synthetic.Log("J", 100)
		Expect(whole).To(HaveLen(100))
		Expect(string(whole)).To(HavePrefix("synthetic job J line 1\nsynthetic job J line 2\n"))
		Expect(synthetic.Log("J", 37)).To(Equal(whole[:37]))
	})
})
