package monitor_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/test/load/monitor"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

var _ = Describe("The load monitor", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("keeps the global counter's peak, and finds nothing wrong in counters within their limits", Label(testsupport.Req(11)), func() {
		m := monitor.New(time.Minute)
		m.Sample(monitor.Sample{At: t0, Counters: []monitor.Counter{{Name: "global", InUse: 150, Limit: 200}, {Name: "queue:q", InUse: 3}}})
		m.Sample(monitor.Sample{At: t0.Add(time.Second), Counters: []monitor.Counter{{Name: "global", InUse: 200, Limit: 200}, {Name: "global", Executing: true, InUse: 300}}})
		Expect(m.Err()).NotTo(HaveOccurred())
		peak, samples := m.Peak()
		Expect(peak).To(Equal(200))
		Expect(samples).To(Equal(2))
	})

	It("fails on a counter over its limit, naming it, and keeps the first violation", Label(testsupport.Req(12)), func() {
		m := monitor.New(time.Minute)
		m.Sample(monitor.Sample{At: t0, Counters: []monitor.Counter{{Name: "queue:q", InUse: 11, Limit: 10}}})
		m.Sample(monitor.Sample{At: t0.Add(time.Second), Counters: []monitor.Counter{{Name: "global", InUse: 201, Limit: 200}}})
		Expect(m.Err()).To(MatchError(And(ContainSubstring("counter queue:q holds 11 over its limit 10"), ContainSubstring(`"in_use":11`))))
	})

	It("fails on a job holding an environment that hasn't moved for longer than allowed, and not on one that moves, waits for capacity or ended", Label(testsupport.Req(1)), func() {
		m := monitor.New(time.Minute)
		running := monitor.Job{ID: "J", State: "running", Version: 4}
		waiting := monitor.Job{ID: "W", State: "runnable", Version: 2}
		m.Progress(t0, []monitor.Job{running, waiting, {ID: "K", State: "provisioning", Version: 3}, {ID: "D", State: "finished", Version: 9}})
		m.Progress(t0.Add(50*time.Second), []monitor.Job{running, waiting, {ID: "K", State: "acquired", Version: 4}, {ID: "D", State: "finished", Version: 9}})
		Expect(m.Err()).NotTo(HaveOccurred())
		m.Progress(t0.Add(70*time.Second), []monitor.Job{running, waiting, {ID: "K", State: "acquired", Version: 4}, {ID: "D", State: "finished", Version: 9}})
		Expect(m.Err()).To(MatchError(And(ContainSubstring("job J has been running at version 4"), ContainSubstring(`"id":"J"`))))
	})

	It("fails on a runnable job that hasn't moved while every counter stayed below its limit, and not on one waiting behind a full counter", Label(testsupport.Req(16)), func() {
		full := monitor.Sample{At: t0, Counters: []monitor.Counter{{Name: monitor.Global, InUse: 10, Limit: 10}}}
		free := func(at time.Time) monitor.Sample {
			return monitor.Sample{At: at, Counters: []monitor.Counter{{Name: monitor.Global, InUse: 3, Limit: 10}}}
		}
		behind := monitor.New(time.Minute)
		behind.Sample(full)
		behind.Progress(t0, []monitor.Job{{ID: "R", State: "runnable", Version: 2}})
		behind.Sample(full)
		behind.Progress(t0.Add(70*time.Second), []monitor.Job{{ID: "R", State: "runnable", Version: 2}})
		Expect(behind.Err()).NotTo(HaveOccurred())

		m := monitor.New(time.Minute)
		m.Sample(full)
		m.Progress(t0.Add(time.Second), []monitor.Job{{ID: "R", State: "runnable", Version: 2}})
		m.Sample(free(t0.Add(30 * time.Second)))
		m.Progress(t0.Add(50*time.Second), []monitor.Job{{ID: "R", State: "runnable", Version: 2}})
		Expect(m.Err()).NotTo(HaveOccurred())
		m.Progress(t0.Add(70*time.Second), []monitor.Job{{ID: "R", State: "runnable", Version: 2}})
		Expect(m.Err()).To(MatchError(ContainSubstring("job R has been runnable at version 2")))
	})

	It("reports every job and environment that didn't end", Label(testsupport.Req(2)), func() {
		Expect(monitor.Ended([]monitor.Job{{ID: "J", State: "finished"}, {ID: "L", State: "lost"}}, []monitor.Env{{ID: "E", State: "terminated"}, {ID: "F", State: "failed"}})).To(Succeed())
		err := monitor.Ended([]monitor.Job{{ID: "J", State: "running"}}, []monitor.Env{{ID: "E", State: "draining"}})
		Expect(err).To(MatchError(And(ContainSubstring("2 jobs or environments didn't end"), ContainSubstring(`"id":"J"`), ContainSubstring(`"id":"E"`))))
	})

	It("finds a log missing a chunk, out of order, or cut short", Label(testsupport.Req(10)), func() {
		want := []byte("line 1\nline 2\nline 3\n")
		Expect(monitor.Whole("J", want, want)).To(Succeed())
		Expect(monitor.Whole("J", []byte("line 1\nline 3\n"), want)).To(MatchError(ContainSubstring("differs at offset 12")))
		Expect(monitor.Whole("J", []byte("line 2\nline 1\nline 3\n"), want)).To(MatchError(ContainSubstring("differs at offset 5")))
		Expect(monitor.Whole("J", want[:14], want)).To(MatchError(ContainSubstring("is 14 bytes, not 21")))
	})
})
