package schedule_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("a schedule's cronline", Label(testsupport.Unit, testsupport.Req(30)), func() {
	DescribeTable("is written for EventBridge Scheduler, which numbers weekdays from Sunday as 1 and wants ? for the day it leaves",
		func(line, expr, zone string) {
			c, err := schedule.ParseCron(line)
			Expect(err).NotTo(HaveOccurred())
			got, err := c.Expression()
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(expr))
			Expect(c.Zone).To(Equal(zone))
			back, err := schedule.ParseExpression(got, c.Zone)
			Expect(err).NotTo(HaveOccurred(), "the local Scheduler reads it back")
			t := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			for range 50 {
				next, ok := c.Next(t)
				Expect(ok).To(BeTrue())
				again, ok := back.Next(t)
				Expect(ok).To(BeTrue())
				Expect(again).To(Equal(next), "at %s", t)
				t = next
			}
		},
		Entry("containerfiles' daily rebuild", "17 9 * * *", "cron(17 9 * * ? *)", ""),
		Entry("weekdays by name, in a time zone", "0 6 * * MON-FRI Europe/London", "cron(0 6 ? * MON,TUE,WED,THU,FRI *)", "Europe/London"),
		Entry("Sunday as 0 and as 7", "30 2 * * 0,7", "cron(30 2 ? * SUN *)", ""),
		Entry("a day of the month and steps", "*/15 */6 1 * *", "cron(0,15,30,45 0,6,12,18 1 * ? *)", ""),
		Entry("months by name", "0 0 1 jan,jul *", "cron(0 0 1 1,7 ? *)", ""),
		Entry("a macro", "@daily", "cron(0 0 * * ? *)", ""),
		Entry("a macro, weekly, in a time zone", "@weekly America/New_York", "cron(0 0 ? * SUN *)", "America/New_York"),
		Entry("every minute", "* * * * *", "cron(* * * * ? *)", ""),
	)

	DescribeTable("is refused, saying why",
		func(line, why string) {
			_, err := schedule.ParseCron(line)
			Expect(err).To(MatchError(schedule.ErrInvalid))
			Expect(err).To(MatchError(ContainSubstring(why)))
		},
		Entry("too few fields", "17 9 * *", "five fields"),
		Entry("a minute out of range", "60 9 * * *", "minute"),
		Entry("both day fields", "0 0 1 * MON", "not both"),
		Entry("an unknown time zone", "0 0 * * * Mars/Olympus", "unknown time zone"),
		Entry("the local zone", "0 0 * * * Local", "unknown time zone"),
		Entry("a backwards range", "0 9-5 * * *", "backwards"),
		Entry("a zero step", "*/0 * * * *", "step"),
		Entry("a name in the wrong field", "0 0 MON * *", "day of the month"),
	)

	It("finds the firing a timer sent late belongs to, and the next", func() {
		c, err := schedule.ParseCron("17 9 * * *")
		Expect(err).NotTo(HaveOccurred())
		sent := time.Date(2026, 12, 18, 9, 18, 42, 0, time.UTC)
		last, ok := c.Last(sent)
		Expect(ok).To(BeTrue())
		Expect(last).To(Equal(time.Date(2026, 12, 18, 9, 17, 0, 0, time.UTC)))
		next, ok := c.Next(last)
		Expect(ok).To(BeTrue())
		Expect(next).To(Equal(time.Date(2026, 12, 19, 9, 17, 0, 0, time.UTC)))
	})

	It("reads the clock in its time zone", func() {
		c, err := schedule.ParseCron("0 9 * * * Australia/Sydney")
		Expect(err).NotTo(HaveOccurred())
		next, ok := c.Next(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC))
		Expect(ok).To(BeTrue())
		Expect(next).To(Equal(time.Date(2026, 12, 18, 22, 0, 0, 0, time.UTC)), "09:00 in Sydney's summer is 22:00 UTC the day before")
	})

	It("fires on February 29th, the longest wait a cronline can have", func() {
		c, err := schedule.ParseCron("0 0 29 2 *")
		Expect(err).NotTo(HaveOccurred())
		next, ok := c.Next(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC))
		Expect(ok).To(BeTrue())
		Expect(next).To(Equal(time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC)))
	})
})
