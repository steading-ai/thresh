package spending_test

import (
	"context"
	"math"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// dollar is a dollar in micro-dollars.
const dollar = 1_000_000

var _ = Describe("The spending estimate", Label(testsupport.Unit, testsupport.Req(18)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	hour := spending.Expectation{Default: time.Hour}

	DescribeTable("prices each phase by the formula of ADR 0005",
		func(envs []spending.Env, want int64) {
			got, figures := spending.Estimate(now, envs)
			Expect(got).To(Equal(want))
			Expect(figures).To(HaveLen(len(envs)))
			var sum int64
			for _, f := range figures {
				sum += f.Micros
			}
			Expect(sum).To(Equal(want), "the figures add up to the estimate")
		},
		Entry("reservations only: price × expected duration each",
			[]spending.Env{
				{ID: "a", Phase: spending.Reserved, HourlyMicros: 2 * dollar, Expect: hour},
				{ID: "b", Phase: spending.Reserved, HourlyMicros: 3 * dollar, Expect: spending.Expectation{Default: 30 * time.Minute}},
			},
			int64(2*dollar+3*dollar/2)),
		Entry("running only: price × elapsed + price × expected remaining",
			[]spending.Env{
				// 15 minutes in, an hour expected: $1 × 0.25 h + $1 × 1 h.
				{ID: "a", Phase: spending.Running, HourlyMicros: dollar, Start: now.Add(-15 * time.Minute), Expect: hour},
				// 50 minutes in, a 60-minute timeout leaves 10 minutes: $6 × (50 + 10) min.
				{ID: "b", Phase: spending.Running, HourlyMicros: 6 * dollar, Start: now.Add(-50 * time.Minute), Expect: spending.Expectation{Default: time.Hour, Timeout: time.Hour}},
			},
			int64(dollar/4+dollar+6*dollar)),
		Entry("both, with ended ones at their billable life and one that never launched at nothing",
			[]spending.Env{
				{ID: "a", Phase: spending.Reserved, HourlyMicros: 2 * dollar, Expect: hour},
				{ID: "b", Phase: spending.Running, HourlyMicros: dollar, Start: now.Add(-30 * time.Minute), Expect: spending.Expectation{Default: 30 * time.Minute}},
				{ID: "c", Phase: spending.Ended, HourlyMicros: 4 * dollar, Start: now.Add(-3 * time.Hour), End: now.Add(-90 * time.Minute), Launched: true},
				{ID: "d", Phase: spending.Ended, HourlyMicros: 4 * dollar, Start: now.Add(-3 * time.Hour), End: now, Launched: false},
			},
			int64(2*dollar+dollar+6*dollar)),
	)

	It("expects the median of 5 or more recent durations, the default below that, cut to the timeout and never below zero", func() {
		recent := []time.Duration{10 * time.Minute, 50 * time.Minute, 20 * time.Minute, 40 * time.Minute, 30 * time.Minute}
		Expect(spending.Expectation{Recent: recent, Default: time.Hour}.Remaining(0)).To(Equal(30 * time.Minute))
		Expect(spending.Expectation{Recent: recent[:4], Default: time.Hour}.Remaining(0)).To(Equal(time.Hour))
		Expect(spending.Expectation{Recent: append(recent, time.Hour), Default: time.Hour}.Remaining(0)).To(Equal(35 * time.Minute))
		Expect(spending.Expectation{Default: time.Hour, Timeout: 20 * time.Minute}.Remaining(5 * time.Minute)).To(Equal(15 * time.Minute))
		Expect(spending.Expectation{Default: time.Hour, Timeout: 20 * time.Minute}.Remaining(30 * time.Minute)).To(BeZero())
	})

	It("reserves at the expected cost in the month of the reservation, and ends at the billable life, or nothing unlaunched", func() {
		r := spending.Reserve(now, 2*dollar, hour)
		Expect(r).To(Equal(spending.Reservation{Month: "2026-12", EstimateMicros: 2 * dollar, HourlyMicros: 2 * dollar, At: now}))
		Expect(r.Actual(now.Add(90*time.Minute), true)).To(Equal(int64(3 * dollar)))
		Expect(r.Actual(now.Add(90*time.Minute), false)).To(BeZero())
		Expect(spending.Month(time.Date(2026, 12, 31, 23, 0, 0, 0, time.FixedZone("UTC-2", -2*3600)))).To(Equal("2027-01"))
	})

	It("prices to the millisecond, and saturates instead of wrapping past an int64", func() {
		Expect(spending.Cost(3600*dollar, time.Millisecond)).To(Equal(int64(1000)), "a millisecond at $3,600 an hour is a tenth of a cent")
		Expect(spending.Cost(dollar, -time.Hour)).To(BeZero())
		Expect(spending.Cost(math.MaxInt64/2, time.Hour)).To(Equal(int64(math.MaxInt64)))
		Expect(spending.Cost(config.MaxHourlyPriceMicros, config.MaxExpectedMinutes*time.Minute)).To(BeNumerically("<", int64(math.MaxInt64)),
			"the largest template a configuration admits is priced exactly")
	})

	It("prices a queue at its template's configured hourly price", func(ctx context.Context) {
		q := config.Queue{Template: config.Template{HourlyPriceMicros: 120_000}}
		Expect(spending.Config{}.HourlyMicros(ctx, q)).To(Equal(int64(120_000)))
	})

	It("reports the month's limit, estimate and headroom, with the reservations the estimate holds", func(ctx context.Context) {
		r := spending.Reserve(now, dollar, hour)
		st, err := spending.StatusAt(ctx, ledger{"2026-12": {EstimateMicros: 3 * dollar, LimitMicros: new(int64(5 * dollar)), Reservations: []spending.Reservation{r}}}, now)
		Expect(err).NotTo(HaveOccurred())
		Expect(st).To(Equal(spending.Status{Month: "2026-12", LimitMicros: new(int64(5 * dollar)), EstimateMicros: 3 * dollar, HeadroomMicros: 2 * dollar, Reservations: []spending.Reservation{r}}))

		st, err = spending.StatusAt(ctx, ledger{"2026-12": {EstimateMicros: 3 * dollar}}, now)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.HeadroomMicros).To(BeZero(), "no limit, no headroom")
	})
})

// ledger is a spending.Store of fixed ledgers by month.
type ledger map[string]spending.Ledger

func (l ledger) Ledger(_ context.Context, month string) (spending.Ledger, error) {
	return l[month], nil
}
