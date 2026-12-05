// Package spending estimates what the deployment's environments cost in
// the current month, against the operator's spending limit (R18), by the
// formula of docs/adr/0005-capacity-and-scheduling.md, "Spending". The
// figure is an estimate, not a billing guarantee: prices are the
// operator's, durations are expected ones until environments end, and
// nothing here reads a bill.
package spending

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/config"
)

// PriceTable prices a queue's environment template by the hour, in
// micro-dollars. Config reads the operator's configuration; a backend
// that knows its own prices can implement it instead.
type PriceTable interface {
	HourlyMicros(ctx context.Context, q config.Queue) (int64, error)
}

// Config is the PriceTable of the operator's configuration: each queue
// template's configured hourly price.
type Config struct{}

// HourlyMicros implements PriceTable.
func (Config) HourlyMicros(_ context.Context, q config.Queue) (int64, error) {
	return q.Template.HourlyPriceMicros, nil
}

// MinRecent is how many recent durations of a step key the median needs
// before it replaces the queue's default expected duration.
const MinRecent = 5

// Expectation is what an environment's expected duration is taken from.
type Expectation struct {
	// Timeout is its job's timeout; zero for none.
	Timeout time.Duration
	// Recent are recent durations of its job's step key.
	Recent []time.Duration
	// Default is its queue's default expected duration.
	Default time.Duration
}

// Remaining is how much longer an environment that has run for elapsed
// is expected to run: the median of the recent durations, or the default
// when there are fewer than MinRecent, cut to what the timeout leaves,
// and never less than zero.
func (e Expectation) Remaining(elapsed time.Duration) time.Duration {
	d := e.Default
	if len(e.Recent) >= MinRecent {
		d = median(e.Recent)
	}
	if e.Timeout > 0 {
		d = min(d, e.Timeout-elapsed)
	}
	return max(d, 0)
}

func median(ds []time.Duration) time.Duration {
	s := slices.Clone(ds)
	slices.Sort(s)
	if n := len(s); n%2 == 0 {
		return (s[n/2-1] + s[n/2]) / 2
	}
	return s[len(s)/2]
}

// Cost is what hourlyMicros costs for d, in micro-dollars, to the
// millisecond; a cost past what an int64 holds is math.MaxInt64, so no
// price or duration wraps below a limit.
func Cost(hourlyMicros int64, d time.Duration) int64 {
	ms := d.Milliseconds()
	if ms <= 0 || hourlyMicros <= 0 {
		return 0
	}
	if hourlyMicros > math.MaxInt64/ms {
		return math.MaxInt64
	}
	return hourlyMicros * ms / int64(time.Hour/time.Millisecond)
}

// Phase is where an environment is in the estimate.
type Phase string

// The phases the formula prices differently.
const (
	// Reserved environments are priced for their whole expected duration.
	Reserved Phase = "reserved"
	// Running environments are priced for what they have run and are
	// expected still to run.
	Running Phase = "running"
	// Ended environments are priced for their billable life.
	Ended Phase = "ended"
)

// Env is one environment of the month, with every input of its figure.
type Env struct {
	ID           string
	Phase        Phase
	HourlyMicros int64
	// Start is when its billable life began: its reservation; End, for an
	// ended one, when that life ended. An ended environment that never
	// launched has no billable life.
	Start, End time.Time
	Launched   bool
	Expect     Expectation
}

// Figure is the cost Estimate gives one environment, and how.
type Figure struct {
	Env
	// Elapsed is its billable time so far, and Remaining the time it is
	// still expected to run.
	Elapsed, Remaining time.Duration
	Micros             int64
}

// Estimate is the month's estimate at now, with each environment's
// figure:
//
//	Σ ended environments (price × billable life)
//	+ Σ running environments (price × elapsed + price × expected remaining)
//	+ Σ reserved environments not yet running (price × expected duration)
func Estimate(now time.Time, envs []Env) (int64, []Figure) {
	var total int64
	figures := make([]Figure, 0, len(envs))
	for _, e := range envs {
		f := Figure{Env: e}
		switch e.Phase {
		case Ended:
			if e.Launched {
				f.Elapsed = e.End.Sub(e.Start)
			}
		case Running:
			f.Elapsed = now.Sub(e.Start)
			f.Remaining = e.Expect.Remaining(f.Elapsed)
		case Reserved:
			f.Remaining = e.Expect.Remaining(0)
		}
		f.Micros = Cost(e.HourlyMicros, f.Elapsed) + Cost(e.HourlyMicros, f.Remaining)
		total += f.Micros
		figures = append(figures, f)
	}
	return total, figures
}

// Month is the spending window now falls in: a calendar month in UTC,
// written yyyy-mm.
func Month(now time.Time) string {
	return now.UTC().Format("2006-01")
}

// Reservation is what a reservation records of an environment's spending:
// the month it counts in, its estimate when reserved, its price, and when
// its billable life began. A release replaces the estimate with Actual.
type Reservation struct {
	Month          string
	EstimateMicros int64
	HourlyMicros   int64
	At             time.Time
}

// Reserve prices an environment reserved at now on a queue priced at
// hourlyMicros, for its whole expected duration.
func Reserve(now time.Time, hourlyMicros int64, e Expectation) Reservation {
	return Reservation{
		Month: Month(now), HourlyMicros: hourlyMicros, At: now,
		EstimateMicros: Cost(hourlyMicros, e.Remaining(0)),
	}
}

// Actual is r's cost once its environment ended at end: its billable life
// if it launched, and nothing if it never did.
func (r Reservation) Actual(end time.Time, launched bool) int64 {
	if !launched {
		return 0
	}
	return Cost(r.HourlyMicros, end.Sub(r.At))
}

// Status is the month's spending: the limit, the estimate the ledger
// keeps, and the headroom between them, with the reservations the
// estimate is made of. Every figure is an estimate, not a billing
// guarantee.
type Status struct {
	Month string
	// LimitMicros is the month's limit; nil for none.
	LimitMicros    *int64
	EstimateMicros int64
	// HeadroomMicros is the limit less the estimate, negative once the
	// estimate passes it; zero when there is no limit.
	HeadroomMicros int64
	// Reservations are the environments not yet ended, whose reserved
	// estimates the ledger still holds; ended ones are in the estimate at
	// their actual cost.
	Reservations []Reservation
}

// Disclaimer says what every estimate is, wherever one is shown (R18).
const Disclaimer = "An estimate from the operator's own hourly prices and expected durations, not a bill: " +
	"it counts only execution environments, at the prices set for their queues, and nothing reads a provider's bill."

// Ledger is the month's ledger as stored.
type Ledger struct {
	EstimateMicros int64
	// LimitMicros is the month's limit; nil for none.
	LimitMicros  *int64
	Reservations []Reservation
}

// Store reads the month's ledger: items.Spending.
type Store interface {
	// Ledger returns the month's ledger, or a zero one when no
	// reservation has created it.
	Ledger(ctx context.Context, month string) (Ledger, error)
}

// StatusAt reads the spending of the month now falls in.
func StatusAt(ctx context.Context, s Store, now time.Time) (Status, error) {
	month := Month(now)
	l, err := s.Ledger(ctx, month)
	if err != nil {
		return Status{}, err
	}
	st := Status{Month: month, LimitMicros: l.LimitMicros, EstimateMicros: l.EstimateMicros, Reservations: l.Reservations}
	if l.LimitMicros != nil {
		st.HeadroomMicros = *l.LimitMicros - l.EstimateMicros
	}
	return st, nil
}
