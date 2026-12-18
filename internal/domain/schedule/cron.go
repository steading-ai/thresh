package schedule

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	// A cronline's zone is read wherever the code runs, whether or not
	// the host has zoneinfo.
	_ "time/tzdata"
)

// ErrInvalid is a cronline or schedule a pipeline can't have; the error
// that wraps it says why.
var ErrInvalid = errors.New("schedule: invalid")

// Cron is a parsed cronline: the minutes, hours, days of the month,
// months and days of the week it fires on, in its time zone.
type Cron struct {
	minutes, hours, days, months, weekdays []int
	// anyDay and anyWeekday record a field written as *, so the other
	// day field alone decides.
	anyDay, anyWeekday bool
	// Zone is the time zone the cronline names, empty for UTC.
	Zone string
	loc  *time.Location
}

// macros are the crontab shorthands Buildkite's schedules accept
// (https://buildkite.com/docs/pipelines/configure/workflows/scheduled-builds).
var macros = map[string]string{
	"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *",
	"@weekly": "0 0 * * 0", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@noon": "0 12 * * *", "@hourly": "0 * * * *",
}

var (
	monthNames   = []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}
	weekdayNames = []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}
)

// ParseCron parses a crontab line of five fields, or a macro such as
// @daily, optionally followed by an IANA time zone, as Buildkite's
// schedules take one: "17 9 * * *", "0 6 * * MON-FRI Europe/London". Days
// of the week number from 0, Sunday, to 7, Sunday again, or are named.
// A line restricting both the day of the month and the day of the week is
// refused: crontab fires on either, and EventBridge Scheduler can't say
// so.
func ParseCron(line string) (Cron, error) {
	fields := strings.Fields(line)
	if len(fields) > 0 {
		if m, ok := macros[strings.ToLower(fields[0])]; ok {
			fields = append(strings.Fields(m), fields[1:]...)
		}
	}
	var c Cron
	switch len(fields) {
	case 5:
	case 6:
		c.Zone = fields[5]
	default:
		return Cron{}, fmt.Errorf("%w: cronline %q: want five fields and an optional time zone", ErrInvalid, line)
	}
	c.loc = time.UTC
	if c.Zone != "" {
		loc, err := time.LoadLocation(c.Zone)
		if err != nil || c.Zone == "Local" {
			return Cron{}, fmt.Errorf("%w: cronline %q: unknown time zone %q", ErrInvalid, line, c.Zone)
		}
		c.loc = loc
	}
	var err error
	if c.minutes, _, err = field(fields[0], 0, 59, nil); err != nil {
		return Cron{}, fmt.Errorf("%w: cronline %q: minute: %w", ErrInvalid, line, err)
	}
	if c.hours, _, err = field(fields[1], 0, 23, nil); err != nil {
		return Cron{}, fmt.Errorf("%w: cronline %q: hour: %w", ErrInvalid, line, err)
	}
	if c.days, c.anyDay, err = field(fields[2], 1, 31, nil); err != nil {
		return Cron{}, fmt.Errorf("%w: cronline %q: day of the month: %w", ErrInvalid, line, err)
	}
	if c.months, _, err = field(fields[3], 1, 12, monthNames); err != nil {
		return Cron{}, fmt.Errorf("%w: cronline %q: month: %w", ErrInvalid, line, err)
	}
	if c.weekdays, c.anyWeekday, err = field(fields[4], 0, 7, weekdayNames); err != nil {
		return Cron{}, fmt.Errorf("%w: cronline %q: day of the week: %w", ErrInvalid, line, err)
	}
	for i, d := range c.weekdays {
		c.weekdays[i] = d % 7
	}
	slices.Sort(c.weekdays)
	c.weekdays = slices.Compact(c.weekdays)
	if !c.anyDay && !c.anyWeekday {
		return Cron{}, fmt.Errorf("%w: cronline %q: restrict the day of the month or the day of the week, not both", ErrInvalid, line)
	}
	if !c.fires() {
		return Cron{}, fmt.Errorf("%w: cronline %q: no month has those days", ErrInvalid, line)
	}
	return c, nil
}

// fires reports whether some month has one of the cronline's days of the
// month: any day of the week falls in every month.
func (c Cron) fires() bool {
	if c.anyDay {
		return true
	}
	// February has 29 days in a leap year.
	length := [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	for _, m := range c.months {
		if c.days[0] <= length[m] {
			return true
		}
	}
	return false
}

// field parses one crontab field of values from lo to hi, which names
// spell from lo when given: *, a value, a range a-b, a step */n or a-b/n,
// or a comma list of them. It returns the values in order, and whether
// the field was *.
func field(s string, lo, hi int, names []string) ([]int, bool, error) {
	if s == "*" {
		return span(lo, hi, 1), true, nil
	}
	var out []int
	for part := range strings.SplitSeq(s, ",") {
		rng, step := part, 1
		if r, st, ok := strings.Cut(part, "/"); ok {
			n, err := strconv.Atoi(st)
			if err != nil || n < 1 {
				return nil, false, fmt.Errorf("bad step in %q", part)
			}
			rng, step = r, n
		}
		a, b := lo, hi
		switch {
		case rng == "*":
		case strings.Contains(rng, "-"):
			x, y, _ := strings.Cut(rng, "-")
			var err error
			if a, err = value(x, lo, hi, names); err != nil {
				return nil, false, err
			}
			if b, err = value(y, lo, hi, names); err != nil {
				return nil, false, err
			}
			if a > b {
				return nil, false, fmt.Errorf("range %q runs backwards", rng)
			}
		default:
			v, err := value(rng, lo, hi, names)
			if err != nil {
				return nil, false, err
			}
			a, b = v, v
			if step > 1 {
				b = hi
			}
		}
		out = append(out, span(a, b, step)...)
	}
	slices.Sort(out)
	return slices.Compact(out), false, nil
}

// value parses one number from lo to hi, or a name of names counted from
// lo.
func value(s string, lo, hi int, names []string) (int, error) {
	if i := slices.Index(names, strings.ToUpper(s)); i >= 0 {
		return lo + i, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < lo || n > hi {
		return 0, fmt.Errorf("%q isn't from %d to %d", s, lo, hi)
	}
	return n, nil
}

func span(a, b, step int) []int {
	var out []int
	for v := a; v <= b; v += step {
		out = append(out, v)
	}
	return out
}

// Location is the time zone the cronline is read in.
func (c Cron) Location() *time.Location {
	if c.loc == nil {
		return time.UTC
	}
	return c.loc
}

// onDay reports whether the cronline fires on the date y-m-d.
func (c Cron) onDay(y int, m time.Month, d int) bool {
	if !slices.Contains(c.months, int(m)) {
		return false
	}
	// A date's weekday doesn't depend on its zone.
	weekday := slices.Contains(c.weekdays, int(time.Date(y, m, d, 12, 0, 0, 0, time.UTC).Weekday()))
	switch {
	case c.anyDay && c.anyWeekday:
		return true
	case c.anyDay:
		return weekday
	default:
		return slices.Contains(c.days, d)
	}
}

// at returns the instant the date's wall-clock time h:m names in the
// cronline's zone, in UTC, or false for one the zone skips, as a daylight-saving
// change does. A time the zone repeats names its later instant, so it
// fires once.
func (c Cron) at(y int, mo time.Month, d, h, m int) (time.Time, bool) {
	t := time.Date(y, mo, d, h, m, 0, 0, c.Location())
	if t.Day() != d || t.Hour() != h || t.Minute() != m {
		return time.Time{}, false
	}
	// time.Date may give either instant of a repeated time: take the
	// later, which Scheduler runs
	// (https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html, "Daylight savings time").
	// Zones repeat an hour or, as Lord Howe does, half of one.
	for _, ahead := range []time.Duration{time.Hour, 30 * time.Minute} {
		if l := t.Add(ahead); l.Day() == d && l.Hour() == h && l.Minute() == m {
			return l.UTC(), true
		}
	}
	return t.UTC(), true
}

// horizon bounds how many days Last and Next look through, past any
// cronline's longest wait, February 29th's four years.
const horizon = 4*366 + 1

// Last returns the latest time at or before t the cronline fires at, or
// false if none is within four years.
func (c Cron) Last(t time.Time) (time.Time, bool) {
	end := t.Truncate(time.Minute)
	day := end.In(c.Location())
	for i := range horizon {
		y, mo, d := time.Date(day.Year(), day.Month(), day.Day()-i, 0, 0, 0, 0, time.UTC).Date()
		if !c.onDay(y, mo, d) {
			continue
		}
		for _, h := range slices.Backward(c.hours) {
			for _, m := range slices.Backward(c.minutes) {
				if at, ok := c.at(y, mo, d, h, m); ok && !at.After(end) {
					return at, true
				}
			}
		}
	}
	return time.Time{}, false
}

// Next returns the earliest time after t the cronline fires at, or false
// if none is within four years.
func (c Cron) Next(t time.Time) (time.Time, bool) {
	start := t.Truncate(time.Minute).Add(time.Minute)
	day := start.In(c.Location())
	for i := range horizon {
		y, mo, d := time.Date(day.Year(), day.Month(), day.Day()+i, 0, 0, 0, 0, time.UTC).Date()
		if !c.onDay(y, mo, d) {
			continue
		}
		for _, h := range c.hours {
			for _, m := range c.minutes {
				if at, ok := c.at(y, mo, d, h, m); ok && !at.Before(start) {
					return at, true
				}
			}
		}
	}
	return time.Time{}, false
}

// maxExpression is the longest schedule expression EventBridge Scheduler
// takes
// (https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateSchedule.html).
const maxExpression = 256

// Expression returns the cronline as EventBridge Scheduler's cron
// expression, whose six fields add a year and number weekdays otherwise
// (https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html#cron-based):
// it lists each field's values, names the weekdays, and writes ? for the
// day field the cronline leaves to the other.
func (c Cron) Expression() (string, error) {
	list := func(vs []int, lo, hi int, names []string) string {
		if len(vs) == hi-lo+1 {
			return "*"
		}
		parts := make([]string, len(vs))
		for i, v := range vs {
			if names != nil {
				parts[i] = names[v-lo]
			} else {
				parts[i] = strconv.Itoa(v)
			}
		}
		return strings.Join(parts, ",")
	}
	days, weekdays := list(c.days, 1, 31, nil), list(c.weekdays, 0, 6, weekdayNames)
	if c.anyDay {
		days = "?"
		if c.anyWeekday {
			days, weekdays = "*", "?"
		}
	} else {
		weekdays = "?"
	}
	expr := fmt.Sprintf("cron(%s %s %s %s %s *)", list(c.minutes, 0, 59, nil), list(c.hours, 0, 23, nil), days, list(c.months, 1, 12, nil), weekdays)
	if len(expr) > maxExpression {
		return "", fmt.Errorf("%w: the cronline lists too many values for EventBridge Scheduler's %d characters", ErrInvalid, maxExpression)
	}
	return expr, nil
}

// ParseExpression parses EventBridge Scheduler's cron(...) expressions as
// Expression writes them, for the local stand-in for the Scheduler: six
// fields, weekdays from 1, Sunday, or named, ? for either day field, and
// * alone for the year.
func ParseExpression(expr, zone string) (Cron, error) {
	inner, prefixed := strings.CutPrefix(expr, "cron(")
	inner, suffixed := strings.CutSuffix(inner, ")")
	if !prefixed || !suffixed {
		return Cron{}, fmt.Errorf("%w: %q isn't a cron() expression", ErrInvalid, expr)
	}
	f := strings.Fields(inner)
	if len(f) != 6 || f[5] != "*" {
		return Cron{}, fmt.Errorf("%w: %q: want six fields with * for the year", ErrInvalid, expr)
	}
	if (f[2] == "?") == (f[4] == "?") {
		return Cron{}, fmt.Errorf("%w: %q: exactly one day field is ?", ErrInvalid, expr)
	}
	day, weekday := f[2], f[4]
	if day == "?" {
		day = "*"
	}
	if weekday == "?" {
		weekday = "*"
	} else {
		// Scheduler counts weekdays from 1; crontab from 0.
		ws, _, err := field(weekday, 1, 7, weekdayNames)
		if err != nil {
			return Cron{}, fmt.Errorf("%w: %q: day of the week: %w", ErrInvalid, expr, err)
		}
		parts := make([]string, len(ws))
		for i, w := range ws {
			parts[i] = strconv.Itoa(w - 1)
		}
		weekday = strings.Join(parts, ",")
	}
	line := strings.Join([]string{f[0], f[1], day, f[3], weekday}, " ")
	if zone != "" {
		line += " " + zone
	}
	return ParseCron(line)
}
