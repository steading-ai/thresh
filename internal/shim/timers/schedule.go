// Package timers is the local stand-in for EventBridge Scheduler
// (docs/adr/0007-local-emulation.md, shim 2). It serves the schedule
// operations the Timers adapter calls over Scheduler's REST-JSON protocol,
// so the real AWS SDK client reaches it through an endpoint override, and
// it fires one-time at() and recurring rate() and cron() schedules to SQS
// targets.
//
// It serves CreateSchedule, UpdateSchedule, DeleteSchedule and
// GetSchedule in the default schedule group and the groups it is
// configured with, with at() and rate()
// expressions, cron() expressions as a pipeline schedule writes them
// (schedule.ParseExpression), and SQS targets only; anything else is
// refused with
// ValidationException. It fires a schedule when it is due, plus the
// configured firing delay, and keeps retrying a send SQS refuses.
package timers

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/domain/schedule"
)

// DefaultGroup is the schedule group a request naming none is in.
const DefaultGroup = "default"

// AccountID is the account in the ARNs the shim makes, ElasticMQ's.
const AccountID = "000000000000"

// Schedule is a stored schedule, as GetSchedule reports it, with what the
// shim needs to fire it.
type Schedule struct {
	Name                       string
	GroupName                  string
	ScheduleExpression         string
	ScheduleExpressionTimezone string `json:",omitempty"`
	Description                string `json:",omitempty"`
	State                      string
	ActionAfterCompletion      string
	FlexibleTimeWindow         FlexibleTimeWindow
	Target                     Target
	ClientToken                string `json:",omitempty"`
	CreationDate               time.Time
	LastModificationDate       time.Time
	// Due is when the expression says to fire next.
	Due time.Time
	// Every is a rate() schedule's interval, zero for an at() one.
	Every time.Duration `json:",omitempty"`
	// Cron marks a cron() schedule, whose next Due its expression gives.
	Cron bool `json:",omitempty"`
	// Fired records a schedule that fired and stays, as one whose
	// ActionAfterCompletion is NONE does.
	Fired bool `json:",omitempty"`
}

// FlexibleTimeWindow is a schedule's window.
type FlexibleTimeWindow struct {
	Mode                   string
	MaximumWindowInMinutes *int32 `json:",omitempty"`
}

// Target is where a schedule sends its input.
type Target struct {
	Arn           string
	RoleArn       string
	Input         string         `json:",omitempty"`
	SqsParameters *SqsParameters `json:",omitempty"`
}

// SqsParameters is an SQS target's message group, for a FIFO queue.
type SqsParameters struct {
	MessageGroupId string `json:",omitempty"` //nolint:revive // Scheduler's member name
}

// key identifies a schedule among the shim's: a name is unique only
// within its group.
func key(group, name string) string { return group + "/" + name }

func (s *Schedule) key() string { return key(s.GroupName, s.Name) }

// Arn returns the schedule's ARN in region.
func (s *Schedule) Arn(region string) string {
	return fmt.Sprintf("arn:aws:scheduler:%s:%s:schedule/%s/%s", region, AccountID, s.GroupName, s.Name)
}

// name is what CreateSchedule accepts as a schedule's name
// (https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateSchedule.html).
var name = regexp.MustCompile(`^[0-9a-zA-Z_.-]{1,64}$`)

// at is a one-time expression
// (https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html#one-time).
var at = regexp.MustCompile(`^at\((\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})\)$`)

// rate is a recurring expression
// (https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html#rate-based).
var rate = regexp.MustCompile(`^rate\((\d+) (minute|minutes|hour|hours|day|days)\)$`)

// every returns a rate() expression's interval, counting minute for a
// minute, or false for any other expression.
func every(expr string, minute time.Duration) (time.Duration, bool, error) {
	m := rate.FindStringSubmatch(expr)
	if m == nil {
		return 0, false, nil
	}
	n, err := strconv.Atoi(m[1])
	if err != nil || n < 1 {
		return 0, true, fmt.Errorf("invalid rate in %q", expr)
	}
	if minute <= 0 {
		minute = time.Minute
	}
	unit := map[string]time.Duration{"minute": minute, "hour": 60 * minute, "day": 24 * 60 * minute}[strings.TrimSuffix(m[2], "s")]
	return time.Duration(n) * unit, true, nil
}

// cronNext returns when a cron() expression next fires after t, or false
// for any other expression.
func cronNext(expr, zone string, t time.Time) (time.Time, bool, error) {
	if !strings.HasPrefix(expr, "cron(") {
		return time.Time{}, false, nil
	}
	c, err := schedule.ParseExpression(expr, zone)
	if err != nil {
		return time.Time{}, true, err
	}
	next, ok := c.Next(t)
	if !ok {
		return time.Time{}, true, fmt.Errorf("%q never fires", expr)
	}
	return next, true, nil
}

// due returns when an at() expression fires, in its time zone, which is
// UTC when none is given.
func due(expr, zone string) (time.Time, error) {
	m := at.FindStringSubmatch(expr)
	if m == nil {
		return time.Time{}, fmt.Errorf("the shim supports only at(yyyy-mm-ddThh:mm:ss) and rate() expressions, not %q", expr)
	}
	loc := time.UTC
	if zone != "" {
		l, err := time.LoadLocation(zone)
		if err != nil {
			return time.Time{}, fmt.Errorf("unknown ScheduleExpressionTimezone %q", zone)
		}
		loc = l
	}
	t, err := time.ParseInLocation("2006-01-02T15:04:05", m[1], loc)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid date in %q", expr)
	}
	return t, nil
}

// queue returns the name and owning account of an SQS queue ARN,
// arn:aws:sqs:<region>:<account>:<name>.
func queue(arn string) (name, account string, err error) {
	parts := strings.Split(arn, ":")
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "sqs" || parts[5] == "" {
		return "", "", fmt.Errorf("the shim supports only SQS queue targets, not %q", arn)
	}
	return parts[5], parts[4], nil
}
