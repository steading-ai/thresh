// Package timers arms deadlines with EventBridge Scheduler one-time
// schedules and SQS delayed messages, for internal/timers
// (docs/adr/0003-events-and-deadlines.md, "Timers"). Both deliver a
// timers.Fired message, as JSON, to the timers queue.
package timers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/steading-ai/thresh/internal/timers"
)

// SchedulerAPI is what Scheduler calls of the Scheduler client.
type SchedulerAPI interface {
	CreateSchedule(ctx context.Context, in *scheduler.CreateScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error)
	GetSchedule(ctx context.Context, in *scheduler.GetScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error)
	UpdateSchedule(ctx context.Context, in *scheduler.UpdateScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.UpdateScheduleOutput, error)
	DeleteSchedule(ctx context.Context, in *scheduler.DeleteScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error)
}

// Scheduler arms deadlines as one-time schedules named <kind>-<entity>, so
// arming one again updates it, and keeps the reconciler's rate schedule.
// Every schedule it reads or writes is in Group.
type Scheduler struct {
	API SchedulerAPI
	// Queue is the timers queue's ARN, and Role the role Scheduler
	// assumes to send to it.
	Queue, Role string
	// Group is the schedule group, the deployment's own, so deployments
	// sharing an account and Region keep apart schedules of the same
	// name; empty for the account's default group.
	Group string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// MinLead is how far ahead Arm sets a one-time schedule at the least, so
// a deadline already due, as a re-arm after a delayed stream record finds
// it, is never sent as a time in the past.
const MinLead = 5 * time.Second

var (
	_ timers.Timers    = Scheduler{}
	_ timers.Schedules = Scheduler{}
)

// scheduleName is what Scheduler accepts as a schedule's name
// (https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateSchedule.html).
var scheduleNamePattern = regexp.MustCompile(`^[0-9a-zA-Z_.-]{1,64}$`)

// groupNamePattern is what Scheduler accepts as a schedule group's name
// (https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateScheduleGroup.html).
var groupNamePattern = regexp.MustCompile(`^[0-9a-zA-Z_.-]{1,64}$`)

// CheckGroup returns an error unless group is empty, for the default
// group, or a schedule group's name.
func CheckGroup(group string) error {
	if group != "" && !groupNamePattern.MatchString(group) {
		return fmt.Errorf("timers: %q is not a schedule group name", group)
	}
	return nil
}

// groupName is a request's GroupName: none for the default group.
func groupName(group string) *string {
	if group == "" {
		return nil
	}
	return aws.String(group)
}

// Name returns the schedule name of a deadline.
func Name(kind timers.Kind, entityID string) (string, error) {
	n := string(kind) + "-" + entityID
	if !scheduleNamePattern.MatchString(n) {
		return "", fmt.Errorf("timers: %q is not a schedule name", n)
	}
	return n, nil
}

// Arm implements timers.Timers. A one-time schedule fires at a whole
// second, so at is rounded up to one, and no sooner than MinLead from
// now.
func (s Scheduler) Arm(ctx context.Context, kind timers.Kind, entityID string, epoch int64, at time.Time) error {
	name, err := Name(kind, entityID)
	if err != nil {
		return err
	}
	input, err := json.Marshal(timers.Fired{Kind: kind, Entity: entityID, Epoch: epoch})
	if err != nil {
		return err
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	if earliest := now().Add(MinLead); at.Before(earliest) {
		at = earliest
	}
	expr := "at(" + at.UTC().Add(time.Second-1).Truncate(time.Second).Format("2006-01-02T15:04:05") + ")"
	return s.put(ctx, name, expr, string(input), types.ActionAfterCompletionDelete)
}

// Disarm implements timers.Timers.
func (s Scheduler) Disarm(ctx context.Context, kind timers.Kind, entityID string) error {
	name, err := Name(kind, entityID)
	if err != nil {
		return err
	}
	return s.Delete(ctx, name)
}

// EnsureRate implements timers.Schedules. Scheduler's rate() counts whole
// minutes at least, so every is rounded up to one. A schedule already
// there with the same expression, input and target is left alone, since
// updating it would restart its interval; one that differs is updated.
// Two callers that both find none race to create it, and the loser's
// update restarts the interval once.
func (s Scheduler) EnsureRate(ctx context.Context, name string, every time.Duration, input string) error {
	minutes := max(1, int(math.Ceil(every.Minutes())))
	unit := "minutes"
	if minutes == 1 {
		unit = "minute"
	}
	expr := fmt.Sprintf("rate(%d %s)", minutes, unit)
	cur, err := s.API.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(name), GroupName: groupName(s.Group)})
	var missing *types.ResourceNotFoundException
	switch {
	case errors.As(err, &missing):
	case err != nil:
		return fmt.Errorf("timers: read schedule %s: %w", name, err)
	case aws.ToString(cur.ScheduleExpression) == expr && cur.Target != nil && aws.ToString(cur.Target.Input) == input &&
		aws.ToString(cur.Target.Arn) == s.Queue && aws.ToString(cur.Target.RoleArn) == s.Role && cur.State != types.ScheduleStateDisabled:
		return nil
	}
	return s.put(ctx, name, expr, input, types.ActionAfterCompletionNone)
}

// Delete implements timers.Schedules.
func (s Scheduler) Delete(ctx context.Context, name string) error {
	_, err := s.API.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String(name), GroupName: groupName(s.Group)})
	var missing *types.ResourceNotFoundException
	if errors.As(err, &missing) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("timers: delete schedule %s: %w", name, err)
	}
	return nil
}

// put creates the schedule, or updates the one of that name.
func (s Scheduler) put(ctx context.Context, name, expr, input string, after types.ActionAfterCompletion) error {
	target := &types.Target{Arn: aws.String(s.Queue), RoleArn: aws.String(s.Role), Input: aws.String(input)}
	window := &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff}
	_, err := s.API.CreateSchedule(ctx, &scheduler.CreateScheduleInput{
		Name: aws.String(name), GroupName: groupName(s.Group), ScheduleExpression: aws.String(expr), FlexibleTimeWindow: window,
		Target: target, ActionAfterCompletion: after,
	})
	var conflict *types.ConflictException
	if errors.As(err, &conflict) {
		_, err = s.API.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: aws.String(name), GroupName: groupName(s.Group), ScheduleExpression: aws.String(expr), FlexibleTimeWindow: window,
			Target: target, ActionAfterCompletion: after,
		})
	}
	if err != nil {
		return fmt.Errorf("timers: schedule %s: %w", name, err)
	}
	return nil
}
