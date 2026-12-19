package timers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/timers"
)

// PipelineSchedule is the timer kind of a pipeline's schedule.
const PipelineSchedule timers.Kind = "pipeline_schedule"

// SchedulePrefix begins the name of every pipeline schedule's Scheduler
// schedule, which the API's role may manage and no other.
const SchedulePrefix = "pipeline-schedule-"

// PipelineSchedules keeps pipelines' schedules as recurring cron
// schedules in Group, each sending its timer to the timers queue:
// schedule.Timers.
type PipelineSchedules struct {
	API SchedulerAPI
	// Queue is the timers queue's ARN, and Role the role Scheduler
	// assumes to send to it.
	Queue, Role string
	// Group is the schedule group, as Scheduler's.
	Group string
}

var _ schedule.Timers = PipelineSchedules{}

func scheduleName(id string) (string, error) {
	n := SchedulePrefix + id
	if !scheduleNamePattern.MatchString(n) {
		return "", fmt.Errorf("timers: %q is not a schedule name", n)
	}
	return n, nil
}

// Put implements schedule.Timers.
func (p PipelineSchedules) Put(ctx context.Context, s schedule.Schedule, c schedule.Cron) error {
	name, err := scheduleName(s.ID)
	if err != nil {
		return err
	}
	expr, err := c.Expression()
	if err != nil {
		return err
	}
	input, err := json.Marshal(timers.Fired{Kind: PipelineSchedule, Entity: schedule.Entity(s.PipelineID, s.ID), Epoch: s.Epoch})
	if err != nil {
		return err
	}
	state := types.ScheduleStateEnabled
	if !s.Enabled {
		state = types.ScheduleStateDisabled
	}
	target := &types.Target{Arn: aws.String(p.Queue), RoleArn: aws.String(p.Role), Input: aws.String(string(input))}
	window := &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff}
	zone := aws.String(c.Zone)
	if c.Zone == "" {
		zone = nil
	}
	description := aws.String("Thresh pipeline " + s.PipelineID + "'s schedule " + s.ID)
	_, err = p.API.CreateSchedule(ctx, &scheduler.CreateScheduleInput{
		Name: aws.String(name), GroupName: groupName(p.Group), ScheduleExpression: aws.String(expr), ScheduleExpressionTimezone: zone,
		FlexibleTimeWindow: window, Target: target, State: state, Description: description,
		ActionAfterCompletion: types.ActionAfterCompletionNone,
	})
	var conflict *types.ConflictException
	if errors.As(err, &conflict) {
		_, err = p.API.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: aws.String(name), GroupName: groupName(p.Group), ScheduleExpression: aws.String(expr), ScheduleExpressionTimezone: zone,
			FlexibleTimeWindow: window, Target: target, State: state, Description: description,
			ActionAfterCompletion: types.ActionAfterCompletionNone,
		})
	}
	if err != nil {
		return fmt.Errorf("timers: schedule %s: %w", name, err)
	}
	return nil
}

// Delete implements schedule.Timers.
func (p PipelineSchedules) Delete(ctx context.Context, id string) error {
	name, err := scheduleName(id)
	if err != nil {
		return err
	}
	return Scheduler{API: p.API, Group: p.Group}.Delete(ctx, name)
}

// OpenSchedules returns PipelineSchedules sending to the timers queue t
// names, with the AWS SDK's default configuration.
func OpenSchedules(ctx context.Context, t Target) (PipelineSchedules, error) {
	if t.QueueARN == "" || t.Role == "" {
		return PipelineSchedules{}, fmt.Errorf("timers: the timers queue's ARN and Scheduler's role are required, got %+v", t)
	}
	if err := CheckGroup(t.Group); err != nil {
		return PipelineSchedules{}, err
	}
	cfg, err := awsConfig(ctx)
	if err != nil {
		return PipelineSchedules{}, err
	}
	return PipelineSchedules{API: scheduler.NewFromConfig(cfg), Queue: t.QueueARN, Role: t.Role, Group: t.Group}, nil
}
