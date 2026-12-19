// Package idle reads, and never changes, what shows whether a deployment
// is idle: whether the reconciler's rate schedule exists, which it does
// only while a build or an environment hasn't ended
// (docs/adr/0003-events-and-deadlines.md, "Reconciler").
package idle

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/steading-ai/thresh/internal/timers"
)

// SchedulerAPI is what Probe calls of the Scheduler client.
type SchedulerAPI interface {
	GetSchedule(ctx context.Context, in *scheduler.GetScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error)
}

// Probe reads a deployment's signs of activity.
type Probe struct {
	Schedules SchedulerAPI
}

// Open returns a Probe with the AWS SDK's default configuration.
func Open(ctx context.Context) (Probe, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Probe{}, fmt.Errorf("idle: AWS configuration: %w", err)
	}
	return Probe{Schedules: scheduler.NewFromConfig(cfg)}, nil
}

// ReconcilerScheduled reports whether the reconciler's rate schedule,
// timers.ReconcilerSchedule, exists.
func (p Probe) ReconcilerScheduled(ctx context.Context) (bool, error) {
	_, err := p.Schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule)})
	var missing *types.ResourceNotFoundException
	switch {
	case errors.As(err, &missing):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("idle: read schedule %s: %w", timers.ReconcilerSchedule, err)
	}
	return true, nil
}
