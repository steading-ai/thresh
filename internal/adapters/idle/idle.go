// Package idle reads, and never changes, what shows whether a deployment
// is idle: whether the reconciler's rate schedule exists in the
// deployment's schedule group, which it does
// only while a build or an environment hasn't ended
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"), and how often
// the deployment's functions were invoked.
package idle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/steading-ai/thresh/internal/timers"
)

// SchedulerAPI is what Probe calls of the Scheduler client.
type SchedulerAPI interface {
	GetSchedule(ctx context.Context, in *scheduler.GetScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error)
}

// MetricsAPI is what Probe calls of the CloudWatch client.
type MetricsAPI interface {
	GetMetricData(ctx context.Context, in *cloudwatch.GetMetricDataInput, opts ...func(*cloudwatch.Options)) (*cloudwatch.GetMetricDataOutput, error)
}

// Probe reads a deployment's signs of activity.
type Probe struct {
	Schedules SchedulerAPI
	Metrics   MetricsAPI
}

// Open returns a Probe with the AWS SDK's default configuration.
func Open(ctx context.Context) (Probe, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Probe{}, fmt.Errorf("idle: AWS configuration: %w", err)
	}
	return Probe{Schedules: scheduler.NewFromConfig(cfg), Metrics: cloudwatch.NewFromConfig(cfg)}, nil
}

// ReconcilerScheduled reports whether the reconciler's rate schedule,
// timers.ReconcilerSchedule, exists in the Scheduler schedule group group.
func (p Probe) ReconcilerScheduled(ctx context.Context, group string) (bool, error) {
	if group == "" {
		return false, errors.New("idle: the reconciler's schedule group is required")
	}
	_, err := p.Schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule), GroupName: aws.String(group)})
	var missing *types.ResourceNotFoundException
	switch {
	case errors.As(err, &missing):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("idle: read schedule %s in group %s: %w", timers.ReconcilerSchedule, group, err)
	}
	return true, nil
}

// Invocations returns how many times each named Lambda function was
// invoked from start to end: the sum of its AWS/Lambda Invocations
// metric at one-minute periods
// (https://docs.aws.amazon.com/lambda/latest/dg/monitoring-metrics-types.html).
// A function with no data points counts zero.
func (p Probe) Invocations(ctx context.Context, functions []string, start, end time.Time) (map[string]float64, error) {
	in := &cloudwatch.GetMetricDataInput{StartTime: aws.Time(start), EndTime: aws.Time(end)}
	ids := map[string]string{}
	for i, fn := range functions {
		id := fmt.Sprintf("f%d", i)
		ids[id] = fn
		in.MetricDataQueries = append(in.MetricDataQueries, cwtypes.MetricDataQuery{
			Id: aws.String(id),
			MetricStat: &cwtypes.MetricStat{
				Metric: &cwtypes.Metric{
					Namespace:  aws.String("AWS/Lambda"),
					MetricName: aws.String("Invocations"),
					Dimensions: []cwtypes.Dimension{{Name: aws.String("FunctionName"), Value: aws.String(fn)}},
				},
				Period: aws.Int32(60),
				Stat:   aws.String("Sum"),
			},
		})
	}
	out := make(map[string]float64, len(functions))
	for _, fn := range functions {
		out[fn] = 0
	}
	for {
		res, err := p.Metrics.GetMetricData(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("idle: read invocations: %w", err)
		}
		for _, r := range res.MetricDataResults {
			fn, ok := ids[aws.ToString(r.Id)]
			if !ok {
				return nil, fmt.Errorf("idle: read invocations: an answer for unknown query %q", aws.ToString(r.Id))
			}
			if r.StatusCode == cwtypes.StatusCodeInternalError || r.StatusCode == cwtypes.StatusCodeForbidden {
				return nil, fmt.Errorf("idle: read invocations of %s: status %s", fn, r.StatusCode)
			}
			for _, v := range r.Values {
				out[fn] += v
			}
		}
		if res.NextToken == nil {
			return out, nil
		}
		in.NextToken = res.NextToken
	}
}
