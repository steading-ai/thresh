// Package idle reads, and never changes, what shows whether a deployment
// is idle: whether the reconciler's rate schedule exists in the
// deployment's schedule group, which it does
// only while a build or an environment hasn't ended
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"), and how often
// the deployment's functions were invoked, its queues received and its
// table was written.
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
	return p.sums(ctx, "AWS/Lambda", "Invocations", "FunctionName", functions, start, end)
}

// Received returns how many messages were received from each named SQS
// queue from start to end, a Lambda event-source mapping's receives
// included: the sum of its AWS/SQS NumberOfMessagesReceived metric
// (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html).
func (p Probe) Received(ctx context.Context, queues []string, start, end time.Time) (map[string]float64, error) {
	return p.sums(ctx, "AWS/SQS", "NumberOfMessagesReceived", "QueueName", queues, start, end)
}

// Writes returns the write capacity units each named DynamoDB table
// consumed from start to end: the sum of its AWS/DynamoDB
// ConsumedWriteCapacityUnits metric
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/metrics-dimensions.html).
// A table that consumed none was written by nothing but TTL, whose
// deletions consume no write capacity.
func (p Probe) Writes(ctx context.Context, tables []string, start, end time.Time) (map[string]float64, error) {
	return p.sums(ctx, "AWS/DynamoDB", "ConsumedWriteCapacityUnits", "TableName", tables, start, end)
}

// sums returns, for each name, the sum from start to end at one-minute
// periods of the metric namespace/metric whose dimension is that name; a
// name with no data points counts zero.
func (p Probe) sums(ctx context.Context, namespace, metric, dimension string, names []string, start, end time.Time) (map[string]float64, error) {
	in := &cloudwatch.GetMetricDataInput{StartTime: aws.Time(start), EndTime: aws.Time(end)}
	ids := map[string]string{}
	for i, name := range names {
		id := fmt.Sprintf("m%d", i)
		ids[id] = name
		in.MetricDataQueries = append(in.MetricDataQueries, cwtypes.MetricDataQuery{
			Id: aws.String(id),
			MetricStat: &cwtypes.MetricStat{
				Metric: &cwtypes.Metric{
					Namespace:  aws.String(namespace),
					MetricName: aws.String(metric),
					Dimensions: []cwtypes.Dimension{{Name: aws.String(dimension), Value: aws.String(name)}},
				},
				Period: aws.Int32(60),
				Stat:   aws.String("Sum"),
			},
		})
	}
	out := make(map[string]float64, len(names))
	for _, name := range names {
		out[name] = 0
	}
	for {
		res, err := p.Metrics.GetMetricData(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("idle: read %s %s: %w", namespace, metric, err)
		}
		for _, r := range res.MetricDataResults {
			name, ok := ids[aws.ToString(r.Id)]
			if !ok {
				return nil, fmt.Errorf("idle: read %s %s: an answer for unknown query %q", namespace, metric, aws.ToString(r.Id))
			}
			if r.StatusCode == cwtypes.StatusCodeInternalError || r.StatusCode == cwtypes.StatusCodeForbidden {
				return nil, fmt.Errorf("idle: read %s %s of %s: status %s", namespace, metric, name, r.StatusCode)
			}
			for _, v := range r.Values {
				out[name] += v
			}
		}
		if res.NextToken == nil {
			return out, nil
		}
		in.NextToken = res.NextToken
	}
}
