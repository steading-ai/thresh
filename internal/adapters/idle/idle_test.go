package idle_test

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/idle"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// fakeSchedules answers GetSchedule from the group/name pairs it holds,
// or with err.
type fakeSchedules struct {
	held  map[string]bool
	err   error
	asked []string
}

func (f *fakeSchedules) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	key := aws.ToString(in.GroupName) + "/" + aws.ToString(in.Name)
	f.asked = append(f.asked, key)
	switch {
	case f.err != nil:
		return nil, f.err
	case !f.held[key]:
		return nil, &types.ResourceNotFoundException{Message: aws.String("missing")}
	}
	return &scheduler.GetScheduleOutput{Name: in.Name, GroupName: in.GroupName}, nil
}

var _ = Describe("The idle probe", Label(testsupport.Unit, testsupport.Req(17)), func() {
	It("sees the reconciler's schedule while it exists in the deployment's group", func(ctx SpecContext) {
		f := &fakeSchedules{held: map[string]bool{"thresh-a/" + timers.ReconcilerSchedule: true}}
		got, err := idle.Probe{Schedules: f}.ReconcilerScheduled(ctx, "thresh-a")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeTrue())
		Expect(f.asked).To(Equal([]string{"thresh-a/" + timers.ReconcilerSchedule}))
	})

	It("doesn't see another group's reconciler schedule", func(ctx SpecContext) {
		f := &fakeSchedules{held: map[string]bool{"thresh-b/" + timers.ReconcilerSchedule: true, "default/" + timers.ReconcilerSchedule: true}}
		got, err := idle.Probe{Schedules: f}.ReconcilerScheduled(ctx, "thresh-a")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeFalse())
	})

	It("refuses an empty group, which Scheduler would read as the default one", func(ctx SpecContext) {
		f := &fakeSchedules{}
		_, err := idle.Probe{Schedules: f}.ReconcilerScheduled(ctx, "")
		Expect(err).To(MatchError(ContainSubstring("group is required")))
		Expect(f.asked).To(BeEmpty())
	})

	It("reads a schedule Scheduler doesn't find as none", func(ctx SpecContext) {
		got, err := idle.Probe{Schedules: &fakeSchedules{}}.ReconcilerScheduled(ctx, "thresh-a")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeFalse())
	})

	It("returns any other error, rather than reading it as no schedule", func(ctx SpecContext) {
		denied := errors.New("AccessDeniedException")
		_, err := idle.Probe{Schedules: &fakeSchedules{err: denied}}.ReconcilerScheduled(ctx, "thresh-a")
		Expect(err).To(MatchError(denied))
	})
})

// fakeMetrics answers GetMetricData with pages, in order.
type fakeMetrics struct {
	pages []*cloudwatch.GetMetricDataOutput
	err   error
	asked []*cloudwatch.GetMetricDataInput
}

func (f *fakeMetrics) GetMetricData(_ context.Context, in *cloudwatch.GetMetricDataInput, _ ...func(*cloudwatch.Options)) (*cloudwatch.GetMetricDataOutput, error) {
	cp := *in
	f.asked = append(f.asked, &cp)
	if f.err != nil {
		return nil, f.err
	}
	page := f.pages[0]
	f.pages = f.pages[1:]
	return page, nil
}

var _ = Describe("The idle probe's invocation count", Label(testsupport.Unit, testsupport.Req(17)), func() {
	start := time.Date(2026, 12, 19, 16, 0, 0, 0, time.UTC)
	end := start.Add(30 * time.Minute)

	It("sums each function's Invocations across pages, and counts a function with no data as zero", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("m0"), Values: []float64{2, 1}}}, NextToken: aws.String("next")},
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("m0"), Values: []float64{4}}, {Id: aws.String("m1")}}},
		}}
		got, err := idle.Probe{Metrics: f}.Invocations(ctx, []string{"d-edge", "d-api", "d-reactor"}, start, end)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(map[string]float64{"d-edge": 7, "d-api": 0, "d-reactor": 0}))
		Expect(f.asked).To(HaveLen(2))
		Expect(aws.ToString(f.asked[1].NextToken)).To(Equal("next"))
		q := f.asked[0].MetricDataQueries[1].MetricStat
		Expect(aws.ToString(q.Metric.Namespace)).To(Equal("AWS/Lambda"))
		Expect(aws.ToString(q.Metric.MetricName)).To(Equal("Invocations"))
		Expect(aws.ToString(q.Metric.Dimensions[0].Value)).To(Equal("d-api"))
		Expect(aws.ToString(q.Stat)).To(Equal("Sum"))
		Expect(*f.asked[0].StartTime).To(Equal(start))
		Expect(*f.asked[0].EndTime).To(Equal(end))
	})

	It("reads the queues' received messages and the tables' consumed write units the same way", func(ctx SpecContext) {
		for _, c := range []struct {
			read                         func(idle.Probe) (map[string]float64, error)
			namespace, metric, dimension string
		}{
			{func(p idle.Probe) (map[string]float64, error) { return p.Received(ctx, []string{"d-q"}, start, end) }, "AWS/SQS", "NumberOfMessagesReceived", "QueueName"},
			{func(p idle.Probe) (map[string]float64, error) { return p.Writes(ctx, []string{"d-q"}, start, end) }, "AWS/DynamoDB", "ConsumedWriteCapacityUnits", "TableName"},
		} {
			f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("m0"), Values: []float64{3, 4}}}}}}
			got, err := c.read(idle.Probe{Metrics: f})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(map[string]float64{"d-q": 7}))
			q := f.asked[0].MetricDataQueries[0].MetricStat
			Expect(aws.ToString(q.Metric.Namespace)).To(Equal(c.namespace))
			Expect(aws.ToString(q.Metric.MetricName)).To(Equal(c.metric))
			Expect(aws.ToString(q.Metric.Dimensions[0].Name)).To(Equal(c.dimension))
			Expect(aws.ToString(q.Metric.Dimensions[0].Value)).To(Equal("d-q"))
		}
	})

	It("refuses a result CloudWatch couldn't compute, rather than reading it as zero", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("m0"), StatusCode: cwtypes.StatusCodeForbidden}}},
		}}
		_, err := idle.Probe{Metrics: f}.Invocations(ctx, []string{"d-edge"}, start, end)
		Expect(err).To(MatchError(ContainSubstring("status Forbidden")))
	})

	It("refuses a result CloudWatch failed to compute", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("m0"), StatusCode: cwtypes.StatusCodeInternalError, Values: []float64{0}}}},
		}}
		_, err := idle.Probe{Metrics: f}.Invocations(ctx, []string{"d-edge"}, start, end)
		Expect(err).To(MatchError(ContainSubstring("status InternalError")))
	})

	It("refuses an answer to a query it didn't send", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("f9"), Values: []float64{1}}}},
		}}
		_, err := idle.Probe{Metrics: f}.Invocations(ctx, []string{"d-edge"}, start, end)
		Expect(err).To(MatchError(ContainSubstring(`unknown query "f9"`)))
	})

	It("returns GetMetricData's error, rather than counting zero", func(ctx SpecContext) {
		denied := errors.New("AccessDenied")
		_, err := idle.Probe{Metrics: &fakeMetrics{err: denied}}.Invocations(ctx, []string{"d-edge"}, start, end)
		Expect(err).To(MatchError(denied))
	})
})
