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

// fakeSchedules answers GetSchedule from the names it holds, or with err.
type fakeSchedules struct {
	names map[string]bool
	err   error
	asked []string
}

func (f *fakeSchedules) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	f.asked = append(f.asked, aws.ToString(in.Name))
	switch {
	case f.err != nil:
		return nil, f.err
	case !f.names[aws.ToString(in.Name)]:
		return nil, &types.ResourceNotFoundException{Message: aws.String("missing")}
	}
	return &scheduler.GetScheduleOutput{Name: in.Name}, nil
}

var _ = Describe("The idle probe", Label(testsupport.Unit, testsupport.Req(17)), func() {
	It("sees the reconciler's schedule while it exists", func(ctx SpecContext) {
		f := &fakeSchedules{names: map[string]bool{timers.ReconcilerSchedule: true}}
		got, err := idle.Probe{Schedules: f}.ReconcilerScheduled(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeTrue())
		Expect(f.asked).To(Equal([]string{timers.ReconcilerSchedule}))
	})

	It("reads a schedule Scheduler doesn't find as none", func(ctx SpecContext) {
		got, err := idle.Probe{Schedules: &fakeSchedules{}}.ReconcilerScheduled(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeFalse())
	})

	It("returns any other error, rather than reading it as no schedule", func(ctx SpecContext) {
		denied := errors.New("AccessDeniedException")
		_, err := idle.Probe{Schedules: &fakeSchedules{err: denied}}.ReconcilerScheduled(ctx)
		Expect(err).To(MatchError(denied))
	})
})

// fakeMetrics answers GetMetricData with pages, in order.
type fakeMetrics struct {
	pages []*cloudwatch.GetMetricDataOutput
	asked []*cloudwatch.GetMetricDataInput
}

func (f *fakeMetrics) GetMetricData(_ context.Context, in *cloudwatch.GetMetricDataInput, _ ...func(*cloudwatch.Options)) (*cloudwatch.GetMetricDataOutput, error) {
	cp := *in
	f.asked = append(f.asked, &cp)
	page := f.pages[0]
	f.pages = f.pages[1:]
	return page, nil
}

var _ = Describe("The idle probe's invocation count", Label(testsupport.Unit, testsupport.Req(17)), func() {
	start := time.Date(2026, 12, 19, 16, 0, 0, 0, time.UTC)
	end := start.Add(30 * time.Minute)

	It("sums each function's Invocations across pages, and counts a function with no data as zero", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("f0"), Values: []float64{2, 1}}}, NextToken: aws.String("next")},
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("f0"), Values: []float64{4}}, {Id: aws.String("f1")}}},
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

	It("refuses a result CloudWatch couldn't compute, rather than reading it as zero", func(ctx SpecContext) {
		f := &fakeMetrics{pages: []*cloudwatch.GetMetricDataOutput{
			{MetricDataResults: []cwtypes.MetricDataResult{{Id: aws.String("f0"), StatusCode: cwtypes.StatusCodeForbidden}}},
		}}
		_, err := idle.Probe{Metrics: f}.Invocations(ctx, []string{"d-edge"}, start, end)
		Expect(err).To(MatchError(ContainSubstring("status Forbidden")))
	})
})
