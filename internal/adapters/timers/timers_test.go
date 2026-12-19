package timers_test

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	adapter "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// fakeScheduler keeps schedules by name and answers as Scheduler does. It
// records the GroupName of every call in groups.
type fakeScheduler struct {
	byName map[string]*scheduler.CreateScheduleInput
	calls  []string
	groups []*string
	fail   error
}

func (f *fakeScheduler) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	f.calls = append(f.calls, "create "+aws.ToString(in.Name))
	f.groups = append(f.groups, in.GroupName)
	if f.fail != nil {
		return nil, f.fail
	}
	if _, ok := f.byName[aws.ToString(in.Name)]; ok {
		return nil, &types.ConflictException{Message: aws.String("exists")}
	}
	f.byName[aws.ToString(in.Name)] = in
	return &scheduler.CreateScheduleOutput{}, nil
}

func (f *fakeScheduler) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	f.calls = append(f.calls, "get "+aws.ToString(in.Name))
	f.groups = append(f.groups, in.GroupName)
	c, ok := f.byName[aws.ToString(in.Name)]
	if !ok {
		return nil, &types.ResourceNotFoundException{Message: aws.String("missing")}
	}
	return &scheduler.GetScheduleOutput{Name: c.Name, ScheduleExpression: c.ScheduleExpression, Target: c.Target, State: types.ScheduleStateEnabled}, nil
}

func (f *fakeScheduler) UpdateSchedule(_ context.Context, in *scheduler.UpdateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.UpdateScheduleOutput, error) {
	f.calls = append(f.calls, "update "+aws.ToString(in.Name))
	f.groups = append(f.groups, in.GroupName)
	f.byName[aws.ToString(in.Name)] = &scheduler.CreateScheduleInput{
		Name: in.Name, ScheduleExpression: in.ScheduleExpression, Target: in.Target,
		FlexibleTimeWindow: in.FlexibleTimeWindow, ActionAfterCompletion: in.ActionAfterCompletion,
		ScheduleExpressionTimezone: in.ScheduleExpressionTimezone, State: in.State,
	}
	return &scheduler.UpdateScheduleOutput{}, nil
}

func (f *fakeScheduler) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	f.calls = append(f.calls, "delete "+aws.ToString(in.Name))
	f.groups = append(f.groups, in.GroupName)
	if _, ok := f.byName[aws.ToString(in.Name)]; !ok {
		return nil, &types.ResourceNotFoundException{Message: aws.String("missing")}
	}
	delete(f.byName, aws.ToString(in.Name))
	return &scheduler.DeleteScheduleOutput{}, nil
}

type fakeSQS struct{ sent []*sqs.SendMessageInput }

func (f *fakeSQS) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.sent = append(f.sent, in)
	return &sqs.SendMessageOutput{}, nil
}

var t0 = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

var _ = Describe("The Scheduler adapter", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(20)), func() {
	var (
		api *fakeScheduler
		s   adapter.Scheduler
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		api = &fakeScheduler{byName: map[string]*scheduler.CreateScheduleInput{}}
		s = adapter.Scheduler{API: api, Queue: "arn:aws:sqs:us-east-1:000000000000:thresh-timers", Role: "arn:aws:iam::000000000000:role/timers", Now: func() time.Time { return t0 }}
	})

	It("creates a one-time schedule named for the kind and entity that deletes itself and sends the Fired message", func(ctx SpecContext) {
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 2, t0.Add(20*time.Minute+300*time.Millisecond))).To(Succeed())
		in := api.byName["job_timeout-01J0JOB"]
		Expect(in).NotTo(BeNil())
		Expect(aws.ToString(in.ScheduleExpression)).To(Equal("at(2026-12-03T12:20:01)"), "rounded up to the next whole second")
		Expect(in.ActionAfterCompletion).To(Equal(types.ActionAfterCompletionDelete))
		Expect(in.FlexibleTimeWindow.Mode).To(Equal(types.FlexibleTimeWindowModeOff))
		Expect(aws.ToString(in.Target.Arn)).To(Equal(s.Queue))
		Expect(aws.ToString(in.Target.RoleArn)).To(Equal(s.Role))
		Expect(aws.ToString(in.Target.Input)).To(MatchJSON(`{"kind":"job_timeout","entity":"01J0JOB","epoch":2}`))
	})

	It("updates the schedule when it is armed again, so one schedule carries the newer epoch", func(ctx SpecContext) {
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 1, t0)).To(Succeed())
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 2, t0.Add(time.Hour))).To(Succeed())
		Expect(api.calls).To(Equal([]string{"create job_timeout-01J0JOB", "create job_timeout-01J0JOB", "update job_timeout-01J0JOB"}))
		Expect(api.byName).To(HaveLen(1))
		Expect(aws.ToString(api.byName["job_timeout-01J0JOB"].Target.Input)).To(MatchJSON(`{"kind":"job_timeout","entity":"01J0JOB","epoch":2}`))
	})

	It("deletes the schedule on Disarm, and succeeds when there is none", func(ctx SpecContext) {
		Expect(s.Arm(ctx, "build_lifetime", "01J0BLD", 1, t0)).To(Succeed())
		Expect(s.Disarm(ctx, "build_lifetime", "01J0BLD")).To(Succeed())
		Expect(s.Disarm(ctx, "build_lifetime", "01J0BLD")).To(Succeed())
		Expect(api.byName).To(BeEmpty())
	})

	It("sets a deadline already due MinLead ahead, rather than in the past", func(ctx SpecContext) {
		Expect(s.Arm(ctx, "env_lifetime", "01J0ENV", 3, t0.Add(-time.Hour))).To(Succeed())
		Expect(aws.ToString(api.byName["env_lifetime-01J0ENV"].ScheduleExpression)).To(Equal("at(2026-12-03T12:00:05)"))
	})

	It("leaves the reconciler's schedule alone when it is ensured again, so its interval doesn't restart", Label(testsupport.Req(17)), func(ctx SpecContext) {
		Expect(s.EnsureRate(ctx, timers.ReconcilerSchedule, 5*time.Minute, `{"kind":"reconcile"}`)).To(Succeed())
		Expect(s.EnsureRate(ctx, timers.ReconcilerSchedule, 5*time.Minute, `{"kind":"reconcile"}`)).To(Succeed())
		Expect(api.calls).To(Equal([]string{"get thresh-reconciler", "create thresh-reconciler", "get thresh-reconciler"}))

		Expect(s.EnsureRate(ctx, timers.ReconcilerSchedule, 10*time.Minute, `{"kind":"reconcile"}`)).To(Succeed())
		Expect(api.calls[3:]).To(Equal([]string{"get thresh-reconciler", "create thresh-reconciler", "update thresh-reconciler"}))
		Expect(aws.ToString(api.byName[timers.ReconcilerSchedule].ScheduleExpression)).To(Equal("rate(10 minutes)"))
	})

	// every makes each call the adapter has: create, update, get and delete.
	every := func(ctx SpecContext, s adapter.Scheduler) {
		GinkgoHelper()
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 1, t0)).To(Succeed())
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 2, t0)).To(Succeed())
		Expect(s.Disarm(ctx, "job_timeout", "01J0JOB")).To(Succeed())
		Expect(timers.ArmReconciler(ctx, s, 5*time.Minute)).To(Succeed())
		Expect(timers.DisarmReconciler(ctx, s, s, t0)).To(Succeed())
		Expect(api.calls).To(ConsistOf(HavePrefix("create"), HavePrefix("create"), HavePrefix("update"), HavePrefix("delete"),
			HavePrefix("get"), HavePrefix("create"), HavePrefix("delete"), HavePrefix("create")))
	}

	It("names its group on every call, so deployments sharing an account keep their own schedules", func(ctx SpecContext) {
		s.Group = "thresh-stead"
		every(ctx, s)
		Expect(api.groups).To(HaveEach(HaveValue(Equal("thresh-stead"))))
	})

	It("names no group with an empty one, for the account's default group", func(ctx SpecContext) {
		every(ctx, s)
		Expect(api.groups).To(HaveEach(BeNil()))
	})

	DescribeTable("checks a group name as Scheduler does",
		func(group string, ok bool) {
			err := adapter.CheckGroup(group)
			if ok {
				Expect(err).NotTo(HaveOccurred())
			} else {
				Expect(err).To(MatchError(ContainSubstring("not a schedule group name")))
			}
		},
		Entry("empty, for the default group", "", true),
		Entry("a deployment's name", "thresh-stead", true),
		Entry("letters, digits, -, _ and .", "Thresh_1.sandbox-2", true),
		Entry("64 characters", strings.Repeat("g", 64), true),
		Entry("65 characters", strings.Repeat("g", 65), false),
		Entry("a slash", "thresh/stead", false),
		Entry("a space", "thresh stead", false),
	)

	It("refuses an entity that would make a name Scheduler refuses", func(ctx SpecContext) {
		Expect(s.Arm(ctx, "job_timeout", "has space", 1, t0)).To(MatchError(ContainSubstring("not a schedule name")))
		Expect(api.calls).To(BeEmpty())
	})

	It("passes on an error other than a conflict", func(ctx SpecContext) {
		api.fail = errors.New("throttled")
		Expect(s.Arm(ctx, "job_timeout", "01J0JOB", 1, t0)).To(MatchError(ContainSubstring("throttled")))
	})

	DescribeTable("writes the reconciler's interval as a rate() of whole minutes",
		func(every time.Duration, want string) {
			Expect(s.EnsureRate(context.Background(), timers.ReconcilerSchedule, every, `{"kind":"reconcile"}`)).To(Succeed())
			in := api.byName[timers.ReconcilerSchedule]
			Expect(aws.ToString(in.ScheduleExpression)).To(Equal(want))
			Expect(in.ActionAfterCompletion).To(Equal(types.ActionAfterCompletionNone))
		},
		Entry("five minutes", 5*time.Minute, "rate(5 minutes)"),
		Entry("one minute, singular", time.Minute, "rate(1 minute)"),
		Entry("less than a minute, rounded up", 10*time.Second, "rate(1 minute)"),
		Entry("a part minute, rounded up", 90*time.Second, "rate(2 minutes)"),
	)
})

var _ = Describe("The SQS delay adapter", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(20)), func() {
	var (
		api *fakeSQS
		d   adapter.Delay
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		api = &fakeSQS{}
		d = adapter.Delay{API: api, QueueURL: "http://sqs/000000000000/thresh-timers", Now: func() time.Time { return t0 }}
	})

	DescribeTable("delays the Fired message until the deadline, in whole seconds",
		func(in time.Duration, want int32) {
			Expect(d.Arm(context.Background(), "heartbeat_loss", "01J0ENV", 7, t0.Add(in))).To(Succeed())
			Expect(api.sent).To(HaveLen(1))
			Expect(api.sent[0].DelaySeconds).To(Equal(want))
			Expect(aws.ToString(api.sent[0].QueueUrl)).To(Equal(d.QueueURL))
			Expect(aws.ToString(api.sent[0].MessageBody)).To(MatchJSON(`{"kind":"heartbeat_loss","entity":"01J0ENV","epoch":7}`))
		},
		Entry("two minutes", 2*time.Minute, int32(120)),
		Entry("a part second, rounded up", 1500*time.Millisecond, int32(2)),
		Entry("the longest delay", 15*time.Minute, int32(900)),
		Entry("a deadline already past, at once", -time.Minute, int32(0)),
	)

	It("refuses a deadline beyond 15 minutes rather than chaining delays", func(ctx SpecContext) {
		Expect(d.Arm(ctx, "heartbeat_loss", "01J0ENV", 7, t0.Add(15*time.Minute+time.Second))).To(MatchError(ContainSubstring("beyond an SQS delay")))
		Expect(api.sent).To(BeEmpty())
	})

	It("does nothing on Disarm, since a delayed message can't be withdrawn", func(ctx SpecContext) {
		Expect(d.Disarm(ctx, "heartbeat_loss", "01J0ENV")).To(Succeed())
		Expect(api.sent).To(BeEmpty())
	})
})

var _ = Describe("The pipeline schedules adapter", Label(testsupport.Unit, testsupport.Req(30)), func() {
	var (
		api *fakeScheduler
		ps  adapter.PipelineSchedules
	)

	BeforeEach(func() {
		api = &fakeScheduler{byName: map[string]*scheduler.CreateScheduleInput{}}
		ps = adapter.PipelineSchedules{API: api, Queue: "arn:aws:sqs:us-east-1:000000000000:thresh-timers", Role: "arn:aws:iam::000000000000:role/thresh-timers"}
	})

	put := func(ctx SpecContext, sc schedule.Schedule) *scheduler.CreateScheduleInput {
		GinkgoHelper()
		c, err := schedule.ParseCron(sc.Cronline)
		Expect(err).NotTo(HaveOccurred())
		Expect(ps.Put(ctx, sc, c)).To(Succeed())
		return api.byName[adapter.SchedulePrefix+sc.ID]
	}

	It("keeps a recurring cron schedule sending the schedule's timer at its epoch, in UTC unless the cronline names a zone", func(ctx SpecContext) {
		in := put(ctx, schedule.Schedule{ID: "S1", PipelineID: "P1", Cronline: "17 9 * * *", Enabled: true, Epoch: 3})
		Expect(aws.ToString(in.ScheduleExpression)).To(Equal("cron(17 9 * * ? *)"))
		Expect(in.ScheduleExpressionTimezone).To(BeNil())
		Expect(in.State).To(Equal(types.ScheduleStateEnabled))
		Expect(in.ActionAfterCompletion).To(Equal(types.ActionAfterCompletionNone))
		Expect(aws.ToString(in.Target.Arn)).To(Equal(ps.Queue))
		Expect(aws.ToString(in.Target.RoleArn)).To(Equal(ps.Role))
		Expect(aws.ToString(in.Target.Input)).To(MatchJSON(`{"kind":"pipeline_schedule","entity":"P1/S1","epoch":3}`))

		in = put(ctx, schedule.Schedule{ID: "S1", PipelineID: "P1", Cronline: "0 6 * * MON Europe/London", Epoch: 4})
		Expect(api.calls).To(Equal([]string{"create pipeline-schedule-S1", "create pipeline-schedule-S1", "update pipeline-schedule-S1"}), "a schedule that exists is updated")
		Expect(aws.ToString(in.ScheduleExpressionTimezone)).To(Equal("Europe/London"))
		Expect(in.State).To(Equal(types.ScheduleStateDisabled), "a disabled schedule's Scheduler schedule is too")
		Expect(aws.ToString(in.Target.Input)).To(ContainSubstring(`"epoch":4`))

		Expect(ps.Delete(ctx, "S1")).To(Succeed())
		Expect(ps.Delete(ctx, "S1")).To(Succeed(), "one already gone")
		Expect(api.byName).To(BeEmpty())
	})

	It("names its group on every call, and none with an empty one", func(ctx SpecContext) {
		c, err := schedule.ParseCron("@daily")
		Expect(err).NotTo(HaveOccurred())
		sc := schedule.Schedule{ID: "S1", PipelineID: "P1", Cronline: "@daily", Enabled: true}
		for _, group := range []string{"thresh-stead", ""} {
			api.groups = nil
			ps.Group = group
			Expect(ps.Put(ctx, sc, c)).To(Succeed())
			Expect(ps.Put(ctx, sc, c)).To(Succeed())
			Expect(ps.Delete(ctx, "S1")).To(Succeed())
			Expect(api.groups).To(HaveLen(4), "create, create, update and delete")
			if group == "" {
				Expect(api.groups).To(HaveEach(BeNil()))
			} else {
				Expect(api.groups).To(HaveEach(HaveValue(Equal(group))))
			}
		}
	})

	It("refuses an ID Scheduler can't name", func(ctx SpecContext) {
		c, err := schedule.ParseCron("@daily")
		Expect(err).NotTo(HaveOccurred())
		Expect(ps.Put(ctx, schedule.Schedule{ID: "has space", Cronline: "@daily"}, c)).To(HaveOccurred())
		Expect(api.calls).To(BeEmpty())
	})
})
