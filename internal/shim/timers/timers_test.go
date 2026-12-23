package timers_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/shim/timers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const queueArn = "arn:aws:sqs:us-east-1:000000000000:thresh-timers"

var _ = Describe("The scheduler shim", Label(testsupport.Unit, testsupport.Req(21)), func() {
	var (
		fake *fakeSQS
		cfg  timers.Config
		shim *timers.Shim
		api  *scheduler.Client
	)

	// start makes a shim over cfg and runs it until the spec ends, or
	// until the stop it returns is called.
	start := func() (stop func()) {
		GinkgoHelper()
		var err error
		shim, err = timers.New(cfg, fake, discard)
		Expect(err).NotTo(HaveOccurred())
		api = client(shim.Handler(), "http://scheduler.test")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- shim.Run(ctx) }()
		var once sync.Once
		stop = func() {
			once.Do(func() {
				cancel()
				Eventually(done).Should(Receive(BeNil()))
			})
		}
		DeferCleanup(stop)
		return stop
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		fake = &fakeSQS{}
		cfg = timers.Config{Region: "us-east-1", RetryInterval: 50 * time.Millisecond}
	})

	It("sends a due schedule's input to its queue once, then deletes it", func(ctx SpecContext) {
		start()
		due := whole(time.Now())
		out, err := api.CreateSchedule(ctx, oneTime("job-timeout-01J0JOB", queueArn, `{"kind":"job_timeout","epoch":2}`, due))
		Expect(err).NotTo(HaveOccurred())
		Expect(aws.ToString(out.ScheduleArn)).To(Equal("arn:aws:scheduler:us-east-1:000000000000:schedule/default/job-timeout-01J0JOB"))

		got, err := api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("job-timeout-01J0JOB")})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.ActionAfterCompletion).To(Equal(types.ActionAfterCompletionDelete))
		Expect(aws.ToString(got.Target.Input)).To(Equal(`{"kind":"job_timeout","epoch":2}`))
		Expect(*got.CreationDate).To(BeTemporally("~", time.Now(), 2*time.Second))

		Eventually(fake.Sent).WithTimeout(3 * time.Second).Should(HaveLen(1))
		s := fake.Sent()[0]
		Expect(s.queueURL).To(Equal("http://sqs/000000000000/thresh-timers"))
		Expect(s.body).To(Equal(`{"kind":"job_timeout","epoch":2}`))
		Expect(s.at).To(BeTemporally(">=", due))
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("job-timeout-01J0JOB")})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		Consistently(fake.Sent).WithTimeout(300 * time.Millisecond).Should(HaveLen(1))
	})

	It("keeps a schedule whose ActionAfterCompletion is NONE, and fires it once", func(ctx SpecContext) {
		start()
		in := oneTime("keep", queueArn, "x", time.Now())
		in.ActionAfterCompletion = types.ActionAfterCompletionNone
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(1))
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("keep")})
		Expect(err).NotTo(HaveOccurred())
		Consistently(fake.Sent).WithTimeout(300 * time.Millisecond).Should(HaveLen(1))
	})

	It("delivers nothing for a schedule deleted before it is due, and refuses a second delete", func(ctx SpecContext) {
		start()
		_, err := api.CreateSchedule(ctx, oneTime("build-lifetime-01J0BLD", queueArn, "x", whole(time.Now()).Add(time.Second)))
		Expect(err).NotTo(HaveOccurred())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("build-lifetime-01J0BLD")})
		Expect(err).NotTo(HaveOccurred())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("build-lifetime-01J0BLD")})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		Consistently(fake.Sent).WithTimeout(2500 * time.Millisecond).Should(BeEmpty())
	})

	It("refuses a duplicate name, but answers a retry of the same request with the same client token as the first", func(ctx SpecContext) {
		start()
		in := oneTime("dup", queueArn, "x", time.Now().Add(time.Hour))
		in.ClientToken = aws.String("token-1")
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		_, err = api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		in.Target.Input = aws.String("changed")
		_, err = api.CreateSchedule(ctx, in)
		Expect(errorCode(err)).To(Equal("ConflictException"), "a changed request under the same token")
		in.ClientToken = aws.String("token-2")
		_, err = api.CreateSchedule(ctx, in)
		Expect(errorCode(err)).To(Equal("ConflictException"))
	})

	It("fires a rate() schedule every interval and keeps it until it is deleted", func(ctx SpecContext) {
		cfg.Minute = 100 * time.Millisecond
		start()
		in := oneTime("thresh-reconciler", queueArn, `{"kind":"reconcile"}`, time.Now())
		in.ScheduleExpression = aws.String("rate(2 minutes)")
		in.ActionAfterCompletion = types.ActionAfterCompletionNone
		// The shim makes the schedule at or after made, so its k-th firing
		// is due no earlier than k intervals after made, however long the
		// call took to return.
		made := time.Now()
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(3))
		interval := 2 * cfg.Minute
		for i, s := range fake.Sent()[:3] {
			Expect(s.at).To(BeTemporally(">=", made.Add(time.Duration(i+1)*interval)), "firing %d comes a whole interval after the one before, the first an interval after the schedule is made", i+1)
		}
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("thresh-reconciler")})
		Expect(err).NotTo(HaveOccurred())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("thresh-reconciler")})
		Expect(err).NotTo(HaveOccurred())
		n := len(fake.Sent())
		Consistently(fake.Sent).WithTimeout(500 * time.Millisecond).Should(HaveLen(n))
	})

	It("keeps a rate() schedule's next time across a restart, and fires once for intervals missed while down", func(ctx SpecContext) {
		cfg.Minute = 100 * time.Millisecond
		cfg.StateFile = filepath.Join(GinkgoT().TempDir(), "schedules.json")
		stop := start()
		in := oneTime("thresh-reconciler", queueArn, `{"kind":"reconcile"}`, time.Now())
		in.ScheduleExpression = aws.String("rate(10 minutes)")
		in.ActionAfterCompletion = types.ActionAfterCompletionNone
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		stop()
		Expect(fake.Sent()).To(BeEmpty())

		// Down for about three intervals of one second.
		time.Sleep(3500 * time.Millisecond)
		start()
		Eventually(fake.Sent).WithTimeout(time.Second).Should(HaveLen(1), "the missed firing is sent once on restart")
		Consistently(fake.Sent).WithTimeout(700*time.Millisecond).Should(HaveLen(1), "and the next is an interval later")
		Eventually(fake.Sent).WithTimeout(time.Second).Should(HaveLen(2))
	})

	It("takes the cron() expressions a pipeline schedule writes, in a time zone, and refuses others", func(ctx SpecContext) {
		// Every expression fires on a minute boundary, so the spec starts
		// well clear of one: its check that nothing fires at creation
		// would otherwise see the every-minute schedule's due firing.
		switch now := time.Now(); {
		case now.Second() == 0:
			time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Second)))
		case now.Second() >= 58:
			time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Minute + time.Second)))
		}
		start()
		for i, expr := range []string{"cron(17 9 * * ? *)", "cron(0 6 ? * MON,TUE,WED,THU,FRI *)", "cron(* * * * ? *)"} {
			in := oneTime(fmt.Sprintf("cron-%d", i), queueArn, "x", time.Now())
			in.ScheduleExpression, in.ScheduleExpressionTimezone = aws.String(expr), aws.String("Europe/London")
			in.ActionAfterCompletion = types.ActionAfterCompletionNone
			_, err := api.CreateSchedule(ctx, in)
			Expect(err).NotTo(HaveOccurred(), expr)
		}
		for i, expr := range []string{"cron(0 0 1 * MON *)", "cron(0 0 * * ? 2027)", "cron(61 0 * * ? *)"} {
			in := oneTime(fmt.Sprintf("bad-%d", i), queueArn, "x", time.Now())
			in.ScheduleExpression = aws.String(expr)
			_, err := api.CreateSchedule(ctx, in)
			Expect(errorCode(err)).To(Equal("ValidationException"), expr)
		}
		Consistently(fake.Sent).WithTimeout(200*time.Millisecond).Should(BeEmpty(), "a cron() schedule fires on its next minute, not when made")
	})

	It("refuses a rate() of no time", func(ctx SpecContext) {
		start()
		in := oneTime("zero", queueArn, "x", time.Now())
		in.ScheduleExpression = aws.String("rate(0 minutes)")
		_, err := api.CreateSchedule(ctx, in)
		Expect(errorCode(err)).To(Equal("ValidationException"))
	})

	It("never fires a disabled schedule", func(ctx SpecContext) {
		start()
		in := oneTime("off", queueArn, "x", time.Now())
		in.State = types.ScheduleStateDisabled
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Consistently(fake.Sent).WithTimeout(1500 * time.Millisecond).Should(BeEmpty())
	})

	It("doesn't fire a kept schedule again after a restart", func(ctx SpecContext) {
		cfg.StateFile = filepath.Join(GinkgoT().TempDir(), "schedules.json")
		start()
		in := oneTime("kept", queueArn, "x", time.Now())
		in.ActionAfterCompletion = types.ActionAfterCompletionNone
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(1))
		Eventually(func() (string, error) {
			data, err := os.ReadFile(cfg.StateFile)
			return string(data), err
		}).Should(ContainSubstring(`"Fired":true`))
		start()
		Consistently(fake.Sent).WithTimeout(500 * time.Millisecond).Should(HaveLen(1))
	})

	It("keeps memory as the state file has it when a save fails", func(ctx SpecContext) {
		dir := GinkgoT().TempDir()
		cfg.StateFile = filepath.Join(dir, "schedules.json")
		start()
		_, err := api.CreateSchedule(ctx, oneTime("before", queueArn, "x", time.Now().Add(time.Hour)))
		Expect(err).NotTo(HaveOccurred())
		Expect(os.Chmod(dir, 0o500)).To(Succeed())
		DeferCleanup(os.Chmod, dir, os.FileMode(0o700))
		_, err = api.CreateSchedule(ctx, oneTime("unsaved", queueArn, "x", time.Now()))
		Expect(err).To(HaveOccurred())
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("unsaved")})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("before")})
		Expect(err).To(HaveOccurred())
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("before")})
		Expect(err).NotTo(HaveOccurred())
		Consistently(fake.Sent).WithTimeout(1500 * time.Millisecond).Should(BeEmpty())
	})

	It("doesn't carry a failed send's retry over to a schedule made again under its name", func(ctx SpecContext) {
		fake.fail = 1
		cfg.RetryInterval = time.Hour
		start()
		_, err := api.CreateSchedule(ctx, oneTime("again", queueArn, "first", time.Now()))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() int { fake.mu.Lock(); defer fake.mu.Unlock(); return fake.fail }).Should(BeZero())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("again")})
		Expect(err).NotTo(HaveOccurred())
		_, err = api.CreateSchedule(ctx, oneTime("again", queueArn, "second", time.Now()))
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].body).To(Equal("second"))
	})

	It("moves a schedule's due time on update, as Arm does after ConflictException, and refuses to update a missing one", func(ctx SpecContext) {
		start()
		_, err := api.CreateSchedule(ctx, oneTime("moved", queueArn, `{"epoch":1}`, time.Now().Add(time.Hour)))
		Expect(err).NotTo(HaveOccurred())
		c := oneTime("moved", queueArn, `{"epoch":2}`, time.Now())
		_, err = api.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: c.Name, ScheduleExpression: c.ScheduleExpression, FlexibleTimeWindow: c.FlexibleTimeWindow,
			Target: c.Target, ActionAfterCompletion: c.ActionAfterCompletion,
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].body).To(Equal(`{"epoch":2}`))

		_, err = api.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: aws.String("absent"), ScheduleExpression: c.ScheduleExpression, FlexibleTimeWindow: c.FlexibleTimeWindow, Target: c.Target,
		})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
	})

	It("reads an at() expression in its time zone", func(ctx SpecContext) {
		start()
		ny, err := time.LoadLocation("America/New_York")
		Expect(err).NotTo(HaveOccurred())
		due := whole(time.Now())
		in := oneTime("zoned", queueArn, "x", due)
		in.ScheduleExpression = aws.String("at(" + due.In(ny).Format("2006-01-02T15:04:05") + ")")
		in.ScheduleExpressionTimezone = aws.String("America/New_York")
		_, err = api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(3 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].at).To(BeTemporally("~", due, 500*time.Millisecond))
	})

	It("adds the firing delay to every due time", func(ctx SpecContext) {
		cfg.FiringDelay = 1500 * time.Millisecond
		start()
		due := whole(time.Now())
		_, err := api.CreateSchedule(ctx, oneTime("late", queueArn, "x", due))
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(4 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].at).To(BeTemporally(">=", due.Add(cfg.FiringDelay)))
	})

	It("tries a send SQS refuses again until it succeeds", func(ctx SpecContext) {
		fake.fail = 3
		start()
		_, err := api.CreateSchedule(ctx, oneTime("retried", queueArn, "x", time.Now()))
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(3 * time.Second).Should(HaveLen(1))
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("retried")})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
	})

	It("fires schedules created before a restart, from its state file", func(ctx SpecContext) {
		cfg.StateFile = filepath.Join(GinkgoT().TempDir(), "schedules.json")
		first, err := timers.New(cfg, fake, discard)
		Expect(err).NotTo(HaveOccurred())
		_, err = client(first.Handler(), "http://scheduler.test").CreateSchedule(ctx, oneTime("survivor", queueArn, `{"epoch":7}`, whole(time.Now())))
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.StateFile).To(BeAnExistingFile())

		start()
		Eventually(fake.Sent).WithTimeout(3 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].body).To(Equal(`{"epoch":7}`))
		// The shim saves after it sends, so a crash between the two fires
		// the schedule again: at least once, as Scheduler delivers.
		Eventually(func() (string, error) {
			data, err := os.ReadFile(cfg.StateFile)
			return string(data), err
		}).Should(Equal("[]"))
	})

	It("sends a FIFO target's message group", func(ctx SpecContext) {
		start()
		in := oneTime("fifo", "arn:aws:sqs:us-east-1:000000000000:q.fifo", "x", time.Now())
		in.Target.SqsParameters = &types.SqsParameters{MessageGroupId: aws.String("g1")}
		_, err := api.CreateSchedule(ctx, in)
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(2 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].group).To(Equal("g1"))
	})

	DescribeTable("refuses what the shim doesn't model, with ValidationException",
		func(ctx SpecContext, change func(*scheduler.CreateScheduleInput)) {
			start()
			in := oneTime("refused", queueArn, "x", time.Now().Add(time.Hour))
			change(in)
			_, err := api.CreateSchedule(ctx, in)
			Expect(errorCode(err)).To(Equal("ValidationException"))
			Expect(fake.Sent()).To(BeEmpty())
		},
		Entry("a cron expression naming a year", func(in *scheduler.CreateScheduleInput) { in.ScheduleExpression = aws.String("cron(0 12 * * ? 2027)") }),
		Entry("a target that isn't an SQS queue", func(in *scheduler.CreateScheduleInput) {
			in.Target.Arn = aws.String("arn:aws:lambda:us-east-1:000000000000:function:f")
		}),
		Entry("an unknown time zone", func(in *scheduler.CreateScheduleInput) { in.ScheduleExpressionTimezone = aws.String("Mars/Olympus") }),
		Entry("a name Scheduler refuses", func(in *scheduler.CreateScheduleInput) { in.Name = aws.String("has space") }),
		Entry("no input to send", func(in *scheduler.CreateScheduleInput) { in.Target.Input = nil }),
		Entry("a flexible window with no maximum", func(in *scheduler.CreateScheduleInput) {
			in.FlexibleTimeWindow = &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeFlexible}
		}),
	)

	It("answers a schedule group neither default nor configured as missing, on every operation", func(ctx SpecContext) {
		cfg.Groups = []string{"thresh-stead"}
		start()
		in := oneTime("grouped", queueArn, "x", time.Now().Add(time.Hour))
		in.GroupName = aws.String("other")
		_, err := api.CreateSchedule(ctx, in)
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		_, err = api.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: in.Name, GroupName: in.GroupName, ScheduleExpression: in.ScheduleExpression,
			FlexibleTimeWindow: in.FlexibleTimeWindow, Target: in.Target,
		})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: in.Name, GroupName: in.GroupName})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: in.Name, GroupName: in.GroupName})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
	})

	It("keeps a schedule of the same name apart in each group it serves, and fires each to its own target", func(ctx SpecContext) {
		cfg.Groups = []string{"thresh-stead", "thresh-sandbox"}
		cfg.StateFile = filepath.Join(GinkgoT().TempDir(), "schedules.json")
		stop := start()
		later := time.Now().Add(time.Hour)
		for _, g := range []string{"thresh-stead", "thresh-sandbox"} {
			in := oneTime("thresh-reconciler", "arn:aws:sqs:us-east-1:000000000000:"+g+"-timers", g, later)
			in.GroupName = aws.String(g)
			out, err := api.CreateSchedule(ctx, in)
			Expect(err).NotTo(HaveOccurred(), "a name is unique only within its group")
			Expect(aws.ToString(out.ScheduleArn)).To(Equal("arn:aws:scheduler:us-east-1:000000000000:schedule/" + g + "/thresh-reconciler"))
		}
		_, err := api.CreateSchedule(ctx, oneTime("thresh-reconciler", queueArn, "default", later))
		Expect(err).NotTo(HaveOccurred(), "nor does the default group's collide")

		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String("thresh-reconciler"), GroupName: aws.String("thresh-sandbox")})
		Expect(err).NotTo(HaveOccurred())
		got, err := api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("thresh-reconciler"), GroupName: aws.String("thresh-stead")})
		Expect(err).NotTo(HaveOccurred(), "deleting one group's schedule leaves the other's")
		Expect(aws.ToString(got.GroupName)).To(Equal("thresh-stead"))
		Expect(aws.ToString(got.Target.Input)).To(Equal("thresh-stead"))
		got, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("thresh-reconciler")})
		Expect(err).NotTo(HaveOccurred())
		Expect(aws.ToString(got.GroupName)).To(Equal(timers.DefaultGroup))
		Expect(aws.ToString(got.Target.Input)).To(Equal("default"))

		// Each fires to its own target, after a restart from the state file
		// too.
		stop()
		in := oneTime("thresh-reconciler", "arn:aws:sqs:us-east-1:000000000000:thresh-stead-timers", "thresh-stead", time.Now())
		in.GroupName = aws.String("thresh-stead")
		start()
		_, err = api.UpdateSchedule(ctx, &scheduler.UpdateScheduleInput{
			Name: in.Name, GroupName: in.GroupName, ScheduleExpression: in.ScheduleExpression,
			FlexibleTimeWindow: in.FlexibleTimeWindow, Target: in.Target, ActionAfterCompletion: in.ActionAfterCompletion,
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(fake.Sent).WithTimeout(3 * time.Second).Should(HaveLen(1))
		Expect(fake.Sent()[0].queueURL).To(HaveSuffix("/thresh-stead-timers"))
		Consistently(fake.Sent).WithTimeout(time.Second).Should(HaveLen(1), "the default group's, due in an hour, waits")
	})
})

var _ = Describe("FromEnv", Label(testsupport.Unit), func() {
	It("defaults to :9090, memory and no delay, and reads a delay", func() {
		cfg, err := timers.FromEnv(func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Listen).To(Equal(":9090"))
		Expect(cfg.StateFile).To(BeEmpty())
		Expect(cfg.FiringDelay).To(BeZero())
		env := map[string]string{timers.EnvFiringDelay: "60s"}
		cfg, err = timers.FromEnv(func(k string) string { return env[k] })
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.FiringDelay).To(Equal(time.Minute))
		env[timers.EnvFiringDelay] = "soon"
		_, err = timers.FromEnv(func(k string) string { return env[k] })
		Expect(err).To(MatchError(ContainSubstring("SHIM_FIRING_DELAY")))
	})

	It("serves the default group alone, or with the groups SHIM_SCHEDULE_GROUPS lists", func() {
		cfg, err := timers.FromEnv(func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Groups).To(BeEmpty())
		env := map[string]string{timers.EnvGroups: "thresh,thresh-sandbox"}
		cfg, err = timers.FromEnv(func(k string) string { return env[k] })
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Groups).To(Equal([]string{"thresh", "thresh-sandbox"}))
		for _, bad := range []string{"thresh/stead", "thresh,", "a b"} {
			env[timers.EnvGroups] = bad
			_, err = timers.FromEnv(func(k string) string { return env[k] })
			Expect(err).To(MatchError(ContainSubstring("SHIM_SCHEDULE_GROUPS")), bad)
		}
	})
})
