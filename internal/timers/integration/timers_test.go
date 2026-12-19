package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedtypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	adapter "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("Timers against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(23)), func() {
	var (
		schedules *scheduler.Client
		queues    *sqs.Client
		queueURL  string
		sched     adapter.Scheduler
		router    *timers.Router
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
		schedules = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})
		queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
	})

	BeforeEach(func(ctx SpecContext) {
		out, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(unique("timers-spec"))})
		Expect(err).NotTo(HaveOccurred())
		queueURL = aws.ToString(out.QueueUrl)
		DeferCleanup(func(ctx context.Context) {
			_, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)})
		})
		attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: out.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		Expect(err).NotTo(HaveOccurred())
		sched = adapter.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers"}
		router = &timers.Router{Scheduler: sched, Delay: adapter.Delay{API: queues, QueueURL: queueURL}}
	})

	exists := func(ctx context.Context, name string) bool {
		GinkgoHelper()
		_, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(name)})
		var missing *schedtypes.ResourceNotFoundException
		if errors.As(err, &missing) {
			return false
		}
		Expect(err).NotTo(HaveOccurred())
		return true
	}

	delayed := func(ctx context.Context) int {
		GinkgoHelper()
		out, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(queueURL), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessagesDelayed}})
		Expect(err).NotTo(HaveOccurred())
		n, err := strconv.Atoi(out.Attributes[string(sqstypes.QueueAttributeNameApproximateNumberOfMessagesDelayed)])
		Expect(err).NotTo(HaveOccurred())
		return n
	}

	// deliver receives until want messages have arrived or within has
	// passed, hands them to d as the timers Lambda's event source would,
	// and deletes those d took.
	deliver := func(ctx context.Context, d *timers.Dispatcher, want int, within time.Duration) int {
		GinkgoHelper()
		got := 0
		end := time.Now().Add(within)
		for got < want && time.Now().Before(end) {
			out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL), WaitTimeSeconds: 1, MaxNumberOfMessages: 10})
			Expect(err).NotTo(HaveOccurred())
			ev := events.SQSEvent{}
			for _, m := range out.Messages {
				ev.Records = append(ev.Records, events.SQSMessage{MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body), ReceiptHandle: aws.ToString(m.ReceiptHandle)})
			}
			resp, err := d.HandleSQS(ctx, ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			for _, m := range ev.Records {
				_, err := queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(queueURL), ReceiptHandle: aws.String(m.ReceiptHandle)})
				Expect(err).NotTo(HaveOccurred())
			}
			got += len(ev.Records)
		}
		return got
	}

	It("arms a 20-minute deadline as a schedule and a 2-minute one as a delayed message with no schedule", Label(testsupport.Req(17)), func(ctx SpecContext) {
		far, near := unique("E"), unique("E")
		Expect(router.Arm(ctx, "heartbeat_loss", far, 1, time.Now().Add(20*time.Minute))).To(Succeed())
		DeferCleanup(func(ctx context.Context) { _ = sched.Delete(ctx, "heartbeat_loss-"+far) })
		Expect(exists(ctx, "heartbeat_loss-"+far)).To(BeTrue())
		Expect(delayed(ctx)).To(Equal(0))

		Expect(router.Arm(ctx, "heartbeat_loss", near, 1, time.Now().Add(2*time.Minute))).To(Succeed())
		Expect(exists(ctx, "heartbeat_loss-"+near)).To(BeFalse())
		Eventually(func() int { return delayed(ctx) }).Should(Equal(1))
	})

	It("acts once, on the newer epoch, when a re-armed deadline's two delayed messages both fire", Label(testsupport.Req(20)), func(ctx SpecContext) {
		e := newEntity()
		d := &timers.Dispatcher{}
		d.Register("heartbeat_loss", e.handler())
		env := unique("E")
		first := e.arm()
		Expect(router.Arm(ctx, "heartbeat_loss", env, first, time.Now().Add(time.Second))).To(Succeed())
		second := e.arm()
		Expect(router.Arm(ctx, "heartbeat_loss", env, second, time.Now().Add(2*time.Second))).To(Succeed())
		Expect(deliver(ctx, d, 2, 10*time.Second)).To(Equal(2), "both delayed messages arrive")
		Expect(e.Applied()).To(Equal([]int64{second}))
	})

	It("fires only the newer epoch of a re-armed Scheduler deadline", Label(testsupport.Req(20)), func(ctx SpecContext) {
		e := newEntity()
		d := &timers.Dispatcher{}
		d.Register("job_timeout", e.handler())
		job := unique("J")
		DeferCleanup(func(ctx context.Context) { _ = sched.Delete(ctx, "job_timeout-"+job) })
		Expect(router.Arm(ctx, "job_timeout", job, e.arm(), time.Now().Add(2*time.Second))).To(Succeed())
		second := e.arm()
		Expect(router.Arm(ctx, "job_timeout", job, second, time.Now().Add(3*time.Second))).To(Succeed())
		Expect(deliver(ctx, d, 1, 10*time.Second)).To(Equal(1))
		Expect(deliver(ctx, d, 1, 3*time.Second)).To(Equal(0), "the update replaced the first schedule")
		Expect(e.Applied()).To(Equal([]int64{second}))
		Expect(exists(ctx, "job_timeout-"+job)).To(BeFalse(), "a fired schedule deletes itself")
	})

	It("applies a fired message delivered twice once", Label(testsupport.Req(20)), func(ctx SpecContext) {
		e := newEntity()
		d := &timers.Dispatcher{}
		d.Register("teardown_grace", e.handler())
		env, epoch := unique("E"), e.arm()
		Expect(router.Arm(ctx, "teardown_grace", env, epoch, time.Now())).To(Succeed())
		Expect(router.Arm(ctx, "teardown_grace", env, epoch, time.Now())).To(Succeed())
		Expect(deliver(ctx, d, 2, 5*time.Second)).To(Equal(2))
		Expect(e.Applied()).To(Equal([]int64{epoch}))
	})

	It("keeps one reconciler schedule however often it is armed, and none once disarmed but one final pass", Label(testsupport.Req(17)), func(ctx SpecContext) {
		final := time.Now().Add(time.Hour)
		DeferCleanup(func(ctx context.Context) {
			_ = sched.Delete(ctx, timers.ReconcilerSchedule)
			_ = sched.Disarm(ctx, timers.Reconcile, timers.FinalPass)
		})
		Expect(timers.ArmReconciler(ctx, sched, 5*time.Minute)).To(Succeed())
		first, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule)})
		Expect(err).NotTo(HaveOccurred())
		Expect(timers.ArmReconciler(ctx, sched, 5*time.Minute)).To(Succeed())
		got, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule)})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.LastModificationDate).To(Equal(first.LastModificationDate), "arming again leaves the schedule, and its interval, alone")
		Expect(aws.ToString(got.ScheduleExpression)).To(Equal("rate(5 minutes)"))
		Expect(aws.ToString(got.Target.Input)).To(MatchJSON(`{"kind":"reconcile"}`))

		Expect(timers.DisarmReconciler(ctx, sched, router, final)).To(Succeed())
		Expect(timers.DisarmReconciler(ctx, sched, router, final)).To(Succeed())
		Expect(exists(ctx, timers.ReconcilerSchedule)).To(BeFalse(), "an idle deployment has no reconciler schedule")
		pass, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String("reconcile-" + timers.FinalPass)})
		Expect(err).NotTo(HaveOccurred())
		Expect(aws.ToString(pass.Target.Input)).To(MatchJSON(`{"kind":"reconcile","entity":"final"}`))
	})
})

func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// entity is one item's epoch for a deadline kind, and the epochs at which
// the deadline was applied, by a write conditioned on the epoch.
type entity struct {
	mu      sync.Mutex
	epoch   int64
	applied []int64
}

func newEntity() *entity { return &entity{} }

func (e *entity) arm() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.epoch++
	return e.epoch
}

func (e *entity) handler() timers.Handler {
	return timers.Handler{
		Epoch: func(context.Context, string) (int64, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.epoch, nil
		},
		Fire: func(_ context.Context, f timers.Fired) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.epoch != f.Epoch {
				return nil
			}
			e.epoch++
			e.applied = append(e.applied, f.Epoch)
			return nil
		},
	}
}

func (e *entity) Applied() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.applied)
}
