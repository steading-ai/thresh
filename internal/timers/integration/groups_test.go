package integration_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	adapter "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	shim "github.com/steading-ai/thresh/internal/shim/timers"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

// Two deployments sharing an account and Region, as production and the
// sandbox do, each keep their own reconciler schedule of the same name in
// their own group. The shim here is the stack's code, run in the spec so
// it serves two groups of the spec's own and a minute of a rate() lasts a
// second; it sends to the stack's SQS.
var _ = Describe("Two deployments' reconciler schedules", Ordered, Label(testsupport.Integration, testsupport.Req(17), testsupport.Req(23)), func() {
	const stead, sandbox = "thresh-stead", "thresh-sandbox"

	var (
		queues    *sqs.Client
		schedules *scheduler.Client
		// deployment is each group's Scheduler adapter, and queue the URL
		// of the timers queue it targets.
		deployment = map[string]adapter.Scheduler{}
		queue      = map[string]string{}
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
		queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})

		s, err := shim.New(shim.Config{Region: devstack.Region, RetryInterval: 100 * time.Millisecond, Minute: time.Second, Groups: []string{stead, sandbox}},
			queues, slog.New(slog.NewTextHandler(GinkgoWriter, nil)))
		Expect(err).NotTo(HaveOccurred())
		srv := httptest.NewServer(s.Handler())
		DeferCleanup(srv.Close)
		runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
		done := make(chan error, 1)
		go func() { done <- s.Run(runCtx) }()
		DeferCleanup(func() { stop(); Eventually(done).Should(Receive(BeNil())) })
		schedules = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds})

		for _, g := range []string{stead, sandbox} {
			out, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(unique(g + "-timers"))})
			Expect(err).NotTo(HaveOccurred())
			url := aws.ToString(out.QueueUrl)
			DeferCleanup(func(ctx context.Context) {
				_, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: aws.String(url)})
			})
			attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: out.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
			Expect(err).NotTo(HaveOccurred())
			queue[g] = url
			deployment[g] = adapter.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/" + g + "-timers-scheduler", Group: g}
		}
	})

	reconciler := func(ctx context.Context, g string) *scheduler.GetScheduleOutput {
		GinkgoHelper()
		out, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule), GroupName: aws.String(g)})
		Expect(err).NotTo(HaveOccurred())
		return out
	}

	// received counts the reconciler messages on a group's queue within
	// wait, deleting them.
	received := func(ctx context.Context, g string, wait int32) int {
		GinkgoHelper()
		out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queue[g]), WaitTimeSeconds: wait, MaxNumberOfMessages: 10})
		Expect(err).NotTo(HaveOccurred())
		for _, m := range out.Messages {
			Expect(aws.ToString(m.Body)).To(MatchJSON(`{"kind":"reconcile"}`))
			_, err := queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(queue[g]), ReceiptHandle: m.ReceiptHandle})
			Expect(err).NotTo(HaveOccurred())
		}
		return len(out.Messages)
	}

	It("keeps each deployment's thresh-reconciler targeting its own queue however often either arms it", func(ctx SpecContext) {
		for _, g := range []string{stead, sandbox} {
			DeferCleanup(func(ctx context.Context) {
				_ = timers.DisarmReconciler(ctx, deployment[g], deployment[g], time.Now().Add(time.Hour))
			})
			Expect(timers.ArmReconciler(ctx, deployment[g], time.Minute)).To(Succeed())
		}
		steadFirst := reconciler(ctx, stead)
		for range 3 {
			Expect(timers.ArmReconciler(ctx, deployment[sandbox], time.Minute)).To(Succeed())
			Expect(timers.ArmReconciler(ctx, deployment[stead], time.Minute)).To(Succeed())
		}
		for _, g := range []string{stead, sandbox} {
			got := reconciler(ctx, g)
			Expect(aws.ToString(got.GroupName)).To(Equal(g))
			Expect(aws.ToString(got.Target.Arn)).To(Equal(deployment[g].Queue), "the other deployment's arming doesn't retarget it")
			Expect(aws.ToString(got.Target.RoleArn)).To(Equal(deployment[g].Role))
		}
		Expect(reconciler(ctx, stead).LastModificationDate).To(Equal(steadFirst.LastModificationDate), "nor restart its interval")

		for _, g := range []string{stead, sandbox} {
			Eventually(func() int { return received(ctx, g, 1) }).WithContext(ctx).WithTimeout(10*time.Second).Should(BeNumerically(">", 0), g)
		}
	})

	It("keeps one deployment's thresh-reconciler firing after the other disarms its own", func(ctx SpecContext) {
		for _, g := range []string{stead, sandbox} {
			DeferCleanup(func(ctx context.Context) {
				_ = timers.DisarmReconciler(ctx, deployment[g], deployment[g], time.Now().Add(time.Hour))
			})
			Expect(timers.ArmReconciler(ctx, deployment[g], time.Minute)).To(Succeed())
		}
		Expect(timers.DisarmReconciler(ctx, deployment[sandbox], deployment[sandbox], time.Now().Add(time.Hour))).To(Succeed())
		_, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(timers.ReconcilerSchedule), GroupName: aws.String(sandbox)})
		Expect(err).To(HaveOccurred(), "the sandbox's is gone")
		Expect(aws.ToString(reconciler(ctx, stead).Target.Arn)).To(Equal(deployment[stead].Queue), "production's stays")

		// Drain what fired before the disarm, then only production's fires.
		received(ctx, sandbox, 1)
		received(ctx, stead, 0)
		Eventually(func() int { return received(ctx, stead, 1) }).WithContext(ctx).WithTimeout(10 * time.Second).Should(BeNumerically(">", 0))
		Expect(received(ctx, sandbox, 2)).To(BeZero())
	})
})
