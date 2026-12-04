package timers_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// These specs reach the shim's container only through the Scheduler SDK
// client and the endpoint the stack records, as the Timers adapter does.
var _ = Describe("The scheduler shim in the stack", Ordered, Label(testsupport.Integration, testsupport.Req(21)), func() {
	var (
		endpoints devstack.Endpoints
		api       *scheduler.Client
		queues    *sqs.Client
	)

	creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
	connect := func(e devstack.Endpoints) {
		endpoints = e
		api = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})
		queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
	}

	BeforeAll(func(ctx SpecContext) { connect(stack.Use(ctx)) })

	unique := func(prefix string) string {
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		return prefix + "-" + hex.EncodeToString(b)
	}

	// queue makes a throwaway queue and returns its URL and ARN.
	queue := func(ctx context.Context) (string, string) {
		GinkgoHelper()
		out, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(unique("timers-spec"))})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
		})
		return aws.ToString(out.QueueUrl), arnOf(ctx, queues, aws.ToString(out.QueueUrl))
	}

	// receive returns the bodies of the messages waiting on url, deleting
	// them, within wait.
	receive := func(ctx context.Context, url string, wait int32) []string {
		GinkgoHelper()
		out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(url), WaitTimeSeconds: wait, MaxNumberOfMessages: 10})
		Expect(err).NotTo(HaveOccurred())
		var bodies []string
		for _, m := range out.Messages {
			bodies = append(bodies, aws.ToString(m.Body))
			_, err := queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle})
			Expect(err).NotTo(HaveOccurred())
		}
		return bodies
	}

	It("delivers a schedule due in 5 s within 7 s, then answers GetSchedule with ResourceNotFoundException", func(ctx SpecContext) {
		url, arn := queue(ctx)
		name := unique("job-timeout")
		created := time.Now()
		_, err := api.CreateSchedule(ctx, oneTime(name, arn, `{"kind":"job_timeout","epoch":2}`, created.Add(5*time.Second)))
		Expect(err).NotTo(HaveOccurred())
		var got []string
		Eventually(func() []string { got = append(got, receive(ctx, url, 1)...); return got }).
			WithTimeout(7 * time.Second).WithPolling(10 * time.Millisecond).Should(Equal([]string{`{"kind":"job_timeout","epoch":2}`}))
		Expect(time.Since(created)).To(BeNumerically("<", 7*time.Second))
		// The shim deletes a schedule after its send succeeds, so the
		// message can arrive first.
		Eventually(func(ctx context.Context) string {
			_, err := api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(name)})
			return errorCode(err)
		}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Equal("ResourceNotFoundException"))
	})

	It("delivers nothing for a schedule deleted before it is due, and refuses a second delete", func(ctx SpecContext) {
		url, arn := queue(ctx)
		name := unique("build-lifetime")
		_, err := api.CreateSchedule(ctx, oneTime(name, arn, "cancelled", time.Now().Add(3*time.Second)))
		Expect(err).NotTo(HaveOccurred())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String(name)})
		Expect(err).NotTo(HaveOccurred())
		_, err = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String(name)})
		Expect(errorCode(err)).To(Equal("ResourceNotFoundException"))
		time.Sleep(4 * time.Second)
		Expect(receive(ctx, url, 1)).To(BeEmpty())
	})

	It("refuses a duplicate name with ConflictException", func(ctx SpecContext) {
		_, arn := queue(ctx)
		name := unique("dup")
		_, err := api.CreateSchedule(ctx, oneTime(name, arn, "x", time.Now().Add(time.Hour)))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, _ = api.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{Name: aws.String(name)})
		})
		_, err = api.CreateSchedule(ctx, oneTime(name, arn, "x", time.Now().Add(time.Hour)))
		Expect(errorCode(err)).To(Equal("ConflictException"))
	})

	It("fires a job-timeout deadline on the timers queue, carrying its epoch", func(ctx SpecContext) {
		url, err := queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(defs.Timers.Name)})
		Expect(err).NotTo(HaveOccurred())
		name := unique("job-timeout")
		body := `{"kind":"job_timeout","entity":"` + name + `","epoch":2}`
		_, err = api.CreateSchedule(ctx, oneTime(name, arnOf(ctx, queues, aws.ToString(url.QueueUrl)), body, time.Now()))
		Expect(err).NotTo(HaveOccurred())
		// Other suites may share the queue, so only this spec's message
		// is taken.
		Eventually(func(ctx context.Context) bool {
			out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: 10, VisibilityTimeout: 1})
			Expect(err).NotTo(HaveOccurred())
			for _, m := range out.Messages {
				if aws.ToString(m.Body) == body {
					_, _ = queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: url.QueueUrl, ReceiptHandle: m.ReceiptHandle})
					return true
				}
			}
			return false
		}).WithContext(ctx).WithTimeout(5 * time.Second).Should(BeTrue())
		// The shim deletes a schedule after its send succeeds, so the
		// message can arrive first.
		Eventually(func(ctx context.Context) string {
			_, err := api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(name)})
			return errorCode(err)
		}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Equal("ResourceNotFoundException"))
	})

	It("fires schedules created before the shim's container restarts", func(ctx SpecContext) {
		url, arn := queue(ctx)
		name := unique("survivor")
		// Due well after the restart, so it fires from the reloaded file.
		_, err := api.CreateSchedule(ctx, oneTime(name, arn, `{"epoch":7}`, time.Now().Add(20*time.Second)))
		Expect(err).NotTo(HaveOccurred())
		root, err := devstack.Root()
		Expect(err).NotTo(HaveOccurred())
		e, err := devstack.Restart(ctx, root, endpoints.Project, endpoints.Offline, "shim-timers")
		Expect(err).NotTo(HaveOccurred())
		connect(e)
		_, err = api.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: aws.String(name)})
		Expect(err).NotTo(HaveOccurred(), "the schedule outlived the restart, unfired")
		var got []string
		Eventually(func() []string { got = append(got, receive(ctx, url, 1)...); return got }).
			WithTimeout(30 * time.Second).Should(Equal([]string{`{"epoch":7}`}))
	})
})

// arnOf returns the ARN of the queue at url.
func arnOf(ctx context.Context, c *sqs.Client, url string) string {
	GinkgoHelper()
	out, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	Expect(err).NotTo(HaveOccurred())
	return out.Attributes[string(sqstypes.QueueAttributeNameQueueArn)]
}
