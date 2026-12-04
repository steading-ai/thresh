package emulators_test

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// Every SQS operation ADR 0003 calls, through the SDK's JSON protocol,
// which ElasticMQ's README doesn't document (docs/adr/0007-local-emulation.md).
// Each example makes its own queues, so none waits on another's messages.
var _ = Describe("ElasticMQ", Label(testsupport.Integration, testsupport.Req(34)), func() {
	var q *sqs.Client
	BeforeEach(func() { q = sqsClient() })

	newQueue := func(ctx context.Context, fifo bool, attrs map[string]string) string {
		GinkgoHelper()
		name := "spec-" + randomID()
		if attrs == nil {
			attrs = map[string]string{}
		}
		if fifo {
			name += ".fifo"
			attrs[string(sqstypes.QueueAttributeNameFifoQueue)] = "true"
		}
		out, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name, Attributes: attrs})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := q.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		return *out.QueueUrl
	}
	send := func(ctx context.Context, url, body, group, dedup string) {
		GinkgoHelper()
		_, err := q.SendMessage(ctx, &sqs.SendMessageInput{
			QueueUrl: &url, MessageBody: &body, MessageGroupId: &group, MessageDeduplicationId: &dedup,
		})
		Expect(err).NotTo(HaveOccurred())
	}

	// AWS scopes deduplication to the message group under
	// DeduplicationScope=messageGroup. ElasticMQ accepts the attribute but
	// keeps it neither in GetQueueAttributes nor in behaviour, so a
	// deduplication ID repeated in another group is dropped locally
	// (docs/local-limitations.md). Thresh's IDs are stream event IDs,
	// unique across groups, so it never repeats one. If ElasticMQ starts
	// honouring the scope, this fails and the limitation can go.
	It("ignores the high-throughput FIFO attributes and deduplicates across the whole queue", func(ctx SpecContext) {
		url := newQueue(ctx, true, map[string]string{
			string(sqstypes.QueueAttributeNameDeduplicationScope):  "messageGroup",
			string(sqstypes.QueueAttributeNameFifoThroughputLimit): "perMessageGroupId",
		})
		out, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl: &url, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Attributes).NotTo(HaveKey(string(sqstypes.QueueAttributeNameDeduplicationScope)))
		Expect(out.Attributes).NotTo(HaveKey(string(sqstypes.QueueAttributeNameFifoThroughputLimit)))

		send(ctx, url, "q1", "q1", "same")
		send(ctx, url, "q2", "q2", "same")
		Expect(receiveBodies(ctx, q, url, 2)).To(Equal([]string{"q1"}))
	})

	It("keeps order within a message group and drops a repeated deduplication ID", func(ctx SpecContext) {
		url := newQueue(ctx, true, nil)
		send(ctx, url, "q1-first", "q1", "a")
		send(ctx, url, "q1-repeat", "q1", "a")
		send(ctx, url, "q1-second", "q1", "b")
		Expect(receiveBodies(ctx, q, url, 3)).To(Equal([]string{"q1-first", "q1-second"}))
	})

	It("sends a FIFO batch across message groups", func(ctx SpecContext) {
		url := newQueue(ctx, true, nil)
		var entries []sqstypes.SendMessageBatchRequestEntry
		for i, group := range []string{"q1", "q2", "q1"} {
			id := strconv.Itoa(i)
			entries = append(entries, sqstypes.SendMessageBatchRequestEntry{
				Id: &id, MessageBody: aws.String(group + "-" + id), MessageGroupId: aws.String(group), MessageDeduplicationId: aws.String(id),
			})
		}
		out, err := q.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{QueueUrl: &url, Entries: entries})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Failed).To(BeEmpty())
		Expect(out.Successful).To(HaveLen(3))
		bodies := receiveBodies(ctx, q, url, 3)
		Expect(bodies).To(ConsistOf("q1-0", "q2-1", "q1-2"))
		Expect(bodies).To(ContainElements("q1-0", "q1-2"))
		first, second := indexOf(bodies, "q1-0"), indexOf(bodies, "q1-2")
		Expect(first).To(BeNumerically("<", second), "group q1 out of order")
	})

	It("holds a delayed message on a standard queue until its delay passes", func(ctx SpecContext) {
		url := newQueue(ctx, false, nil)
		sent := time.Now()
		_, err := q.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &url, MessageBody: aws.String("deadline"), DelaySeconds: 2})
		Expect(err).NotTo(HaveOccurred())
		early, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url})
		Expect(err).NotTo(HaveOccurred())
		Expect(early.Messages).To(BeEmpty())
		Eventually(func(g Gomega) {
			out, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(out.Messages).To(HaveLen(1))
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		Expect(time.Since(sent)).To(BeNumerically(">=", 2*time.Second))
	})

	It("delays a batch entry by its own DelaySeconds", func(ctx SpecContext) {
		url := newQueue(ctx, false, nil)
		out, err := q.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{QueueUrl: &url, Entries: []sqstypes.SendMessageBatchRequestEntry{
			{Id: aws.String("now"), MessageBody: aws.String("now")},
			{Id: aws.String("later"), MessageBody: aws.String("later"), DelaySeconds: 5},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Failed).To(BeEmpty())
		now, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, MaxNumberOfMessages: 10})
		Expect(err).NotTo(HaveOccurred())
		Expect(now.Messages).To(HaveLen(1))
		Expect(*now.Messages[0].Body).To(Equal("now"))
		Eventually(func() []string { return receiveBodies(ctx, q, url, 1) }).
			WithContext(ctx).WithTimeout(10 * time.Second).Should(Equal([]string{"later"}))
	})

	It("redelivers a message whose visibility is changed to zero, and not one that is deleted", func(ctx SpecContext) {
		url := newQueue(ctx, false, map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): "60"})
		_, err := q.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &url, MessageBody: aws.String("pass")})
		Expect(err).NotTo(HaveOccurred())
		first, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(first.Messages).To(HaveLen(1))

		hidden, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url})
		Expect(err).NotTo(HaveOccurred())
		Expect(hidden.Messages).To(BeEmpty(), "a received message stays invisible for its timeout")

		_, err = q.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{QueueUrl: &url, ReceiptHandle: first.Messages[0].ReceiptHandle, VisibilityTimeout: 0})
		Expect(err).NotTo(HaveOccurred())
		again, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(again.Messages).To(HaveLen(1))

		_, err = q.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &url, ReceiptHandle: again.Messages[0].ReceiptHandle})
		Expect(err).NotTo(HaveOccurred())
		gone, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(gone.Messages).To(BeEmpty())
	})

	It("redelivers at once the messages a batch visibility change sets to zero", func(ctx SpecContext) {
		url := newQueue(ctx, false, map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): "60"})
		_, err := q.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &url, MessageBody: aws.String("pass")})
		Expect(err).NotTo(HaveOccurred())
		first, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(first.Messages).To(HaveLen(1))

		out, err := q.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: &url, Entries: []sqstypes.ChangeMessageVisibilityBatchRequestEntry{
			{Id: aws.String("a"), ReceiptHandle: first.Messages[0].ReceiptHandle, VisibilityTimeout: 0},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Failed).To(BeEmpty())
		again, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(again.Messages).To(HaveLen(1))
	})

	It("moves a FIFO message to its dead-letter queue after the maximum receives", func(ctx SpecContext) {
		dlq := newQueue(ctx, true, nil)
		arn, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: &dlq, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		Expect(err).NotTo(HaveOccurred())
		policy, err := json.Marshal(map[string]string{"deadLetterTargetArn": arn.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], "maxReceiveCount": "2"})
		Expect(err).NotTo(HaveOccurred())
		url := newQueue(ctx, true, map[string]string{
			string(sqstypes.QueueAttributeNameRedrivePolicy):     string(policy),
			string(sqstypes.QueueAttributeNameVisibilityTimeout): "1",
		})
		send(ctx, url, "poison", "q1", "p")

		for range 2 {
			Eventually(func(g Gomega) {
				out, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(out.Messages).To(HaveLen(1))
			}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		}
		// ElasticMQ moves the message on a receive attempt once it is
		// visible again, so keep attempting until it arrives; the source
		// queue must never deliver it a third time, which fails the spec
		// at once rather than being retried.
		var moved []string
		Eventually(func(g Gomega) {
			out, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: &url, WaitTimeSeconds: 1})
			g.Expect(err).NotTo(HaveOccurred())
			Expect(out.Messages).To(BeEmpty(), "delivered after its maximum receives")
			moved = receiveBodies(ctx, q, dlq, 1)
			g.Expect(moved).NotTo(BeEmpty())
		}).WithContext(ctx).WithTimeout(15 * time.Second).Should(Succeed())
		Expect(moved).To(Equal([]string{"poison"}))
	})
})

func indexOf(s []string, v string) int {
	for i, x := range s {
		if x == v {
			return i
		}
	}
	return -1
}
