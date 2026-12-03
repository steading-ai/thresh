package provision_test

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("provisioning the local stack", Ordered, Label(testsupport.Integration, testsupport.Req(34)), func() {
	var c provision.Clients

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		c = provision.NewClients(e.Provision(), devstack.Credentials())
	}, NodeTimeout(5*60e9))

	It("creates nothing on a second run", func(ctx SpecContext) {
		_, err := provision.Run(ctx, c)
		Expect(err).NotTo(HaveOccurred())
		created, err := provision.Run(ctx, c)
		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(BeEmpty())
	})

	It("makes the table as internal/infra/defs describes it", func(ctx SpecContext) {
		t := defs.Thresh
		out, err := c.DynamoDB.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Table.StreamSpecification).NotTo(BeNil())
		Expect(*out.Table.StreamSpecification.StreamEnabled).To(BeTrue())
		Expect(string(out.Table.StreamSpecification.StreamViewType)).To(Equal(t.StreamView))
		var names []string
		for _, ix := range out.Table.GlobalSecondaryIndexes {
			names = append(names, *ix.IndexName)
		}
		var want []string
		for _, ix := range t.Indexes {
			want = append(want, ix.Name)
		}
		Expect(names).To(ConsistOf(want))

		ttl, err := c.DynamoDB.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: &t.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(ttl.TimeToLiveDescription.TimeToLiveStatus).To(Equal(ddbtypes.TimeToLiveStatusEnabled))
		Expect(*ttl.TimeToLiveDescription.AttributeName).To(Equal(t.TTLAttribute))
	})

	It("makes each queue with its attributes and redrive policy", func(ctx SpecContext) {
		for _, q := range defs.Queues {
			attrs := queueAttributes(ctx, c.SQS, q.Name)
			Expect(attrs[string(sqstypes.QueueAttributeNameFifoQueue)] == "true").To(Equal(q.FIFO), q.Name)
			if q.VisibilityTimeout > 0 {
				Expect(attrs[string(sqstypes.QueueAttributeNameVisibilityTimeout)]).To(Equal(strconv.Itoa(q.VisibilityTimeout)), q.Name)
			}
			if q.DeadLetter == "" {
				continue
			}
			var policy struct {
				Target      string      `json:"deadLetterTargetArn"`
				MaxReceives json.Number `json:"maxReceiveCount"`
			}
			Expect(json.Unmarshal([]byte(attrs[string(sqstypes.QueueAttributeNameRedrivePolicy)]), &policy)).To(Succeed(), q.Name)
			Expect(policy.Target).To(Equal(queueAttributes(ctx, c.SQS, q.DeadLetter)[string(sqstypes.QueueAttributeNameQueueArn)]))
			Expect(policy.MaxReceives.String()).To(Equal(strconv.Itoa(q.MaxReceives)))
		}
	})

	It("restores a TTL and a queue attribute that drifted", func(ctx SpecContext) {
		t := defs.Thresh
		_, err := c.DynamoDB.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
			TableName:               &t.Name,
			TimeToLiveSpecification: &ddbtypes.TimeToLiveSpecification{AttributeName: aws.String(t.TTLAttribute), Enabled: aws.Bool(false)},
		})
		Expect(err).NotTo(HaveOccurred())
		u, err := c.SQS.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(defs.Scheduling.Name)})
		Expect(err).NotTo(HaveOccurred())
		_, err = c.SQS.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
			QueueUrl: u.QueueUrl, Attributes: map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): "30"},
		})
		Expect(err).NotTo(HaveOccurred())

		changed, err := provision.Run(ctx, c)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(ConsistOf(
			provision.Changed{Kind: "table", Name: t.Name},
			provision.Changed{Kind: "queue", Name: defs.Scheduling.Name},
		))
		Expect(queueAttributes(ctx, c.SQS, defs.Scheduling.Name)).To(HaveKeyWithValue(
			string(sqstypes.QueueAttributeNameVisibilityTimeout), strconv.Itoa(defs.Scheduling.VisibilityTimeout)))
		again, err := provision.Run(ctx, c)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(BeEmpty())
	})

	It("makes each bucket", func(ctx SpecContext) {
		for _, b := range defs.Buckets {
			_, err := c.S3.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(b.Name)})
			Expect(err).NotTo(HaveOccurred(), b.Name)
		}
	})

	// Last, because it replaces the table with a bare one and back.
	It("refuses a table that lacks its stream or indexes, which only recreation fixes", func(ctx SpecContext) {
		t := defs.Thresh
		_, err := c.DynamoDB.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &t.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(dynamodb.NewTableNotExistsWaiter(c.DynamoDB).Wait(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name}, time.Minute)).To(Succeed())
		_, err = c.DynamoDB.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName: &t.Name, BillingMode: ddbtypes.BillingModePayPerRequest,
			AttributeDefinitions: []ddbtypes.AttributeDefinition{
				{AttributeName: aws.String(t.PartitionKey), AttributeType: ddbtypes.ScalarAttributeTypeS},
				{AttributeName: aws.String(t.SortKey), AttributeType: ddbtypes.ScalarAttributeTypeS},
			},
			KeySchema: []ddbtypes.KeySchemaElement{
				{AttributeName: aws.String(t.PartitionKey), KeyType: ddbtypes.KeyTypeHash},
				{AttributeName: aws.String(t.SortKey), KeyType: ddbtypes.KeyTypeRange},
			},
		})
		Expect(err).NotTo(HaveOccurred())

		_, err = provision.Run(ctx, c)
		Expect(err).To(MatchError(And(ContainSubstring("stream"), ContainSubstring("no index runnable"))))

		_, err = c.DynamoDB.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &t.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(dynamodb.NewTableNotExistsWaiter(c.DynamoDB).Wait(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name}, time.Minute)).To(Succeed())
		changed, err := provision.Run(ctx, c)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(ContainElement(provision.Changed{Kind: "table", Name: t.Name}))
	})
})

func queueAttributes(ctx context.Context, q *sqs.Client, name string) map[string]string {
	GinkgoHelper()
	u, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	Expect(err).NotTo(HaveOccurred(), name)
	out, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: u.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	Expect(err).NotTo(HaveOccurred(), name)
	return out.Attributes
}
