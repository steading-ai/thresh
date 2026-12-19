package provision_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/workshop/testkit"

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

	It("finds the table it made as defs describes it, and reports a table without TTL, changing nothing", func(ctx SpecContext) {
		Expect(provision.CheckTableWith(ctx, c.DynamoDB, defs.Thresh.Name, defs.Thresh)).To(Succeed())
		bare := defs.Table{Name: testkit.RunName("thresh-check"), PartitionKey: "pk", SortKey: "sk", StreamView: defs.Thresh.StreamView, TTLAttribute: "ttl"}
		_, err := c.DynamoDB.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName: &bare.Name, BillingMode: ddbtypes.BillingModePayPerRequest,
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}, {AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}, {AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange}},
			StreamSpecification:  &ddbtypes.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: ddbtypes.StreamViewType(bare.StreamView)},
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, c.DynamoDB, bare.Name)).To(Succeed()) })
		Expect(provision.CheckTableWith(ctx, c.DynamoDB, bare.Name, bare)).To(MatchError(ContainSubstring("doesn't expire items by ttl")))
		ttl, err := c.DynamoDB.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: &bare.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(ttl.TimeToLiveDescription.TimeToLiveStatus).NotTo(Equal(ddbtypes.TimeToLiveStatusEnabled), "the check changed nothing")
	})

	It("makes each key, under its alias, with its spec and usage", func(ctx SpecContext) {
		for _, k := range defs.Keys {
			out, err := c.KMS.DescribeKey(ctx, &kms.DescribeKeyInput{KeyId: aws.String(k.Alias())})
			Expect(err).NotTo(HaveOccurred(), k.Name)
			Expect(string(out.KeyMetadata.KeySpec)).To(Equal(k.Spec), k.Name)
			Expect(string(out.KeyMetadata.KeyUsage)).To(Equal(k.Usage), k.Name)
		}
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

	// The drift specs work on throwaway copies of the definitions, so they
	// never touch a stack's own table or queues, which a developer's
	// long-lived stack may hold data in.
	It("restores a TTL and a queue attribute that drifted", func(ctx SpecContext) {
		t := defs.Thresh
		t.Name = "spec-" + randomID()
		DeferCleanup(func(ctx context.Context) {
			_, err := c.DynamoDB.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &t.Name})
			Expect(err).NotTo(HaveOccurred())
		})
		changed, err := provision.Table(ctx, c.DynamoDB, t)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		_, err = c.DynamoDB.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
			TableName:               &t.Name,
			TimeToLiveSpecification: &ddbtypes.TimeToLiveSpecification{AttributeName: aws.String(t.TTLAttribute), Enabled: aws.Bool(false)},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(provision.Table(ctx, c.DynamoDB, t)).To(BeTrue(), "the TTL was restored")
		Expect(provision.Table(ctx, c.DynamoDB, t)).To(BeFalse(), "nothing left to change")

		q := defs.Scheduling
		q.Name = "spec-" + randomID() + ".fifo"
		changed, err = provision.Queue(ctx, c.SQS, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		u, err := c.SQS.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &q.Name})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := c.SQS.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: u.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		_, err = c.SQS.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
			QueueUrl: u.QueueUrl, Attributes: map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): "30"},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(provision.Queue(ctx, c.SQS, q)).To(BeTrue(), "the visibility timeout was restored")
		Expect(queueAttributes(ctx, c.SQS, q.Name)).To(HaveKeyWithValue(
			string(sqstypes.QueueAttributeNameVisibilityTimeout), strconv.Itoa(q.VisibilityTimeout)))
		Expect(provision.Queue(ctx, c.SQS, q)).To(BeFalse(), "nothing left to change")
	})

	It("refuses a table that lacks its stream or indexes, which only recreation fixes", func(ctx SpecContext) {
		t := defs.Thresh
		t.Name = "spec-" + randomID()
		_, err := c.DynamoDB.CreateTable(ctx, &dynamodb.CreateTableInput{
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
		DeferCleanup(func(ctx context.Context) {
			_, err := c.DynamoDB.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &t.Name})
			Expect(err).NotTo(HaveOccurred())
		})
		_, err = provision.Table(ctx, c.DynamoDB, t)
		Expect(err).To(MatchError(And(ContainSubstring("stream"), ContainSubstring("no index runnable"))))
	})

	It("makes each bucket, a bucket jobs reach in Moto", func(ctx SpecContext) {
		Expect(c.JobS3).NotTo(BeNil())
		for _, b := range defs.Buckets {
			at := c.S3
			if b.JobReached {
				at = c.JobS3
			}
			_, err := at.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(b.Name)})
			Expect(err).NotTo(HaveOccurred(), b.Name)
		}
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

func randomID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
