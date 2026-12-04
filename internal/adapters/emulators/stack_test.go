package emulators_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the local stack", Label(testsupport.Integration, testsupport.Req(34)), func() {
	It("stores and reads back an item", func(ctx SpecContext) {
		db := dynamodb.NewFromConfig(awsConfig(), func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
		key := map[string]ddbtypes.AttributeValue{
			"pk": &ddbtypes.AttributeValueMemberS{Value: "SMOKE#" + randomID()},
			"sk": &ddbtypes.AttributeValueMemberS{Value: "SMOKE"},
		}
		item := map[string]ddbtypes.AttributeValue{"payload": &ddbtypes.AttributeValueMemberS{Value: "hello"}}
		for k, v := range key {
			item[k] = v
		}
		_, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(defs.Thresh.Name), Item: item})
		Expect(err).NotTo(HaveOccurred())
		out, err := db.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(defs.Thresh.Name), Key: key, ConsistentRead: aws.Bool(true)})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Item["payload"]).To(Equal(&ddbtypes.AttributeValueMemberS{Value: "hello"}))
	})

	It("provisions the scheduling queue as FIFO, and delivers a message through a FIFO queue", func(ctx SpecContext) {
		q := sqsClient()
		u, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(defs.Scheduling.Name)})
		Expect(err).NotTo(HaveOccurred())
		attrs, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: u.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameFifoQueue}})
		Expect(err).NotTo(HaveOccurred())
		Expect(attrs.Attributes).To(HaveKeyWithValue("FifoQueue", "true"))

		// A queue of the spec's own: the reactor profile's scheduler
		// consumes the scheduling queue.
		created, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{
			QueueName:  aws.String("smoke-" + randomID() + ".fifo"),
			Attributes: map[string]string{"FifoQueue": "true"},
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := q.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: created.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		u = &sqs.GetQueueUrlOutput{QueueUrl: created.QueueUrl}
		body := "schedule " + randomID()
		_, err = q.SendMessage(ctx, &sqs.SendMessageInput{
			QueueUrl: u.QueueUrl, MessageBody: &body,
			MessageGroupId: aws.String("smoke"), MessageDeduplicationId: aws.String(randomID()),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(receiveBodies(ctx, q, *u.QueueUrl, 1)).To(ConsistOf(body))
	})

	It("stores and reads back an object", func(ctx SpecContext) {
		c := s3.NewFromConfig(awsConfig(), func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoints.S3)
			o.UsePathStyle = true
		})
		key := "jobs/" + randomID() + "/smoke.txt"
		_, err := c.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(defs.Store.Name), Key: &key, Body: bytes.NewReader([]byte("hello"))})
		Expect(err).NotTo(HaveOccurred())
		out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(defs.Store.Name), Key: &key})
		Expect(err).NotTo(HaveOccurred())
		data, err := io.ReadAll(out.Body)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(data)).To(Equal("hello"))
	})

	It("vends a role session", func(ctx SpecContext) {
		c := sts.NewFromConfig(awsConfig(), func(o *sts.Options) { o.BaseEndpoint = aws.String(endpoints.STS) })
		out, err := c.AssumeRole(ctx, &sts.AssumeRoleInput{
			RoleArn:         aws.String("arn:aws:iam::123456789012:role/thresh-job"),
			RoleSessionName: aws.String("job-" + randomID()),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(*out.Credentials.AccessKeyId).NotTo(BeEmpty())
		Expect(*out.Credentials.SessionToken).NotTo(BeEmpty())
		Expect(*out.AssumedRoleUser.Arn).To(ContainSubstring("thresh-job"))
	})

	It("stores and reads back a SecureString parameter", func(ctx SpecContext) {
		c := ssm.NewFromConfig(awsConfig(), func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
		name := "/thresh/smoke/" + randomID()
		_, err := c.PutParameter(ctx, &ssm.PutParameterInput{Name: &name, Value: aws.String("s3cret"), Type: ssmtypes.ParameterTypeSecureString})
		Expect(err).NotTo(HaveOccurred())
		out, err := c.GetParameter(ctx, &ssm.GetParameterInput{Name: &name, WithDecryption: aws.Bool(true)})
		Expect(err).NotTo(HaveOccurred())
		Expect(*out.Parameter.Value).To(Equal("s3cret"))
	})

	It("serves the fixture repository to git clone", func(ctx SpecContext) {
		dir := filepath.Join(GinkgoT().TempDir(), "fixture")
		cmd := exec.CommandContext(ctx, "git", "clone", "--quiet", endpoints.Git+"/fixture.git", dir)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0")
		out, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		Expect(filepath.Join(dir, "pipeline.yml")).To(BeAnExistingFile())
	})
})
