package integration_test

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a job's log compacted by the stack's compactor", Ordered,
	Label(testsupport.Integration, testsupport.Req(10), testsupport.Req(20), testsupport.Req(34), testsupport.Op("logs.chunk.upload"), testsupport.Op("job.finish")), func() {
		var (
			table  *store.Table
			bucket blobs.Bucket
			queue  *sqs.Client
		)

		BeforeAll(func(ctx SpecContext) {
			endpoints := stack.Use(ctx, "reactor", "compactor")
			cfg := aws.Config{
				Region:      devstack.Region,
				Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			}
			db := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			table = store.New(db, defs.Thresh.Name)
			queue = sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(endpoints.SQS) })
			bucket = blobs.Bucket{API: s3.NewFromConfig(cfg, func(o *s3.Options) {
				o.BaseEndpoint = aws.String(endpoints.S3)
				o.UsePathStyle = true
			}), Name: defs.Store.Name, CreateTagging: defs.LogChunks.Tagging()}
		})

		It("writes the log's object, its offset table and its log item once the job finishes", func(ctx SpecContext) {
			svc := &logs.Service{Store: items.Logs{Table: table}, Blobs: bucket, MaxJobRuntime: time.Hour}
			jobID := testkit.RunName("job")
			it, err := items.Encode(items.Job{ID: jobID, State: state.JobRunning, EnvID: "env", Attempt: 1, Version: state.First})
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())

			var original []byte
			for i, n := range []int{100, 64 << 10, 200} {
				data := make([]byte, n)
				_, _ = rand.Read(data)
				var body bytes.Buffer
				zw := gzip.NewWriter(&body)
				_, _ = zw.Write(data)
				Expect(zw.Close()).To(Succeed())
				Expect(svc.Append(ctx, "env", jobID, uint64(i+1), uint64(len(original)), uint64(n), body.Bytes())).To(Succeed())
				original = append(original, data...)
			}
			_, err = table.Transition(ctx, items.JobKey(jobID), state.First, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished))
			})
			Expect(err).NotTo(HaveOccurred())

			By("the reactor queueing the compaction, delayed defs.EdgeTimeout, and the shim handing it to the compactor")
			var l logs.Log
			Eventually(func(g Gomega) {
				l, err = items.Logs{Table: table}.Log(ctx, jobID)
				g.Expect(err).NotTo(HaveOccurred())
			}).WithContext(ctx).WithTimeout(time.Duration(defs.EdgeTimeout)*time.Second + time.Minute).WithPolling(time.Second).Should(Succeed())
			Expect(l.Length).To(Equal(uint64(len(original))))
			Expect(l.Gaps).To(BeEmpty())

			object, err := bucket.Get(ctx, logs.LogKey(jobID))
			Expect(err).NotTo(HaveOccurred())
			zr, err := gzip.NewReader(bytes.NewReader(object))
			Expect(err).NotTo(HaveOccurred())
			var whole bytes.Buffer
			_, err = whole.ReadFrom(zr)
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes.Equal(whole.Bytes(), original)).To(BeTrue(), "the object reads as the whole log")
			_, err = bucket.Get(ctx, logs.IndexKey(jobID))
			Expect(err).NotTo(HaveOccurred())

			By("the shim deleting the message the compactor handled")
			// Delayed messages aren't counted: another spec that ends a job
			// in the stack's table queues a compaction of its own, which
			// the shim consumes once its delay passes.
			url, err := queue.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(defs.LogCompactionQueue.Queue)})
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				out, err := queue.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: url.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{
					sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
				}})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(out.Attributes).To(HaveEach("0"))
			}).WithContext(ctx).WithTimeout(time.Duration(defs.EdgeTimeout)*time.Second + 30*time.Second).Should(Succeed())
		})
	})
