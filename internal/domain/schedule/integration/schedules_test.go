package integration_test

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/testkit"

	adapter "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("A pipeline schedule against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(20), testsupport.Req(30)), func() {
	var (
		table     *store.Table
		queues    *sqs.Client
		queueURL  string
		svc       *schedule.Service
		firer     *schedule.Firer
		submitter *build.Submitter
		pipeline  config.Pipeline
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
		var err error
		table, err = store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		cfg := &config.Service{Store: items.Config{Table: table}}
		Expect(cfg.Seed(ctx, f)).To(Succeed())
		pipeline, err = items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())

		queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
		out, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(testkit.RunName("schedules-spec"))})
		Expect(err).NotTo(HaveOccurred())
		queueURL = aws.ToString(out.QueueUrl)
		DeferCleanup(func(ctx context.Context) {
			_, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)})
		})
		attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: out.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		Expect(err).NotTo(HaveOccurred())

		newID := func() string { return ids.ULID(time.Now()) }
		svc = &schedule.Service{
			Store: items.Schedules{Table: table},
			Timers: adapter.PipelineSchedules{
				API:   scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds}),
				Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers",
			},
			NewID: newID,
		}
		submitter = &build.Submitter{Store: items.Submissions{Table: table}, NewID: newID}
		firer = &schedule.Firer{Store: items.Schedules{Table: table}, Pipelines: cfg, Submitter: submitter, Receipts: store.Receipts{Table: table}}
	})

	It("fires a schedule through the Scheduler and builds once per firing however often its timer is delivered", func(ctx SpecContext) {
		sc, err := svc.Create(ctx, schedule.Schedule{PipelineID: pipeline.ID, Label: "Every minute", Cronline: "* * * * *", Enabled: true}, nil)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) { _ = svc.Delete(ctx, pipeline.ID, sc.ID, nil) })

		// The shim sends the timer at the next minute; receive it as the
		// timers Lambda's event source does, with SentTimestamp.
		var msg sqstypes.Message
		Eventually(func(g Gomega) {
			out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
				QueueUrl: aws.String(queueURL), WaitTimeSeconds: 5, MaxNumberOfMessages: 1,
				MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameAll},
			})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(out.Messages).To(HaveLen(1))
			msg = out.Messages[0]
		}).WithContext(ctx).WithTimeout(90 * time.Second).WithPolling(time.Millisecond).Should(Succeed())
		Expect(msg.Attributes).To(HaveKey("SentTimestamp"))

		d := &timers.Dispatcher{}
		d.Register(adapter.PipelineSchedule, timers.Handler{Epoch: firer.Epoch, Fire: func(ctx context.Context, f timers.Fired) error {
			return firer.Fire(ctx, f.Entity, f.Sent)
		}})
		record := events.SQSMessage{MessageId: aws.ToString(msg.MessageId), Body: aws.ToString(msg.Body), Attributes: msg.Attributes}
		// Redelivery: the same message, four times at once, then again.
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				defer GinkgoRecover()
				resp, err := d.HandleSQS(ctx, events.SQSEvent{Records: []events.SQSMessage{record}})
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.BatchItemFailures).To(BeEmpty())
			})
		}
		wg.Wait()
		resp, err := d.HandleSQS(ctx, events.SQSEvent{Records: []events.SQSMessage{record}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())

		// The firing's receipt names its build.
		ms, err := strconv.ParseInt(msg.Attributes["SentTimestamp"], 10, 64)
		Expect(err).NotTo(HaveOccurred())
		c, err := schedule.ParseCron(sc.Cronline)
		Expect(err).NotTo(HaveOccurred())
		slot, _ := c.Last(time.UnixMilli(ms))
		r, ok, err := store.Receipts{Table: table}.Lookup(ctx, idempotency.Key{Principal: schedule.Principal, Procedure: schedule.Procedure, RequestID: sc.ID + "@" + slot.UTC().Format(time.RFC3339)})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		var made struct {
			BuildID string `json:"build_id"`
		}
		Expect(json.Unmarshal(r.Response, &made)).To(Succeed())
		it, err := table.Get(ctx, items.BuildKey(made.BuildID), true)
		Expect(err).NotTo(HaveOccurred())
		first, err := items.Decode[items.Build](it)
		Expect(err).NotTo(HaveOccurred())
		// One build: the next the pipeline makes follows it.
		next, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "HEAD", Branch: "main"})
		Expect(err).NotTo(HaveOccurred())
		Expect(next.Number).To(Equal(first.Number + 1))
		Expect(first.Source).To(Equal(schedule.Source))
		Expect(first.Branch).To(Equal("main"))
		Expect(first.Env).To(HaveKeyWithValue("BUILDKITE_SOURCE", "schedule"))
	})
})
