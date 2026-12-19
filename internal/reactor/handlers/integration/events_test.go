package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/eventlog"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("the event log written from the events queue in the stack", Label(testsupport.Integration, testsupport.Req(33)), func() {
	var (
		queues *sqs.Client
		log    *event.Log
		st     items.Events
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		db := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		queues = sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(e.SQS) })
		st = items.Events{Table: store.New(db, defs.Thresh.Name)}
		log = &event.Log{Store: st}
	})

	// newQueue creates a FIFO queue with the events queue's settings, under
	// a name of its own, so the stack's writer doesn't consume it.
	newQueue := func(ctx context.Context) string {
		GinkgoHelper()
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		out, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("events-spec-" + hex.EncodeToString(b) + ".fifo"), Attributes: map[string]string{
			string(sqstypes.QueueAttributeNameFifoQueue):           "true",
			string(sqstypes.QueueAttributeNameDeduplicationScope):  "messageGroup",
			string(sqstypes.QueueAttributeNameFifoThroughputLimit): "perMessageGroupId",
			string(sqstypes.QueueAttributeNameVisibilityTimeout):   "30",
		}})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		return aws.ToString(out.QueueUrl)
	}

	// write runs writers concurrent writers on the queue at url until
	// they have handled want messages, each receiving a batch as Lambda's
	// mapping would, handing it to the writer, deleting the messages it
	// handled and making those it reported visible again at once. It
	// returns how many messages the writer reported.
	write := func(ctx context.Context, url string, writers int, want int64) int64 {
		w := &handlers.EventLog{Log: log, Logger: slog.New(slog.DiscardHandler)}
		var failures, handled atomic.Int64
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				defer GinkgoRecover()
				for handled.Load() < want && ctx.Err() == nil {
					out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
						QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
						MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameAll},
					})
					Expect(err).NotTo(HaveOccurred())
					if len(out.Messages) == 0 {
						continue
					}
					var ev events.SQSEvent
					for _, m := range out.Messages {
						ev.Records = append(ev.Records, events.SQSMessage{
							MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body), Attributes: m.Attributes,
						})
					}
					resp := w.Handle(ctx, ev)
					failed := map[string]bool{}
					for _, f := range resp.BatchItemFailures {
						failed[f.ItemIdentifier] = true
					}
					failures.Add(int64(len(failed)))
					handled.Add(int64(len(out.Messages) - len(failed)))
					for _, m := range out.Messages {
						if failed[aws.ToString(m.MessageId)] {
							_, err = queues.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 0})
						} else {
							_, err = queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle})
						}
						Expect(err).NotTo(HaveOccurred())
					}
				}
			})
		}
		wg.Wait()
		return failures.Load()
	}

	job := func(pipeline string, i int, v state.Version) event.Event {
		return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: fmt.Sprintf("J%03d", i), State: "running", Version: v, OccurredAt: time.Now()}
	}

	readAll := func(ctx context.Context, pipeline string) []event.Event {
		GinkgoHelper()
		var got []event.Event
		cursor := ""
		for {
			p, err := log.Read(ctx, pipeline, cursor, 100)
			Expect(err).NotTo(HaveOccurred())
			if len(p.Events) == 0 {
				return got
			}
			got, cursor = append(got, p.Events...), p.Cursor
		}
	}

	It("logs 200 producers' changes to one pipeline without a gap, a repeat or a failure, each subject's in version order, dropping copies the queue delivers", func(ctx SpecContext) {
		url := newQueue(ctx)
		pub := eventlog.Queue{API: queues, URL: url}
		pipeline := "pipeline-" + url[len(url)-17:len(url)-5]

		By("publishing three versions of each of 200 jobs, from a producer each, while 10 more send each job's first again")
		var producers sync.WaitGroup
		for i := range 200 {
			producers.Go(func() {
				defer GinkgoRecover()
				for v := range state.Version(3) {
					Expect(pub.Publish(ctx, job(pipeline, i, v+1))).To(Succeed())
				}
			})
		}
		for r := range 10 {
			producers.Go(func() {
				defer GinkgoRecover()
				for i := r; i < 200; i += 10 {
					// Under a deduplication ID of its own, since the queue
					// drops a repeated one, so the copy reaches the writer,
					// which must drop it itself.
					body, err := event.Marshal(job(pipeline, i, 1))
					Expect(err).NotTo(HaveOccurred())
					_, err = queues.SendMessage(ctx, &sqs.SendMessageInput{
						QueueUrl: aws.String(url), MessageBody: aws.String(string(body)),
						MessageGroupId: aws.String(pipeline), MessageDeduplicationId: aws.String(fmt.Sprintf("copy-%d", i)),
					})
					Expect(err).NotTo(HaveOccurred())
				}
			})
		}

		writing, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		failures := write(writing, url, 4, 600+200)
		producers.Wait()
		Expect(writing.Err()).NotTo(HaveOccurred(), "the writers handled every message, copies too, in time")
		Expect(failures).To(BeZero())

		last, err := st.Last(ctx, pipeline)
		Expect(err).NotTo(HaveOccurred())
		Expect(last).To(Equal(uint64(600)))
		got := readAll(ctx, pipeline)
		Expect(got).To(HaveLen(600))
		latest := map[string]state.Version{}
		for i, e := range got {
			Expect(e.Sequence).To(Equal(uint64(i + 1)))
			Expect(e.Version).To(Equal(latest[e.SubjectID]+1), "%s's versions ascend, each once", e.SubjectID)
			latest[e.SubjectID] = e.Version
		}
		Expect(latest).To(HaveLen(200))
		Expect(latest).To(HaveEach(Equal(state.Version(3))))
	})

	It("drops a change delivered after a newer one of its subject, and keeps the log dense", func(ctx SpecContext) {
		url := newQueue(ctx)
		pub := eventlog.Queue{API: queues, URL: url}
		pipeline := "pipeline-" + url[len(url)-17:len(url)-5]
		for _, e := range []event.Event{job(pipeline, 1, 1), job(pipeline, 1, 3), job(pipeline, 1, 2), job(pipeline, 2, 1)} {
			Expect(pub.Publish(ctx, e)).To(Succeed())
		}
		writing, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		Expect(write(writing, url, 1, 4)).To(BeZero())
		Expect(writing.Err()).NotTo(HaveOccurred())
		Expect(readAll(ctx, pipeline)).To(HaveExactElements(
			And(HaveField("Sequence", uint64(1)), HaveField("SubjectID", "J001"), HaveField("Version", state.Version(1))),
			And(HaveField("Sequence", uint64(2)), HaveField("SubjectID", "J001"), HaveField("Version", state.Version(3))),
			And(HaveField("Sequence", uint64(3)), HaveField("SubjectID", "J002"), HaveField("Version", state.Version(1))),
		))
	})
})
