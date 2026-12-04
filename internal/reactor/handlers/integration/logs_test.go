package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/compaction"
	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// sortKeys hands each batch to the reactor in process, as the shim invokes
// the Lambda, and records the sort key of every record it was sent.
type sortKeys struct {
	r    *reactor.Reactor
	mu   sync.Mutex
	sent []string
}

func (k *sortKeys) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var ev events.DynamoDBEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	k.mu.Lock()
	for _, rec := range ev.Records {
		k.sent = append(k.sent, rec.Change.Keys["sk"].String())
	}
	k.mu.Unlock()
	resp, err := k.r.Handle(ctx, ev)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}

func (k *sortKeys) Sent() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.sent...)
}

var _ = Describe("a job's log compacted once the job ends", Ordered,
	Label(testsupport.Integration, testsupport.Req(10), testsupport.Req(20), testsupport.Op("logs.chunk.upload"), testsupport.Op("job.finish")), func() {
		var (
			db     *dynamodb.Client
			st     *dynamodbstreams.Client
			q      *sqs.Client
			bucket blobs.Bucket
		)

		BeforeAll(func(ctx SpecContext) {
			endpoints := stack.Use(ctx)
			cfg := aws.Config{
				Region:      devstack.Region,
				Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			q = sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(endpoints.SQS) })
			bucket = blobs.Bucket{API: s3.NewFromConfig(cfg, func(o *s3.Options) {
				o.BaseEndpoint = aws.String(endpoints.S3)
				o.UsePathStyle = true
			}), Name: defs.Store.Name, CreateTagging: defs.LogChunks.Tagging()}
		})

		// delay stands in for defs.EdgeTimeout, so the spec waits seconds,
		// not half a minute.
		const delay = 3 * time.Second

		It("never sends the reactor a chunk, and compacts the log into its object, offset table and log item after the delay", func(ctx SpecContext) {
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-logs")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			table := store.New(db, def.Name)

			qo, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := q.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: qo.QueueUrl})
				Expect(err).NotTo(HaveOccurred())
			})

			slogger := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			reg := &reactor.Registry{}
			handlers.Logs(reg, compaction.Queue{API: q, URL: aws.ToString(qo.QueueUrl), Delay: delay})
			inv := &sortKeys{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: slogger}}
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			shim := streams.New(cfg, aws.ToString(out.Table.LatestStreamArn), "pk", st, nil, inv, slogger)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })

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
			finished := time.Now()

			By("the reactor seeing the job end, and none of the chunks")
			Eventually(inv.Sent).WithTimeout(20 * time.Second).Should(ContainElement("JOB"))
			Expect(inv.Sent()).To(HaveEach("JOB"))

			By("the compaction arriving no sooner than the delay")
			var msg sqs.ReceiveMessageOutput
			Eventually(func(g Gomega) {
				m, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: qo.QueueUrl, WaitTimeSeconds: 1})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(m.Messages).To(HaveLen(1))
				msg = *m
			}).WithTimeout(20 * time.Second).Should(Succeed())
			Expect(time.Since(finished)).To(BeNumerically(">=", delay-500*time.Millisecond))
			_, err = svc.Read(ctx, jobID, 0, 1)
			Expect(err).NotTo(HaveOccurred())
			_, err = items.Logs{Table: table}.Log(ctx, jobID)
			Expect(err).To(MatchError(logs.ErrNotFound), "the log is live until the compactor runs")

			By("the compactor consuming it")
			ev := events.SQSEvent{Records: []events.SQSMessage{{MessageId: aws.ToString(msg.Messages[0].MessageId), Body: aws.ToString(msg.Messages[0].Body)}}}
			resp, err := handlers.Compact(svc, log.New("compactor"))(ctx, ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())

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
			l, err := items.Logs{Table: table}.Log(ctx, jobID)
			Expect(err).NotTo(HaveOccurred())
			Expect(l.Length).To(Equal(uint64(len(original))))
			Expect(l.Gaps).To(BeEmpty())
		})
	})
