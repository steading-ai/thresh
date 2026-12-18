package streams_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gstruct"

	"github.com/steading-ai/thresh/internal/adapters/streamreplay"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// recorder invokes the test handler under the Runtime Interface Emulator
// and records every event it is sent, in order, with the handler's
// response: what the handler receives and what it answers.
type recorder struct {
	next      streams.Invoker
	mu        sync.Mutex
	events    []events.DynamoDBEvent
	responses []string
}

func (r *recorder) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var e events.DynamoDBEvent
	if err := json.Unmarshal(payload, &e); err != nil {
		return nil, err
	}
	out, err := r.next.Invoke(ctx, payload)
	if err == nil {
		r.mu.Lock()
		r.events = append(r.events, e)
		r.responses = append(r.responses, string(out))
		r.mu.Unlock()
	}
	return out, err
}

// Sequences returns the sequence numbers of every batch received.
func (r *recorder) Sequences() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.events))
	for i, e := range r.events {
		for _, rec := range e.Records {
			out[i] = append(out[i], rec.Change.SequenceNumber)
		}
	}
	return out
}

// Errors returns the handler's function errors, which a spec whose handler
// should succeed expects none of.
func (r *recorder) Errors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, resp := range r.responses {
		if strings.Contains(resp, `"errorType"`) {
			out = append(out, resp)
		}
	}
	return out
}

func (r *recorder) Records() []events.DynamoDBEventRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []events.DynamoDBEventRecord
	for _, e := range r.events {
		out = append(out, e.Records...)
	}
	return out
}

var _ = Describe("the streams shim against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(34), testsupport.Req(20)), func() {
	var (
		endpoints devstack.Endpoints
		urls      []string
		replicas  []string
		db        *dynamodb.Client
		st        *dynamodbstreams.Client
		q         *sqs.Client
	)

	BeforeAll(func(ctx SpecContext) {
		endpoints = stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
		st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
		q = sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(endpoints.SQS) })

		bootstrap := filepath.Join(GinkgoT().TempDir(), "bootstrap")
		build := exec.CommandContext(ctx, "go", "build", "-o", bootstrap, "./testdata/handler")
		build.Env = append(build.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
		out, err := build.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		// Three replicas, so specs can run the parallel lanes; a spec that
		// relies on the handler remembering a record uses the first alone.
		for range 3 {
			c := docker(ctx, "create", "--label", "thresh.spec=shim-streams", "--publish", "127.0.0.1::8080", devstack.RIEImage, "handler")
			DeferCleanup(func(ctx context.Context) { docker(ctx, "rm", "--force", c) })
			docker(ctx, "cp", bootstrap, c+":/var/runtime/bootstrap")
			docker(ctx, "start", c)
			replicas = append(replicas, c)
			port := strings.Split(docker(ctx, "port", c, "8080"), "\n")[0]
			urls = append(urls, "http://"+port+"/2015-03-31/functions/function/invocations")
		}
	}, NodeTimeout(5*60e9))

	// fixture is one spec's throwaway table, its stream, its on-failure
	// queue and a shim reading it with the reactor's settings, which a
	// spec adjusts before start.
	type fixture struct {
		table, streamArn, queueURL string
		cfg                        streams.Config
		rec                        *recorder
	}

	newFixture := func(ctx context.Context) *fixture {
		f := &fixture{table: "spec-" + randomHex()}
		out, err := db.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:   &f.table,
			BillingMode: ddbtypes.BillingModePayPerRequest,
			AttributeDefinitions: []ddbtypes.AttributeDefinition{
				{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
				{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			},
			KeySchema: []ddbtypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
				{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
			},
			StreamSpecification: &ddbtypes.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: ddbtypes.StreamViewTypeNewAndOldImages},
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &f.table})
			Expect(err).NotTo(HaveOccurred())
		})
		waiter := dynamodb.NewTableExistsWaiter(db, func(o *dynamodb.TableExistsWaiterOptions) { o.MinDelay = 200 * time.Millisecond })
		Expect(waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: &f.table}, 30*time.Second)).To(Succeed())
		f.streamArn = aws.ToString(out.TableDescription.LatestStreamArn)
		Expect(f.streamArn).NotTo(BeEmpty())
		qo, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &f.table})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := q.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: qo.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		// The host and account Compose's shim uses: ElasticMQ finds the
		// queue by its name.
		f.queueURL = "http://sqs:9324/000000000000/" + f.table
		f.cfg = streams.FromMapping(defs.ReactorStream)
		f.cfg.OnFailureQueueURL = f.queueURL
		f.cfg.FunctionURLs = urls
		return f
	}

	// putKey writes an item at pk and sk; put writes one at sort key JOB,
	// which the reactor's filter passes.
	putKey := func(ctx context.Context, f *fixture, pk, sk string, attrs map[string]string) {
		item := map[string]ddbtypes.AttributeValue{
			"pk": &ddbtypes.AttributeValueMemberS{Value: pk},
			"sk": &ddbtypes.AttributeValueMemberS{Value: sk},
		}
		for k, v := range attrs {
			item[k] = &ddbtypes.AttributeValueMemberS{Value: v}
		}
		_, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &f.table, Item: item})
		Expect(err).NotTo(HaveOccurred())
	}
	put := func(ctx context.Context, f *fixture, pk string, attrs map[string]string) {
		putKey(ctx, f, pk, "JOB", attrs)
	}

	start := func(ctx context.Context, f *fixture) {
		f.rec = &recorder{next: streams.NewPool(f.cfg.FunctionURLs)}
		log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
		shim := streams.New(f.cfg, f.streamArn, "pk", st, q, f.rec, log)
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); _ = shim.Run(ctx) }()
		DeferCleanup(func() { cancel(); <-done })
	}

	// writes puts n versions of one item, v=1 to n, with behaviour on the
	// version at, and returns nothing: the stream holds the records.
	writes := func(ctx context.Context, f *fixture, pk string, n, at int, behaviour string) {
		for v := 1; v <= n; v++ {
			attrs := map[string]string{"v": strconv.Itoa(v)}
			if v == at {
				attrs["behaviour"] = behaviour
			}
			put(ctx, f, pk, attrs)
		}
	}

	versions := func(recs []events.DynamoDBEventRecord) []string {
		var out []string
		for _, r := range recs {
			out = append(out, r.Change.NewImage["v"].String())
		}
		return out
	}

	It("delivers a put as a DynamoDBEvent with its keys, images and sequence number", func(ctx SpecContext) {
		f := newFixture(ctx)
		start(ctx, f)
		put(ctx, f, "A", map[string]string{"v": "1"})
		put(ctx, f, "A", map[string]string{"v": "2"})
		Eventually(f.rec.Records).WithTimeout(20 * time.Second).Should(HaveLen(2))
		recs := f.rec.Records()
		Expect(recs[0].EventName).To(Equal("INSERT"))
		Expect(recs[1].EventName).To(Equal("MODIFY"))
		r := recs[1]
		Expect(r.EventSourceArn).To(Equal(f.streamArn))
		Expect(r.EventSource).To(Equal("aws:dynamodb"))
		Expect(r.Change.Keys).To(HaveLen(2))
		Expect(r.Change.Keys["pk"].String()).To(Equal("A"))
		Expect(r.Change.Keys["sk"].String()).To(Equal("JOB"))
		Expect(r.Change.NewImage["v"].String()).To(Equal("2"))
		Expect(r.Change.OldImage["v"].String()).To(Equal("1"))
		Expect(r.Change.StreamViewType).To(Equal("NEW_AND_OLD_IMAGES"))
		Expect(r.Change.SequenceNumber).NotTo(BeEmpty())
		Expect(r.Change.SequenceNumber > recs[0].Change.SequenceNumber).To(BeTrue())
		Expect(r.Change.ApproximateCreationDateTime.IsZero()).To(BeFalse())
		Expect(f.rec.Errors()).To(BeEmpty(), "the handler decoded every event")
	})

	It("never invokes the function for a record the filter refuses, such as a chunk of a job's log", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		f := newFixture(ctx)
		start(ctx, f)
		for i := range 5 {
			putKey(ctx, f, "LOG#j", fmt.Sprintf("CHUNK#%010d", i), map[string]string{"v": "chunk"})
		}
		put(ctx, f, "JOB#j", map[string]string{"v": "1"})
		Eventually(f.rec.Records).WithTimeout(20 * time.Second).Should(HaveLen(1))
		Consistently(f.rec.Records).WithTimeout(2 * time.Second).Should(HaveLen(1))
		Expect(f.rec.Records()[0].Change.Keys["sk"].String()).To(Equal("JOB"))
	})

	It("redelivers from the record a partial failure names, never the records before it", func(ctx SpecContext) {
		f := newFixture(ctx)
		f.cfg.FunctionURLs = urls[:1]
		writes(ctx, f, "B", 5, 3, "fail-once")
		start(ctx, f)
		Eventually(func() int { return len(f.rec.Sequences()) }).WithTimeout(20 * time.Second).Should(Equal(2))
		Consistently(func() int { return len(f.rec.Sequences()) }).WithTimeout(2 * time.Second).Should(Equal(2))
		batches := f.rec.Sequences()
		Expect(batches[0]).To(HaveLen(5))
		Expect(batches[1]).To(Equal(batches[0][2:]))
	})

	It("isolates a poison record by bisecting, sends its range to the on-failure queue after the retries, and continues", func(ctx SpecContext) {
		f := newFixture(ctx)
		f.cfg.MaximumRetryAttempts = 2
		writes(ctx, f, "C", 5, 3, "error")
		start(ctx, f)

		var bodies []string
		Eventually(func() []string {
			bodies = append(bodies, receive(ctx, q, f.table)...)
			return bodies
		}).WithTimeout(30 * time.Second).Should(HaveLen(1))
		var failure streams.OnFailure
		Expect(json.Unmarshal([]byte(bodies[0]), &failure)).To(Succeed())
		poison := f.rec.Sequences()[0][2]
		Expect(failure.RequestContext.Condition).To(Equal("RetryAttemptsExhausted"))
		Expect(failure.ResponseContext.FunctionError).To(Equal("Unhandled"))
		Expect(failure.DDBStreamBatchInfo.StartSequenceNumber).To(Equal(poison))
		Expect(failure.DDBStreamBatchInfo.EndSequenceNumber).To(Equal(poison))
		Expect(failure.DDBStreamBatchInfo.BatchSize).To(Equal(1))
		Expect(failure.DDBStreamBatchInfo.StreamArn).To(Equal(f.streamArn))
		Expect(failure.DDBStreamBatchInfo.ShardID).NotTo(BeEmpty())

		alone := 0
		for _, b := range f.rec.Sequences() {
			if len(b) == 1 && b[0] == poison {
				alone++
			}
		}
		Expect(alone).To(Equal(3), "isolated, then retried twice")

		put(ctx, f, "C", map[string]string{"v": "6"})
		Eventually(func() []string { return versions(f.rec.Records()) }).WithTimeout(20 * time.Second).Should(ContainElement("6"))
		Expect(versions(f.rec.Records())).To(ContainElements("4", "5"))
	})

	It("replays a discarded batch from the on-failure queue once its fault is fixed, and empties the queue", func(ctx SpecContext) {
		f := newFixture(ctx)
		f.cfg.MaximumRetryAttempts = 1
		writes(ctx, f, "R", 3, 2, "error-until-healed")
		putKey(ctx, f, "R", "CHUNK#1", map[string]string{"v": "chunk"})
		start(ctx, f)
		Eventually(func() int {
			n, err := depth(ctx, q, f.table)
			Expect(err).NotTo(HaveOccurred())
			return n
		}).WithTimeout(30 * time.Second).Should(Equal(1))
		poison := f.rec.Sequences()[0][1]

		replay := &streamreplay.Replayer{Queue: q, Stream: st, Invoker: f.rec, QueueName: f.table, Mapping: defs.ReactorStream, DryRun: true}
		out, err := replay.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(HaveExactElements(gstruct.MatchFields(gstruct.IgnoreExtras, gstruct.Fields{"Start": Equal(poison), "End": Equal(poison), "Records": Equal(1), "Replayed": BeFalse()})))
		Expect(depth(ctx, q, f.table)).To(Equal(1), "a dry run leaves the message")

		replay.DryRun = false
		out, err = replay.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(HaveExactElements(gstruct.MatchFields(gstruct.IgnoreExtras, gstruct.Fields{"Replayed": BeFalse(), "Reason": ContainSubstring("the reactor failed")})))
		Expect(depth(ctx, q, f.table)).To(Equal(1), "a batch the function fails again stays in the queue")

		healed := filepath.Join(GinkgoT().TempDir(), "healed")
		Expect(os.WriteFile(healed, nil, 0o600)).To(Succeed())
		for _, c := range replicas {
			docker(ctx, "cp", healed, c+":/tmp/healed")
			DeferCleanup(func(ctx context.Context) { docker(ctx, "exec", c, "rm", "-f", "/tmp/healed") })
		}
		before := len(f.rec.Sequences())
		out, err = replay.Run(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(HaveExactElements(gstruct.MatchFields(gstruct.IgnoreExtras, gstruct.Fields{"Replayed": BeTrue(), "Records": Equal(1)})))
		Expect(f.rec.Sequences()[before:]).To(Equal([][]string{{poison}}), "the replay invoked the function with the batch's record alone")
		Expect(depth(ctx, q, f.table)).To(BeZero())
	})

	It("delivers every record at least twice, with the same sequence numbers, under redelivery fault injection", func(ctx SpecContext) {
		f := newFixture(ctx)
		f.cfg.RedeliverOnce = true
		for i := range 5 {
			put(ctx, f, "D"+strconv.Itoa(i), map[string]string{"v": "1"})
		}
		start(ctx, f)
		count := func() map[string]int {
			n := map[string]int{}
			for _, b := range f.rec.Sequences() {
				for _, s := range b {
					n[s]++
				}
			}
			return n
		}
		Eventually(func() int { return len(count()) }).WithTimeout(20 * time.Second).Should(Equal(5))
		Eventually(func() []int {
			var low []int
			for _, c := range count() {
				if c < 2 {
					low = append(low, c)
				}
			}
			return low
		}).WithTimeout(10 * time.Second).Should(BeEmpty())
		Expect(f.rec.Errors()).To(BeEmpty())
	})

	It("delivers one item's records in the order they were written while other items proceed", func(ctx SpecContext) {
		f := newFixture(ctx)
		f.cfg.BatchSize = 2
		start(ctx, f)
		const n = 30
		for v := 1; v <= n; v++ {
			for _, pk := range []string{"E1", "E2", "E3"} {
				put(ctx, f, pk, map[string]string{"v": strconv.Itoa(v)})
			}
		}
		Eventually(func() int { return len(f.rec.Records()) }).WithTimeout(60 * time.Second).Should(Equal(3 * n))
		byItem := map[string][]int{}
		for _, r := range f.rec.Records() {
			v, err := strconv.Atoi(r.Change.NewImage["v"].String())
			Expect(err).NotTo(HaveOccurred())
			pk := r.Change.Keys["pk"].String()
			byItem[pk] = append(byItem[pk], v)
		}
		for pk, vs := range byItem {
			Expect(slices.IsSorted(vs)).To(BeTrue(), "%s arrived as %v", pk, vs)
			Expect(vs).To(HaveLen(n), pk)
		}
		Expect(f.rec.Errors()).To(BeEmpty())
	})
})

func randomHex() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// receive returns the bodies of the messages waiting on queue, deleting
// them.
func receive(ctx context.Context, q *sqs.Client, queue string) []string {
	GinkgoHelper()
	url, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &queue})
	Expect(err).NotTo(HaveOccurred())
	out, err := q.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 1})
	Expect(err).NotTo(HaveOccurred())
	var bodies []string
	for _, m := range out.Messages {
		bodies = append(bodies, aws.ToString(m.Body))
		_, err := q.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: url.QueueUrl, ReceiptHandle: m.ReceiptHandle})
		Expect(err).NotTo(HaveOccurred())
	}
	return bodies
}

// depth counts the messages in queue, visible or not.
func depth(ctx context.Context, q *sqs.Client, queue string) (int, error) {
	url, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &queue})
	if err != nil {
		return 0, err
	}
	a, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: url.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{
		sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
	}})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, v := range a.Attributes {
		i, _ := strconv.Atoi(v)
		n += i
	}
	return n, nil
}

func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %s: %s", strings.Join(args, " "), out)
	return strings.TrimSpace(string(out))
}
