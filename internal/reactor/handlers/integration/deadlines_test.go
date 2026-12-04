package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

// lambdaInvoker hands each batch to the reactor in process, as the shim
// invokes the Lambda.
type lambdaInvoker struct{ r *reactor.Reactor }

func (i lambdaInvoker) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var ev events.DynamoDBEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	resp, err := i.r.Handle(ctx, ev)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}

var _ = Describe("deadlines armed from the table's stream", Ordered,
	Label(testsupport.Integration, testsupport.Req(23), testsupport.Req(20)), func() {
		const grace = state.TerminationGraceTimer

		var (
			db        *dynamodb.Client
			st        *dynamodbstreams.Client
			queues    *sqs.Client
			schedules *scheduler.Client
		)

		BeforeAll(func(ctx SpecContext) {
			e := stack.Use(ctx)
			creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
			cfg := aws.Config{Region: devstack.Region, Credentials: creds}
			db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
			queues = sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
			schedules = scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})
		})

		// fixture is a table whose writers arm termination grace 2 s
		// ahead, a reactor arming its deadlines into a timers queue of its
		// own, and a Dispatcher whose termination-grace handler records
		// what it acts on.
		type fixture struct {
			table    *store.Table
			queueURL string
			d        *timers.Dispatcher
			mu       sync.Mutex
			acted    []timers.Fired
		}

		newFixture := func(ctx context.Context, redeliver bool) *fixture {
			GinkgoHelper()
			def := defs.Thresh
			def.Name = testkit.RunName("thresh-deadlines")
			_, err := adapters.EnsureTable(ctx, db, def)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) {
				_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
				Expect(err).NotTo(HaveOccurred())
			})
			desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
			f := &fixture{table: store.New(db, def.Name)}
			f.table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{grace: 2 * time.Second}})

			q, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(testkit.RunName("timers-deadlines"))})
			Expect(err).NotTo(HaveOccurred())
			f.queueURL = aws.ToString(q.QueueUrl)
			DeferCleanup(func(ctx context.Context) {
				_, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl})
			})
			attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
			Expect(err).NotTo(HaveOccurred())
			router := &timers.Router{
				Scheduler: timeradapters.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers"},
				Delay:     timeradapters.Delay{API: queues, QueueURL: f.queueURL},
			}

			log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
			reg := &reactor.Registry{}
			handlers.Deadlines(reg, router)
			cfg := streams.FromMapping(defs.ReactorStream)
			cfg.OnFailureQueueURL = ""
			cfg.RedeliverOnce = redeliver
			shim := streams.New(cfg, aws.ToString(desc.Table.LatestStreamArn), "pk", st, nil, lambdaInvoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
			runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			done := make(chan struct{})
			go func() { defer close(done); _ = shim.Run(runCtx) }()
			DeferCleanup(func() { cancel(); <-done })

			// The consequence a real handler applies, reduced to its
			// write: conditioned on the epoch, which it moves on, and
			// clearing the due time.
			f.d = &timers.Dispatcher{}
			f.d.Register(timers.Kind(grace), timers.Handler{
				Epoch: items.Deadlines{Table: f.table}.Epoch(grace),
				Fire: func(ctx context.Context, fired timers.Fired) error {
					_, err := db.UpdateItem(ctx, deadlineFire(def.Name, fired))
					var failed *types.ConditionalCheckFailedException
					if errors.As(err, &failed) {
						return nil
					}
					if err != nil {
						return err
					}
					f.mu.Lock()
					defer f.mu.Unlock()
					f.acted = append(f.acted, fired)
					return nil
				},
			})
			return f
		}

		// deliver receives from the fixture's queue for within, handing
		// each message to the Dispatcher as the timers Lambda's event
		// source would, and returns how many arrived.
		deliver := func(ctx context.Context, f *fixture, within time.Duration) int {
			GinkgoHelper()
			got := 0
			for end := time.Now().Add(within); time.Now().Before(end); {
				out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(f.queueURL), WaitTimeSeconds: 1, MaxNumberOfMessages: 10})
				Expect(err).NotTo(HaveOccurred())
				ev := events.SQSEvent{}
				for _, m := range out.Messages {
					ev.Records = append(ev.Records, events.SQSMessage{MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body)})
					_, err := queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(f.queueURL), ReceiptHandle: m.ReceiptHandle})
					Expect(err).NotTo(HaveOccurred())
				}
				resp, err := f.d.HandleSQS(ctx, ev)
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.BatchItemFailures).To(BeEmpty())
				got += len(ev.Records)
			}
			return got
		}

		acted := func(f *fixture) []timers.Fired {
			f.mu.Lock()
			defer f.mu.Unlock()
			return append([]timers.Fired(nil), f.acted...)
		}

		// running writes a running job and returns it.
		running := func(ctx context.Context, f *fixture) job.Job {
			GinkgoHelper()
			id := testkit.RunName("job")
			it, err := items.Encode(items.Job{ID: id, BuildID: "b", StepID: "s", Attempt: 1, State: state.JobRunning, Version: state.First})
			Expect(err).NotTo(HaveOccurred())
			Expect(f.table.Create(ctx, it)).To(Succeed())
			return job.Job{ID: id, BuildID: "b", StepID: "s", Attempt: 1, State: state.JobRunning, Version: state.First}
		}

		move := func(ctx context.Context, f *fixture, j job.Job, to state.JobState) job.Job {
			GinkgoHelper()
			Expect(items.Jobs{Table: f.table}.Transition(ctx, j, to, job.Fields{})).To(Succeed())
			j.State, j.Version = to, j.Version.Next()
			return j
		}

		deadline := func(ctx context.Context, f *fixture, id string) (int64, string) {
			GinkgoHelper()
			it, err := f.table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			var epoch int64
			if n, ok := it[grace.EpochAttribute()].(*types.AttributeValueMemberN); ok {
				epoch, err = strconv.ParseInt(n.Value, 10, 64)
				Expect(err).NotTo(HaveOccurred())
			}
			var due string
			if s, ok := it[grace.DueAttribute()].(*types.AttributeValueMemberS); ok {
				due = s.Value
			}
			return epoch, due
		}

		It("fires a job's termination grace through the stream and the timers queue at its current epoch", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			j := move(ctx, f, running(ctx, f), state.JobCanceling)
			epoch, due := deadline(ctx, f, j.ID)
			Expect(epoch).To(Equal(int64(1)))
			Expect(due).NotTo(BeEmpty())

			Expect(deliver(ctx, f, 15*time.Second)).To(Equal(1))
			Expect(acted(f)).To(Equal([]timers.Fired{{Kind: timers.Kind(grace), Entity: j.ID, Epoch: 1}}))
		}, SpecTimeout(time.Minute))

		It("drops the timer of a deadline disarmed before it was due", func(ctx SpecContext) {
			f := newFixture(ctx, false)
			j := move(ctx, f, running(ctx, f), state.JobCanceling)
			move(ctx, f, j, state.JobCanceled)
			epoch, due := deadline(ctx, f, j.ID)
			Expect(epoch).To(Equal(int64(2)))
			Expect(due).To(BeEmpty())

			Expect(deliver(ctx, f, 8*time.Second)).To(Equal(1), "the delayed message, which can't be withdrawn, still arrives")
			Expect(acted(f)).To(BeEmpty())
		}, SpecTimeout(time.Minute))

		It("acts once when every stream record is delivered twice", func(ctx SpecContext) {
			f := newFixture(ctx, true)
			j := move(ctx, f, running(ctx, f), state.JobCanceling)

			Expect(deliver(ctx, f, 15*time.Second)).To(Equal(2), "each delivery of the record arms the deadline")
			Expect(acted(f)).To(Equal([]timers.Fired{{Kind: timers.Kind(grace), Entity: j.ID, Epoch: 1}}))
		}, SpecTimeout(time.Minute))
	})

// deadlineFire is a fired deadline's write on the job: conditioned on the
// epoch it fired at, which it moves on, and clearing the due time.
func deadlineFire(table string, f timers.Fired) *dynamodb.UpdateItemInput {
	k := state.TimerKind(f.Kind)
	epoch := expression.NameNoDotSplit(k.EpochAttribute())
	expr, err := expression.NewBuilder().
		WithUpdate(expression.Add(epoch, expression.Value(1)).Remove(expression.NameNoDotSplit(k.DueAttribute()))).
		WithCondition(epoch.Equal(expression.Value(f.Epoch))).
		Build()
	Expect(err).NotTo(HaveOccurred())
	key := items.JobKey(f.Entity)
	return &dynamodb.UpdateItemInput{
		TableName: aws.String(table),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: key.PK},
			"sk": &types.AttributeValueMemberS{Value: key.SK},
		},
		UpdateExpression:          expr.Update(),
		ConditionExpression:       expr.Condition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
	}
}
