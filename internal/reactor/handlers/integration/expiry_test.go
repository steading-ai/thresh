package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedtypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	timeradapters "github.com/steading-ai/thresh/internal/adapters/timers"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("a job no environment acquires", Label(testsupport.Integration, "expiry", testsupport.Req(15), testsupport.Req(23)), func() {
	// expiry is the configured job expiry, the least
	// config.DeadlineBounds allows, so the spec waits it out.
	const expiry = 2 * time.Minute

	It("expires its expiry after its creation through the Scheduler, failing its build, with no environment requested", func(ctx SpecContext) {
		e := stack.Use(ctx)
		creds := credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, "")
		cfg := aws.Config{Region: devstack.Region, Credentials: creds}
		db := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		st := dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		queues := sqs.New(sqs.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.SQS), Credentials: creds})
		schedules := scheduler.New(scheduler.Options{Region: devstack.Region, BaseEndpoint: aws.String(e.Scheduler), Credentials: creds})

		def := defs.Thresh
		def.Name = testkit.RunName("thresh-expiry")
		_, err := adapters.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
		})
		desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
		Expect(err).NotTo(HaveOccurred())
		table := store.New(db, def.Name)
		table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.JobExpiryTimer: expiry}})

		q, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(testkit.RunName("timers-expiry"))})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) { _, _ = queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl}) })
		attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		Expect(err).NotTo(HaveOccurred())
		router := &timers.Router{
			Scheduler: timeradapters.Scheduler{API: schedules, Queue: attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], Role: "arn:aws:iam::000000000000:role/thresh-timers"},
			Delay:     timeradapters.Delay{API: queues, QueueURL: aws.ToString(q.QueueUrl)},
		}

		// The reactor arms deadlines and evaluates the step graph, and
		// no provisioning handler is registered, as with no capacity: no
		// pass reserves.
		log := slog.New(slog.NewTextHandler(GinkgoWriter, nil))
		reg := &reactor.Registry{}
		handlers.Deadlines(reg, router)
		handlers.DAG(reg, &build.Evaluator{Store: items.Builds{Table: table}})
		sc := streams.FromMapping(defs.ReactorStream)
		sc.OnFailureQueueURL = ""
		shim := streams.New(sc, aws.ToString(desc.Table.LatestStreamArn), "pk", st, nil, lambdaInvoker{r: &reactor.Reactor{Codec: codec{}, Registry: reg, Log: log}}, log)
		runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		done := make(chan struct{})
		go func() { defer close(done); _ = shim.Run(runCtx) }()
		DeferCleanup(func() { cancel(); <-done })

		d := &timers.Dispatcher{Log: log}
		d.Register(timers.Kind(state.JobExpiryTimer), timers.Handler{
			Epoch: items.Deadlines{Table: table}.Epoch(state.JobExpiryTimer),
			Fire: func(ctx context.Context, f timers.Fired) error {
				return (&job.Service{Store: items.Jobs{Table: table}}).Expire(ctx, f.Entity)
			},
		})

		By("creating a build of one command step, whose job is created now")
		created := time.Now().UTC()
		id := testkit.RunName("job")
		p, err := pipeline.Parse(strings.NewReader("steps:\n  - command: true\n    key: " + id + "\n"))
		Expect(err).NotTo(HaveOccurred())
		g, err := pipeline.Graph(p, func(*pipeline.Step) bool { return true })
		Expect(err).NotTo(HaveOccurred())
		raw, err := json.Marshal(g)
		Expect(err).NotTo(HaveOccurred())
		gi := items.BuildGraph{BuildID: "b", Version: state.First, Graph: string(raw), Nodes: make([]items.GraphNode, len(g.Nodes))}
		for i, n := range g.Nodes {
			if n.Kind.HasJobs() {
				gi.Nodes[i] = items.GraphNode{Jobs: []items.GraphJob{{ID: id}}}
			}
		}
		for _, v := range []items.Keyed{
			items.Job{
				ID: id, BuildID: "b", StepID: id, Attempt: 1, PipelineID: "p", State: state.JobWaiting, Version: state.First,
				ScheduledAt: items.Time(created), CreatedAt: items.Time(created),
			},
			gi,
			items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		Expect(itemstest.CountActivity(ctx, table, "b")).To(Succeed())
		jobOf := func() items.Job {
			it, err := table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		By("the job becomes runnable, with its expiry due its expiry after its creation, armed as a Scheduler schedule")
		Eventually(func() state.JobState { return jobOf().State }).WithTimeout(time.Minute).Should(Equal(state.JobRunnable))
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(it).To(HaveKeyWithValue(state.JobExpiryTimer.DueAttribute(), &types.AttributeValueMemberS{Value: store.Due(created.Add(expiry))}))
		name := aws.String(string(state.JobExpiryTimer) + "-" + id)
		var sched *scheduler.GetScheduleOutput
		Eventually(func() error {
			sched, err = schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: name})
			return err
		}).WithTimeout(time.Minute).Should(Succeed())
		Expect(sched.ActionAfterCompletion).To(Equal(schedtypes.ActionAfterCompletionDelete))

		By("the schedule fires once its due time passes, and the shim deletes it")
		delivered := 0
		Eventually(func() int {
			out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, WaitTimeSeconds: 5, MaxNumberOfMessages: 10})
			Expect(err).NotTo(HaveOccurred())
			ev := events.SQSEvent{}
			for _, m := range out.Messages {
				ev.Records = append(ev.Records, events.SQSMessage{MessageId: aws.ToString(m.MessageId), Body: aws.ToString(m.Body)})
				_, err := queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: q.QueueUrl, ReceiptHandle: m.ReceiptHandle})
				Expect(err).NotTo(HaveOccurred())
			}
			resp, err := d.HandleSQS(ctx, ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			delivered += len(ev.Records)
			return delivered
		}).WithTimeout(expiry + 2*time.Minute).WithPolling(time.Millisecond).Should(Equal(1))
		Expect(time.Now()).To(BeTemporally(">=", created.Add(expiry)), "no sooner than its expiry after creation")
		Eventually(func() bool {
			_, err := schedules.GetSchedule(ctx, &scheduler.GetScheduleInput{Name: name})
			var missing *schedtypes.ResourceNotFoundException
			return errors.As(err, &missing)
		}).WithTimeout(30 * time.Second).Should(BeTrue())

		By("the job is expired, its build failed, and no environment was requested")
		Expect(jobOf().State).To(Equal(state.JobExpired))
		Eventually(func() state.BuildState {
			it, err := table.Get(ctx, items.BuildKey("b"), true)
			Expect(err).NotTo(HaveOccurred())
			b, err := items.Decode[items.Build](it)
			Expect(err).NotTo(HaveOccurred())
			return b.State
		}).WithTimeout(time.Minute).Should(Equal(state.BuildFailed))
		Expect(jobOf().EnvID).To(BeEmpty())
		scan, err := db.Scan(ctx, &dynamodb.ScanInput{TableName: &def.Name})
		Expect(err).NotTo(HaveOccurred())
		for _, it := range scan.Items {
			Expect(it["pk"].(*types.AttributeValueMemberS).Value).NotTo(HavePrefix(items.EnvironmentKey("").PK))
		}
	}, SpecTimeout(8*time.Minute))
})
