package integration_test

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("scheduling passes driven by events in the stack", Ordered,
	Label(testsupport.Integration, testsupport.Req(11), testsupport.Req(17), testsupport.Req(34), testsupport.Op("job.finish")), func() {
		var (
			root      string
			endpoints devstack.Endpoints
			table     *store.Table
		)

		BeforeAll(func(ctx SpecContext) {
			endpoints = stack.Use(ctx, "reactor")
			var err error
			root, err = devstack.Root()
			Expect(err).NotTo(HaveOccurred())
			cfg := aws.Config{
				Region:      devstack.Region,
				Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			}
			db := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
			table = store.New(db, defs.Thresh.Name)
		})

		// invocations is how many times the scheduler's SQS shim has
		// invoked the scheduler.
		invocations := func(ctx context.Context) int {
			GinkgoHelper()
			out, err := devstack.Exec(ctx, root, endpoints.Project, endpoints.Mode, "shim-sqs-scheduler", "/opt/thresh/bin/shim-sqs", "-invocations")
			Expect(err).NotTo(HaveOccurred())
			n, err := strconv.Atoi(strings.TrimSpace(out))
			Expect(err).NotTo(HaveOccurred())
			return n
		}

		job := func(ctx context.Context, id string) items.Job {
			GinkgoHelper()
			it, err := table.Get(ctx, items.JobKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			return j
		}

		It("doesn't invoke the scheduler while nothing changes", func(ctx SpecContext) {
			// stack.Use recreates a profile whose binaries changed, and the
			// recreated reactor reads the stream from where its predecessor
			// stopped, so the passes that catch up must end before the
			// quiet minute starts.
			before := -1
			Eventually(func() bool {
				n := invocations(ctx)
				settled := n == before
				before = n
				return settled
			}).WithContext(ctx).WithTimeout(2 * time.Minute).WithPolling(10 * time.Second).Should(BeTrue())
			Consistently(func() int { return invocations(ctx) }).WithContext(ctx).
				WithTimeout(60 * time.Second).WithPolling(5 * time.Second).Should(Equal(before))
		}, SpecTimeout(4*time.Minute))

		// submit writes a runnable job of queue and its share's count, as
		// the DAG does, and returns its ID.
		submit := func(ctx context.Context, queue, pipeline string) string {
			GinkgoHelper()
			createQueue(ctx, table, queue)
			id := testkit.RunName("job")
			j := items.Job{
				ID: id, StepID: "s", Attempt: 1, PipelineID: pipeline, QueueID: queue,
				State: state.JobRunnable, Version: state.First, ScheduledAt: items.Time(time.Now()),
			}
			j.SetRunnable(time.Now())
			it, err := items.Encode(j)
			Expect(err).NotTo(HaveOccurred())
			var tx store.Tx
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
			tx.Update(items.ShareKey(queue, pipeline), expression.Add(expression.Name("runnable"), expression.Value(1)), expression.ConditionBuilder{})
			Expect(table.Write(ctx, &tx)).To(Succeed())
			return id
		}

		environment := func(g Gomega, ctx context.Context, id string) items.Environment {
			it, err := table.Get(ctx, items.EnvironmentKey(id), true)
			g.Expect(err).NotTo(HaveOccurred())
			e, err := items.Decode[items.Environment](it)
			g.Expect(err).NotTo(HaveOccurred())
			return e
		}

		// finish waits for job id's environment to be launched by the fake
		// backend, which reports the backend's reference for it, then
		// finishes the job, as the edge would, and waits for its
		// environment to terminate.
		finish := func(ctx context.Context, id string) {
			GinkgoHelper()
			Eventually(func() state.JobState { return job(ctx, id).State }).WithContext(ctx).WithTimeout(30 * time.Second).
				Should(Equal(state.JobProvisioning))
			j := job(ctx, id)
			envID := j.EnvID
			Eventually(func(g Gomega) {
				e := environment(g, ctx, envID)
				g.Expect(e.State).To(Equal(state.EnvBooting))
				g.Expect(e.Ref).NotTo(BeEmpty())
			}).WithContext(ctx).WithTimeout(30*time.Second).Should(Succeed(), "environment %s", envID)
			_, err := table.Transition(ctx, items.JobKey(id), j.Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished))
			})
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) state.EnvState { return environment(g, ctx, envID).State }).
				WithContext(ctx).WithTimeout(30*time.Second).Should(Equal(state.EnvTerminated), "environment %s", envID)
		}

		It("reserves a job that becomes runnable through a pass, which counts a round of its queue", func(ctx SpecContext) {
			before := invocations(ctx)
			queue := testkit.RunName("queue")
			id := submit(ctx, queue, testkit.RunName("pipeline"))
			Eventually(func() state.JobState { return job(ctx, id).State }).WithContext(ctx).WithTimeout(30 * time.Second).
				Should(Equal(state.JobProvisioning))
			q, err := items.Scheduling{Table: table}.Queue(ctx, queue)
			Expect(err).NotTo(HaveOccurred())
			Expect(q.Rounds).To(Equal(uint64(1)), "a pass reserves as a round of the queue; a direct reservation counts none")
			Expect(invocations(ctx)).To(BeNumerically(">", before))
			finish(ctx, id)
		})

		// The global counter is the stack's: the spec assumes no other
		// suite holds an environment of the stack while it runs.
		It("terminates the environment of each of 20 jobs finished one after another, giving back every slot", Label(testsupport.Req(1)), func(ctx SpecContext) {
			queue, pipeline := testkit.RunName("queue"), testkit.RunName("pipeline")
			start, err := items.Scheduling{Table: table}.Queue(ctx, queue)
			Expect(err).NotTo(HaveOccurred())
			for range 20 {
				finish(ctx, submit(ctx, queue, pipeline))
			}
			Eventually(func(g Gomega) {
				q, err := items.Scheduling{Table: table}.Queue(ctx, queue)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(q.InUse).To(BeZero())
				g.Expect(q.GlobalInUse).To(Equal(start.GlobalInUse))
			}).WithContext(ctx).WithTimeout(30 * time.Second).Should(Succeed())
		}, SpecTimeout(10*time.Minute))
	})
