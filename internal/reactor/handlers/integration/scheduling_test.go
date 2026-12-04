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
	Label(testsupport.Integration, testsupport.Req(11), testsupport.Req(17), testsupport.Req(34)), func() {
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
			out, err := devstack.Exec(ctx, root, endpoints.Project, endpoints.Offline, "shim-sqs-scheduler", "/opt/thresh/bin/shim-sqs", "-invocations")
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
			before := invocations(ctx)
			Consistently(func() int { return invocations(ctx) }).WithContext(ctx).
				WithTimeout(60 * time.Second).WithPolling(5 * time.Second).Should(Equal(before))
		}, SpecTimeout(2*time.Minute))

		It("reserves a job that becomes runnable through a pass, which counts a round of its queue", func(ctx SpecContext) {
			before := invocations(ctx)
			queue, pipeline, id := testkit.RunName("queue"), testkit.RunName("pipeline"), testkit.RunName("job")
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

			Eventually(func() state.JobState { return job(ctx, id).State }).WithContext(ctx).WithTimeout(30 * time.Second).
				Should(Equal(state.JobProvisioning))
			q, err := items.Scheduling{Table: table}.Queue(ctx, queue)
			Expect(err).NotTo(HaveOccurred())
			Expect(q.Rounds).To(Equal(uint64(1)), "a pass reserves as a round of the queue; a direct reservation counts none")
			Expect(invocations(ctx)).To(BeNumerically(">", before))

			By("finishing the job and ending its environment, so it gives back its slot of the stack's global limit")
			envID := job(ctx, id).EnvID
			_, err = table.Transition(ctx, items.JobKey(id), job(ctx, id).Version, func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(state.JobFinished))
			})
			Expect(err).NotTo(HaveOccurred())
			var e items.Environment
			Eventually(func(g Gomega) state.EnvState {
				it, err := table.Get(ctx, items.EnvironmentKey(envID), true)
				g.Expect(err).NotTo(HaveOccurred())
				e, err = items.Decode[items.Environment](it)
				g.Expect(err).NotTo(HaveOccurred())
				return e.State
			}).WithContext(ctx).WithTimeout(30 * time.Second).Should(Equal(state.EnvDraining))
			// The fake backend's report of the termination can be lost to
			// the reactor function's freeze (docs/development.md, "The
			// reactor profile"), so the spec reports it, as the provisioner
			// applies the backend's report.
			Expect(items.Provisioning{Table: table}.End(ctx, items.ProvisionEnv(e), state.EnvTerminated)).To(Succeed())
		})
	})
