package items_test

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("The deadline sweep over the due index", Label(testsupport.Integration, testsupport.Req(21), testsupport.Req(15), testsupport.Req(23)), func() {
	It("resolves, in one pass, a job's expiry and a build's lifetime whose timers were never armed", func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-due")
		_, err := adapters.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table := store.New(db, def.Name)
		table.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.JobExpiryTimer: time.Minute, state.BuildLifetimeTimer: time.Minute}})
		it, err := items.Encode(items.Pipeline{ID: "p", Slug: "p", Repository: "r", Version: state.First, NextBuildNumber: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())

		By("creating a build, which arms its lifetime, through the submission's write")
		g, err := dag.New([]dag.Step{{Kind: dag.Command, Key: "a"}}, nil)
		Expect(err).NotTo(HaveOccurred())
		created, _ := state.Build.Create()
		scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		buildID := ids.ULID(time.Now())
		_, err = items.Submissions{Table: table}.Create(ctx, build.NewBuild{ID: buildID, PipelineID: "p", CreatedAt: time.Now(), State: scheduled, Graph: g}, nil)
		Expect(err).NotTo(HaveOccurred())

		By("making a job runnable, which arms its expiry, through a build plan's write")
		jobID := ids.ULID(time.Now())
		for _, v := range []items.Keyed{
			items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First},
			items.BuildGraph{BuildID: "b", Version: state.First, Graph: "{}"},
			items.Job{ID: jobID, BuildID: "b", StepID: "s", Attempt: 1, State: state.JobPending, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		Expect(items.Builds{Table: table}.Write(ctx, build.Plan{
			BuildID: "b", Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: state.First}, GraphVersion: state.First, State: state.BuildRunning,
			Jobs: []build.JobChange{{
				ID: jobID, Job: build.Job{ID: jobID, QueueID: "q", PipelineID: "p"},
				From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobRunnable, BecameReady: true,
			}},
		})).To(Succeed())

		// Each write knew every due time its item keeps, so next_due is
		// exactly the deadline it armed.
		dropped := map[state.TimerKind]string{}
		for key, k := range map[store.Key]state.TimerKind{items.BuildKey(buildID): state.BuildLifetimeTimer, items.JobKey(jobID): state.JobExpiryTimer} {
			it, err := table.Get(ctx, key, true)
			Expect(err).NotTo(HaveOccurred())
			Expect(it).To(HaveKey(k.DueAttribute()))
			Expect(it["next_due"]).To(Equal(it[k.DueAttribute()]), "%s", key)
			Expect(it["due_pk"]).To(Equal(&types.AttributeValueMemberS{Value: store.DuePartition(it[k.DueAttribute()].(*types.AttributeValueMemberS).Value)}))
			dropped[k] = it[k.DueAttribute()].(*types.AttributeValueMemberS).Value
		}

		// No timer was armed: nothing but the sweep fires them. Its clock
		// runs an hour ahead, past both deadlines. Each fires its
		// consequence through the handler a timer invokes, which checks
		// the epoch.
		var fired []recovery.Due
		d := &timers.Dispatcher{}
		d.Register(timers.Kind(state.JobExpiryTimer), timers.Handler{
			Epoch: items.Deadlines{Table: table}.Epoch(state.JobExpiryTimer),
			Fire: func(ctx context.Context, f timers.Fired) error {
				return (&job.Service{Store: items.Jobs{Table: table}}).Expire(ctx, f.Entity)
			},
		})
		d.Register(timers.Kind(state.BuildLifetimeTimer), timers.Handler{
			Epoch: items.Deadlines{Table: table}.Epoch(state.BuildLifetimeTimer),
			Fire: func(ctx context.Context, f timers.Fired) error {
				return (&cancel.Service{Store: items.Builds{Table: table}}).Expire(ctx, f.Entity)
			},
		})
		sweep := &recovery.Sweep{
			Store: items.Sweeps{Table: table},
			Fire: func(ctx context.Context, due recovery.Due) error {
				fired = append(fired, due)
				return d.Dispatch(ctx, timers.Fired{Kind: timers.Kind(due.Kind), Entity: due.Entity, Epoch: due.Epoch})
			},
			Kinds:     map[state.TimerKind]bool{state.JobExpiryTimer: true, state.BuildLifetimeTimer: true},
			Tolerance: time.Minute,
			Now:       func() time.Time { return time.Now().Add(time.Hour) },
		}
		// The index is eventually consistent: wait until it lists both.
		Eventually(func() ([]recovery.Guarded, error) {
			return items.Sweeps{Table: table}.Overdue(ctx, time.Now().Add(time.Hour), 10)
		}).WithTimeout(10 * time.Second).Should(HaveLen(2))

		_, n, err := sweep.Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(2))
		Expect(fired).To(ConsistOf(
			And(HaveField("Kind", state.BuildLifetimeTimer), HaveField("Entity", buildID), HaveField("Epoch", int64(1)), HaveField("At", WithTransform(store.Due, Equal(dropped[state.BuildLifetimeTimer])))),
			And(HaveField("Kind", state.JobExpiryTimer), HaveField("Entity", jobID), HaveField("Epoch", int64(1)), HaveField("At", WithTransform(store.Due, Equal(dropped[state.JobExpiryTimer])))),
		), "one pass fires each dropped deadline once")
		it, err = table.Get(ctx, items.JobKey(jobID), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(j.State).To(Equal(state.JobExpired), "the expiry's consequence")
		Expect(it).NotTo(HaveKey(state.JobExpiryTimer.DueAttribute()))
		it, err = table.Get(ctx, items.BuildKey(buildID), true)
		Expect(err).NotTo(HaveOccurred())
		b, err := items.Decode[items.Build](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(b.State).To(Equal(state.BuildCanceling), "the lifetime's consequence; its CancelJobs effect is the reactor's")

		// Each item is settled past what the pass fired, so the index
		// lists neither again.
		Eventually(func() ([]recovery.Guarded, error) {
			return items.Sweeps{Table: table}.Overdue(ctx, time.Now().Add(time.Hour), 10)
		}).WithTimeout(10 * time.Second).Should(BeEmpty())
	})
})
