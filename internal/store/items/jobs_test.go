package items_test

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gstruct"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// jobTokens counts what it issues and spends, standing in for
// creds.Service.
type jobTokens struct {
	mu     sync.Mutex
	issued int
}

func (t *jobTokens) IssueJob(_ context.Context, _, jobID string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.issued++
	return "bkaj_" + jobID, nil
}

func (*jobTokens) SpendAcquisitions(context.Context, string) error { return nil }

var _ = Describe("Jobs in the table", Ordered, Label(testsupport.Integration, testsupport.Req(2), testsupport.Req(8), testsupport.Req(9), testsupport.Op("job.acquire")), func() {
	var table *store.Table

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-jobs")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
	})

	// seed writes a pipeline, build, step, agent, environment in envState
	// and a provisioning job bound to it, and returns the environment's
	// and job's IDs.
	seed := func(ctx SpecContext, envState state.EnvState) (string, string) {
		GinkgoHelper()
		p, b, env, jobID, agentID, q := testkit.RunName("p"), testkit.RunName("b"), testkit.RunName("env"), testkit.RunName("job"), testkit.RunName("agent"), testkit.RunName("q")
		def, err := json.Marshal(pipeline.Step{Kind: pipeline.KindCommand, Key: "test", Command: &pipeline.Command{Command: "make test"}})
		Expect(err).NotTo(HaveOccurred())
		for _, v := range []items.Keyed{
			items.Pipeline{ID: p, Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "main", Version: state.First},
			items.Build{ID: b, PipelineID: p, Number: 1, State: state.BuildRunning, Version: state.First, Commit: "abc", Branch: "main"},
			items.Step{ID: "s1", BuildID: b, Definition: string(def)},
			items.Agent{ID: agentID, EnvID: env, Name: "thresh-1", Version: state.First},
			items.Queue{ID: q, ClusterID: "c", QueueKey: "linux", Image: "agent", MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64", Tags: map[string]string{"os": "linux"}, Version: state.First},
			items.Environment{ID: env, JobID: jobID, State: envState, Version: state.First, AgentID: agentID},
			items.Job{ID: jobID, BuildID: b, StepID: "s1", Attempt: 1, PipelineID: p, QueueID: q, EnvID: env, State: state.JobProvisioning, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		return env, jobID
	}
	service := func(tokens *jobTokens) *job.Service {
		return &job.Service{Store: items.Jobs{Table: table}, Tokens: tokens, Org: job.Org{Slug: "acme", ChunksMaxSizeBytes: job.ChunksMaxSizeBytes, ChunksIntervalSeconds: 1}}
	}

	It("acquires once under concurrency, then starts and finishes with replays", func(ctx SpecContext) {
		envID, jobID := seed(ctx, state.EnvBound)
		tokens := &jobTokens{}
		svc := service(tokens)
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				defer GinkgoRecover()
				p, err := svc.Acquire(ctx, envID, jobID)
				Expect(err).NotTo(HaveOccurred())
				Expect(p.ID).To(Equal(jobID))
				Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_NAME", "thresh-1"))
				Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_COMMAND", "make test"))
				Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_QUEUE", "linux"))
				Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_OS", "linux"))
			})
		}
		wg.Wait()
		j, err := items.Jobs{Table: table}.Job(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(j.State).To(Equal(state.JobAcquired))
		Expect(j.Version).To(Equal(state.First.Next()))

		for range 2 {
			Expect(svc.Start(ctx, envID, jobID, "2026-12-03T10:30:00Z")).To(Succeed())
		}
		f := job.Finish{ExitStatus: "-1", Signal: "SIGKILL", SignalReason: "cancel", FinishedAt: "2026-12-03T10:35:00Z", ChunksFailedCount: 2}
		for range 2 {
			Expect(svc.Finish(ctx, envID, jobID, f)).To(Succeed())
		}
		j, err = items.Jobs{Table: table}.Job(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Version).To(Equal(state.First.Next().Next().Next()))
		Expect(j.StartedAt).To(Equal("2026-12-03T10:30:00Z"))
		Expect(j.Finish).To(gstruct.PointTo(Equal(f)))
		f.ExitStatus = "0"
		Expect(svc.Finish(ctx, envID, jobID, f)).To(MatchError(job.ErrRefused))
	})

	It("refuses to acquire for an environment that isn't bound", func(ctx SpecContext) {
		envID, jobID := seed(ctx, state.EnvDraining)
		_, err := service(&jobTokens{}).Acquire(ctx, envID, jobID)
		Expect(err).To(MatchError(job.ErrNotAcquirable))
		j, err := items.Jobs{Table: table}.Job(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(j.State).To(Equal(state.JobProvisioning))
	})

	It("refuses an acquire transaction whose environment stopped being bound", func(ctx SpecContext) {
		envID, jobID := seed(ctx, state.EnvBound)
		jobs := items.Jobs{Table: table}
		j, err := jobs.Job(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		env, err := items.Agents{Table: table}.Env(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.Agents{Table: table}.Transition(ctx, env, state.EnvDraining, nil)).To(Succeed())
		Expect(jobs.Acquire(ctx, j, job.Fields{})).To(MatchError(job.ErrStale))
	})
})
