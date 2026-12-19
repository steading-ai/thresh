package aws_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The smoke build's steps, by label: one job whose synthetic agent runs
// it through, and one whose agent stops once it has acquired it, which
// leaves the job to the accepted-not-started deadline.
const (
	normalStep = "normal"
	crashStep  = "crash"
	smokeQueue = "smoke"
)

// smokePipeline is the build the smoke spec submits. Each command selects
// its synthetic agent's behaviour (synthetic.Select).
const smokePipeline = "steps:\n" +
	"  - label: " + normalStep + "\n    key: " + normalStep + "\n    command: synthetic:normal:2s:1kbps\n" +
	"  - label: " + crashStep + "\n    key: " + crashStep + "\n    command: synthetic:crash_after:acquire\n"

// The deadlines that can lose an acquired job whose agent is gone, with
// the deployment's deadlines left at their defaults: accepted-not-started,
// counted from the acquisition, and heartbeat loss, counted from the last
// heartbeat or the registration, whichever is later.
var (
	acceptedNotStarted = config.DefaultDeadlines[state.AcceptedNotStartedTimer]
	heartbeatLoss      = config.DefaultDeadlines[state.HeartbeatLossTimer]
	// lostBy is when, after the registration, a job lost by the
	// accepted-not-started deadline has been seen lost: halfway between
	// the two deadlines, so a job lost by heartbeat loss is seen too late.
	lostBy = acceptedNotStarted + (heartbeatLoss-acceptedNotStarted)/2
)

// poll is how often a spec reads a state it waits for.
const poll = 5 * time.Second

var _ = Describe("A deployment in AWS", Ordered, Label(testsupport.AWS, testsupport.Smoke), func() {
	var (
		run = testkit.RunName("thresh-smoke")
		api *native

		tokenID, clusterID, queueID, pipeline, build string
		// jobs are the build's jobs by step label, once the reactor
		// provisioned their environments.
		jobs = map[string]*threshv1.Job{}
	)

	BeforeAll(func() {
		api = newNative()
		// Cleanups run last first. The token goes last, under its own
		// timeout, since every other removal needs it and may take its
		// whole budget.
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			if tokenID == "" {
				// The token was issued, but the spec that lists it failed.
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred(), "finding the smoke spec's token to revoke it")
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the smoke spec's token")
			}
		}, NodeTimeout(time.Minute))
		// Whatever else the specs created goes, whether or not one failed:
		// the build ends, then the pipeline, queue and cluster go. The
		// budgets add up to less than the node's timeout.
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			var errs []error
			if build != "" {
				errs = append(errs, endBuild(ctx, api, build))
			}
			if pipeline != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeletePipeline(api.as(ctx), &threshv1.DeletePipelineRequest{Slug: pipeline})
					return gone(err)
				}))
			}
			if queueID != "" {
				// The queue is refused while its environments live.
				errs = append(errs, retry(ctx, 2*time.Minute, func() error {
					_, err := api.ops.DeleteQueue(api.as(ctx), &threshv1.DeleteQueueRequest{QueueId: queueID})
					return gone(err)
				}))
			}
			if clusterID != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeleteCluster(api.as(ctx), &threshv1.DeleteClusterRequest{ClusterId: clusterID})
					return gone(err)
				}))
			}
			Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the smoke spec created")
		}, NodeTimeout(endBuildBudget+5*time.Minute))
	})

	It("bootstraps an operator token into the deployment's table with threshctl", Label(testsupport.Req(31)), func(ctx SpecContext) {
		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		// Never matched against the bearer itself, so a failure can't
		// print it.
		Expect(strings.HasPrefix(api.bearer, apitoken.Prefix)).To(BeTrue(), "threshctl printed something other than a native API token")
	}, SpecTimeout(2*time.Minute))

	It("calls a unary native procedure with the token, and is refused one without it", Label(testsupport.Req(29), testsupport.Req(31)), func(ctx SpecContext) {
		_, err := api.ops.ListTokens(ctx, &threshv1.ListTokensRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated), "a call without a token")

		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(mine).NotTo(BeNil(), "ListTokens lists the token threshctl issued")
		Expect(mine.GetScope()).To(Equal(threshv1.Scope_SCOPE_OPERATE))
		tokenID = mine.GetTokenId()
	}, SpecTimeout(2*time.Minute))

	It("writes a build, whose jobs the reactor provisions environments for", Label(testsupport.Req(17)), func(ctx SpecContext) {
		cluster, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's smoke spec"}})
		Expect(err).NotTo(HaveOccurred())
		clusterID = cluster.GetCluster().GetClusterId()
		queue, err := api.ops.CreateQueue(api.as(ctx), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: clusterID, Key: smokeQueue, ClusterDefault: true,
			// The deployment's default backend; the specs run the agents.
			Template: &threshv1.EnvironmentTemplate{Image: "synthetic", Arch: "arm64", VcpuMillis: 100, MemoryMib: 64},
		}})
		Expect(err).NotTo(HaveOccurred())
		queueID = queue.GetQueue().GetQueueId()
		created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: run, Name: run, ClusterId: clusterID, Repository: "https://example.invalid/thresh-smoke.git", DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		pipeline = created.GetPipeline().GetSlug()

		submitted, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: pipeline, Message: "the aws suite's smoke spec", PipelineYaml: smokePipeline})
		Expect(err).NotTo(HaveOccurred())
		build = submitted.GetBuild().GetBuildId()

		// Only the reactor provisions: on the stream's record of a
		// reserved environment it publishes the acquisition token, calls
		// the backend and applies the backend's report that the
		// environment launched, which moves it to booting. Nothing else
		// writes booting, and no agent has registered to move it on.
		Eventually(ctx, func(g Gomega) {
			graph, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			for _, label := range []string{normalStep, crashStep} {
				j := byLabel(graph.GetJobs(), label)
				g.Expect(j).NotTo(BeNil(), "the %s step's job", label)
				g.Expect(j.GetState()).To(Equal(threshv1.JobState_JOB_STATE_PROVISIONING), "the %s step's job", label)
				env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: j.GetEnvironmentId()})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(env.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING), "the %s step's environment", label)
				jobs[label] = j
			}
		}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	}, SpecTimeout(5*time.Minute))

	It("registers a synthetic agent against /v3 with its environment's acquisition token, which runs the job and pings", Label(
		testsupport.Req(36),
		testsupport.Op("agent.register"), testsupport.Op("agent.connect"), testsupport.Op("job.acquire"), testsupport.Op("job.start"),
		testsupport.Op("job.finish"), testsupport.Op("dispatch.ping"), testsupport.Op("agent.disconnect"),
	), func(ctx SpecContext) {
		skipUnlessSyntheticAgents(ctx)
		j := jobs[normalStep]
		Expect(j).NotTo(BeNil(), "the reactor provisioned the job's environment")
		agent, seen := newAgent(ctx, run+"-"+normalStep, j)

		result := agent.Run(ctx)
		Expect(result.Code).To(Equal(0), "the agent's exit: %s", result.Reason)
		for _, op := range []string{"agent.register", "agent.connect", "job.acquire", "job.start", "job.finish", "dispatch.ping", "agent.disconnect"} {
			Expect(seen.answered(op)).To(BeTrue(), "the edge answered %s with 2xx", op)
		}

		got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: j.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED))
		Expect(got.GetJob().GetExitStatus()).To(Equal(int32(0)))
		// The ping drains the environment, and the reactor terminates it.
		Eventually(ctx, func(g Gomega) {
			env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: j.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(env.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED))
		}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	}, SpecTimeout(5*time.Minute))

	It("fires the accepted-not-started deadline on a job whose agent stopped once it acquired it", Label(testsupport.Req(21), testsupport.Req(23)), func(ctx SpecContext) {
		skipUnlessSyntheticAgents(ctx)
		j := jobs[crashStep]
		Expect(j).NotTo(BeNil(), "the reactor provisioned the job's environment")
		agent, seen := newAgent(ctx, run+"-"+crashStep, j)

		result := agent.Run(ctx)
		Expect(result.Reason).To(Equal("synthetic crash after acquire"))
		acquired := seen.at("job.acquire")
		Expect(acquired).NotTo(BeZero(), "the edge answered job.acquire with 2xx")
		got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: j.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_ACQUIRED))

		// The job is acquired and its agent is gone: no start, finish or
		// ping will come, and the fake backend reports nothing of its
		// own. Only a deadline ends it: accepted-not-started, due its
		// duration after the acquisition, or heartbeat loss, due its
		// duration after the registration at the earliest. The job stays
		// acquired until the first, which the last poll that saw it so
		// shows, and is seen lost before the second could have fired. The
		// API gives a lost job no finished_at or cause.
		Expect(lostBy).To(BeNumerically("<", heartbeatLoss-poll), "the deadlines leave room to tell them apart")
		registered := seen.at("agent.register")
		var (
			lost          *threshv1.Job
			stillAcquired time.Time
		)
		Eventually(ctx, func(g Gomega) {
			got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: j.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			lost = got.GetJob()
			if lost.GetState() == threshv1.JobState_JOB_STATE_ACQUIRED {
				stillAcquired = time.Now()
			}
			g.Expect(lost.GetState()).To(Equal(threshv1.JobState_JOB_STATE_LOST))
		}).WithTimeout(heartbeatLoss + time.Minute).WithPolling(poll).Should(Succeed())
		lostAt := time.Now()
		GinkgoWriter.Printf("the %s step's job was still acquired %s after its acquisition, and seen lost %s after it, %s after its agent registered\n",
			crashStep, stillAcquired.Sub(acquired).Round(time.Second), lostAt.Sub(acquired).Round(time.Second), lostAt.Sub(registered).Round(time.Second))
		Expect(stillAcquired.Sub(acquired)).To(BeNumerically(">=", acceptedNotStarted-2*poll), "the job stayed acquired until its accepted-not-started deadline was nearly due")
		Expect(lostAt.Sub(registered)).To(BeNumerically("<", lostBy), "the job was lost before its heartbeat-loss deadline could fire")
		Expect(lost.ExitStatus).NotTo(BeNil())
		Expect(lost.GetExitStatus()).To(Equal(int32(-1)), "an abandoned job ends with exit status -1 (R21)")
		Expect(lost.GetStartedAt()).To(BeNil(), "the job never started")

		Eventually(ctx, func(g Gomega) {
			b, err := api.builds.GetBuild(api.as(ctx), &threshv1.GetBuildRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(b.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_FAILED))
		}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	}, SpecTimeout(heartbeatLoss+5*time.Minute))
})

// findToken returns the token whose description is description, or nil.
func findToken(ctx context.Context, api *native, description string) (*threshv1.Token, error) {
	page := ""
	for {
		got, err := api.ops.ListTokens(api.as(ctx), &threshv1.ListTokensRequest{PageToken: page, PageSize: 100})
		if err != nil {
			return nil, err
		}
		for _, t := range got.GetTokens() {
			if t.GetDescription() == description {
				return t, nil
			}
		}
		if page = got.GetNextPageToken(); page == "" {
			return nil, nil
		}
	}
}

// byLabel returns the job of the step labelled label, or nil.
func byLabel(jobs []*threshv1.Job, label string) *threshv1.Job {
	for _, j := range jobs {
		if j.GetLabel() == label {
			return j
		}
	}
	return nil
}

// newAgent returns a synthetic agent for job's environment, with the
// acquisition token the reactor published for it, read as the
// environment reads it, and what it sees.
func newAgent(ctx context.Context, name string, job *threshv1.Job) (*synthetic.Agent, *exchanges) {
	GinkgoHelper()
	// An AWS SDK error is reported by its message alone: Gomega would
	// print the whole value, the signed request among it.
	reader, err := acquisition.OpenReader(ctx)
	if err != nil {
		Fail(err.Error())
	}
	token, err := reader.Resolve(ctx, acquisition.Name(job.GetEnvironmentId()))
	if err != nil {
		Fail(fmt.Sprintf("reading the environment's acquisition token as %s: %v", suite.Profile, err))
	}
	seen := &exchanges{}
	return &synthetic.Agent{
		Endpoint: suite.Endpoint + "/v3",
		Token:    token,
		JobID:    job.GetJobId(),
		Queue:    smokeQueue,
		Name:     name,
		Client:   &http.Client{Timeout: time.Minute},
		Log:      slog.New(slog.NewTextHandler(GinkgoWriter, nil)),
		Observe:  seen.add,
	}, seen
}

// exchanges records when the edge first answered each operation with 2xx.
type exchanges struct {
	mu sync.Mutex
	ok map[string]time.Time
}

func (e *exchanges) add(x synthetic.Exchange) {
	GinkgoWriter.Printf("%s attempt %d: %d %v\n", x.Op, x.Attempt, x.Status, x.Err)
	if x.Status/100 != 2 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ok == nil {
		e.ok = map[string]time.Time{}
	}
	if _, ok := e.ok[x.Op]; !ok {
		e.ok[x.Op] = time.Now()
	}
}

func (e *exchanges) answered(op string) bool { return !e.at(op).IsZero() }

func (e *exchanges) at(op string) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ok[op]
}

// endBuildBudget is how long endBuild waits for a build to end: a job an
// agent holds ends only once its termination grace passes.
var endBuildBudget = config.DefaultDeadlines[state.TerminationGraceTimer] + 2*time.Minute

// endBuild cancels build unless it has ended, and waits until it has.
func endBuild(ctx context.Context, api *native, build string) error {
	b, err := api.builds.GetBuild(api.as(ctx), &threshv1.GetBuildRequest{BuildId: build})
	if err != nil {
		return fmt.Errorf("reading build %s: %w", build, err)
	}
	if !ended(b.GetBuild().GetState()) {
		if _, err := api.builds.CancelBuild(api.as(ctx), &threshv1.CancelBuildRequest{BuildId: build}); err != nil && connect.CodeOf(err) != connect.CodeFailedPrecondition {
			return fmt.Errorf("canceling build %s: %w", build, err)
		}
	}
	return retry(ctx, endBuildBudget, func() error {
		b, err := api.builds.GetBuild(api.as(ctx), &threshv1.GetBuildRequest{BuildId: build})
		switch {
		case err != nil:
			return err
		case !ended(b.GetBuild().GetState()):
			return fmt.Errorf("build %s is still %s", build, b.GetBuild().GetState())
		}
		return nil
	})
}

func ended(s threshv1.BuildState) bool {
	switch s {
	case threshv1.BuildState_BUILD_STATE_PASSED, threshv1.BuildState_BUILD_STATE_FAILED, threshv1.BuildState_BUILD_STATE_CANCELED,
		threshv1.BuildState_BUILD_STATE_SKIPPED, threshv1.BuildState_BUILD_STATE_NOT_RUN:
		return true
	}
	return false
}

// gone is err, or nil when it says the thing to delete doesn't exist.
func gone(err error) error {
	if connect.CodeOf(err) == connect.CodeNotFound {
		return nil
	}
	return err
}

// retry calls f every few seconds until it succeeds, fails for good, or
// budget passes or ctx is done, and returns its last error. A Connect
// error that no retry can change fails for good.
func retry(ctx context.Context, budget time.Duration, f func() error) error {
	deadline := time.Now().Add(budget)
	for {
		err := f()
		if err == nil || permanent(err) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
}

// permanent reports whether err is a Connect error that says the request
// itself is wrong, which sending it again can't change.
func permanent(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied, connect.CodeInvalidArgument:
		return true
	}
	return false
}

// skipUnlessSyntheticAgents skips a spec that runs its own agent for an
// environment unless the deployment's reactor provisions with the fake
// backend. Any other backend boots a real agent for the environment too,
// which takes the job and the acquisition token first.
func skipUnlessSyntheticAgents(ctx context.Context) {
	GinkgoHelper()
	cfg, err := awsconfig.LoadDefaultConfig(ctx)
	Expect(err).NotTo(HaveOccurred())
	fn := deployed("thresh") + "-reactor"
	out, err := lambda.NewFromConfig(cfg).GetFunctionConfiguration(ctx, &lambda.GetFunctionConfigurationInput{FunctionName: aws.String(fn)})
	Expect(err).NotTo(HaveOccurred(), "reading %s's configuration", fn)
	var backend string
	if out.Environment != nil {
		backend = out.Environment.Variables["THRESH_BACKEND"]
	}
	if backend != "fake" {
		Skip(fmt.Sprintf("%s provisions with the %q backend, whose own agents take the environment's job", fn, backend))
	}
}
