package aws_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/adapters/idle"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// Milestone 2's pipelines are test/e2e/testdata/m2's, which the e2e
// suite's m2_test.go runs on a local stack. Those in m2Uploaded are
// submitted through an upload step, as m2_test.go submits them.
const (
	m2Queue = "m2"
	// m2Child is the pipeline trigger.yml triggers, which
	// test/e2e/testdata/config.yaml seeds; this spec creates its own and
	// names it in trigger.yml's place.
	m2Child = "m2-child"
	// m2Wait is how long a scenario waits for its build: its jobs queue
	// behind every other scenario's for the deployment's few
	// environments, and each takes an instance's boot.
	m2Wait = 30 * time.Minute
	// idleMinutesVar names the idle window's length in minutes, 30 when
	// unset.
	idleMinutesVar = "THRESH_AWS_IDLE_MINUTES"
	// scheduleGroupVar names the deployment's Scheduler schedule group,
	// which holds the reconciler's schedule; THRESH_AWS_TABLE when unset.
	scheduleGroupVar = "THRESH_AWS_SCHEDULE_GROUP"
	// settle is how long the idle spec waits after the work drains before
	// its window starts: the longest an SQS-delayed deadline armed before
	// the teardown can still fire, and a margin for the stream records and
	// EC2 events of the teardown itself.
	settle = timers.MaxDelay + 2*time.Minute
)

// controlled are the functions the Milestone 2 run must have invoked, so
// that zero invocations in the idle window means the probe could see them.
var controlled = []string{"edge", "api", "reactor", "scheduler", "timers"}

// m2Files are the scenarios in the order the spec submits them: first
// those whose job runs until the spec acts on it, so they hold the
// deployment's environments for as short a time as they can.
var m2Files = []string{
	"cancel.yml", "lost.yml", "timeout.yml", "retry-255.yml", "block.yml",
	"dag.yml", "parallel.yml", "matrix.yml", "dynamic.yml", "soft-fail.yml", "if.yml", "trigger.yml",
}

var m2Uploaded = map[string]bool{"dag.yml": true, "parallel.yml": true, "matrix.yml": true, "if.yml": true}

// startedLine is the line the jobs that run until the spec acts print
// first.
var startedLine = regexp.MustCompile(`(?m)^started$`)

var _ = Describe("Milestone 2 on AWS", Ordered, ContinueOnFailure, Label(testsupport.AWS, testsupport.Acceptance, "milestone:m2", testsupport.Req(4), testsupport.Req(5)), func() {
	var (
		run      = testkit.RunName("thresh-m2")
		childRun = testkit.RunName("thresh-m2-child")
		arch     = "arm64"
		api      *native
		ec       *ec2.Client
		probe    idle.Probe

		tokenID, clusterID, queueID string
		pipelines                   []string
		// builds are the scenarios' builds by testdata file, and
		// triggered the builds their trigger steps started.
		builds    = map[string]string{}
		triggered []string
		// envs are the environments the builds' jobs were seen with.
		envs []string

		// runStart and runEnd bound the Milestone 2 run: from just before
		// the first submission to when every build has ended and what the
		// run created is gone.
		runStart, runEnd time.Time
		// group is the deployment's Scheduler schedule group.
		group string

		// The teardown's steps, each of which does nothing once it has
		// succeeded, so the idle spec runs them before its window and the
		// cleanups after it find nothing left.
		removeAll, instancesGone, revokeToken func(ctx context.Context) error
	)
	window, windowErr := idleWindow()

	addEnv := func(id string) {
		if id != "" && !slices.Contains(envs, id) {
			envs = append(envs, id)
		}
	}
	build := func(file string) string {
		GinkgoHelper()
		b := builds[file]
		Expect(b).NotTo(BeEmpty(), "%s was submitted", file)
		return b
	}

	BeforeAll(func(ctx SpecContext) {
		if a := os.Getenv(ec2ArchVar); a != "" {
			arch = a
		}
		Expect(unames).To(HaveKey(arch), "%s must be arm64 or amd64", ec2ArchVar)
		if group = os.Getenv(scheduleGroupVar); group == "" {
			group = suite.Table
		}
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		ec = ec2.NewFromConfig(cfg)
		probe, err = idle.Open(ctx)
		Expect(err).NotTo(HaveOccurred())
		api = newNative()

		revokeToken = func(ctx context.Context) error {
			if api.bearer == "" {
				return nil
			}
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				if err != nil {
					return fmt.Errorf("finding the m2 spec's token to revoke it: %w", err)
				}
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				if _, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID}); err != nil {
					return fmt.Errorf("revoking the m2 spec's token: %w", err)
				}
			}
			api.bearer, tokenID = "", ""
			return nil
		}
		instancesGone = func(ctx context.Context) error {
			if len(envs) == 0 {
				return nil
			}
			if err := noInstanceOutlives(ctx, ec, envs); err != nil {
				return err
			}
			envs = nil
			return nil
		}
		removeAll = func(ctx context.Context) error {
			if api.bearer == "" {
				return nil
			}
			var errs []error
			ids := slices.Concat(triggered, slices.Collect(maps.Values(builds)))
			errs = append(errs, endBuilds(ctx, api, ids))
			if queueID != "" {
				// Environments no graph showed, such as one provisioned as a
				// build was canceled; once the builds have ended, no more
				// come.
				live, err := liveEnvironments(ctx, api, queueID)
				errs = append(errs, err)
				for _, e := range live {
					addEnv(e.GetEnvironmentId())
				}
			}
			for _, slug := range pipelines {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeletePipeline(api.as(ctx), &threshv1.DeletePipelineRequest{Slug: slug})
					return gone(err)
				}))
			}
			if queueID != "" {
				// The queue is refused while its environments live, and an
				// EC2 environment takes minutes to end.
				errs = append(errs, retry(ctx, 5*time.Minute, func() error {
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
			if err := errors.Join(errs...); err != nil {
				return fmt.Errorf("removing what the m2 spec created: %w", err)
			}
			builds, triggered, pipelines, queueID, clusterID = map[string]string{}, nil, nil, "", ""
			return nil
		}

		// Cleanups run last first: what the spec created goes, then the
		// check that no instance of its environments outlives it, then the
		// token, which every removal needs.
		DeferCleanup(func(ctx SpecContext) { Expect(revokeToken(ctx)).To(Succeed()) }, NodeTimeout(time.Minute))
		DeferCleanup(func(ctx SpecContext) { Expect(instancesGone(ctx)).To(Succeed()) }, NodeTimeout(6*time.Minute))
		DeferCleanup(func(ctx SpecContext) { Expect(removeAll(ctx)).To(Succeed()) }, NodeTimeout(endBuildBudget+10*time.Minute))
	}, NodeTimeout(2*time.Minute))

	It("submits Milestone 2's pipelines to a queue of EC2 environments, which arms the reconciler while they run", Label(testsupport.Req(17)), func(ctx SpecContext) {
		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(mine).NotTo(BeNil(), "ListTokens lists the token threshctl issued")
		tokenID = mine.GetTokenId()

		cluster, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's Milestone 2 spec"}})
		Expect(err).NotTo(HaveOccurred())
		clusterID = cluster.GetCluster().GetClusterId()
		queue, err := api.ops.CreateQueue(api.as(ctx), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: clusterID, Key: m2Queue, ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Image: "latest", Arch: arch, VcpuMillis: 1000, MemoryMib: 2048, DiskMib: 8192},
		}})
		Expect(err).NotTo(HaveOccurred())
		queueID = queue.GetQueue().GetQueueId()

		seeded, err := config.Load(filepath.Join(suite.Root, "test", "e2e", "testdata", "config.yaml"))
		Expect(err).NotTo(HaveOccurred())
		var childSteps string
		for _, p := range seeded.Pipelines {
			if p.Slug == m2Child {
				childSteps = p.Steps
			}
		}
		Expect(childSteps).NotTo(BeEmpty(), "test/e2e/testdata/config.yaml seeds %s's steps", m2Child)
		for _, p := range []*threshv1.Pipeline{
			{Slug: run, Name: run, ClusterId: clusterID, Repository: ec2Repository, DefaultBranch: "main"},
			{Slug: childRun, Name: childRun, ClusterId: clusterID, Repository: ec2Repository, DefaultBranch: "main", Steps: childSteps},
		} {
			created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: p})
			Expect(err).NotTo(HaveOccurred())
			pipelines = append(pipelines, created.GetPipeline().GetSlug())
		}

		runStart = time.Now()
		for _, file := range m2Files {
			data, err := os.ReadFile(filepath.Join(suite.Root, "test", "e2e", "testdata", "m2", file))
			Expect(err).NotTo(HaveOccurred())
			yaml := string(data)
			if file == "trigger.yml" {
				Expect(yaml).To(ContainSubstring("trigger: " + m2Child))
				yaml = strings.ReplaceAll(yaml, "trigger: "+m2Child, "trigger: "+childRun)
			}
			if m2Uploaded[file] {
				yaml = testsupport.Uploaded(yaml)
			}
			got, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: run, Branch: "main", Message: "acceptance_test.go: " + file, PipelineYaml: yaml})
			Expect(err).NotTo(HaveOccurred(), file)
			builds[file] = got.GetBuild().GetBuildId()
		}

		// ADR 0003: the reconciler's schedule exists while there is work.
		Eventually(ctx, func(ctx context.Context) (bool, error) { return probe.ReconcilerScheduled(ctx, group) }).
			WithTimeout(3*time.Minute).WithPolling(5*time.Second).Should(BeTrue(), "the reconciler's schedule in group %s while builds run", group)
	}, SpecTimeout(5*time.Minute))

	It("cancels a running job by canceling its build, and terminates its environment", Label(testsupport.Req(22)), func(ctx SpecContext) {
		b := build("cancel.yml")
		job := awaitJob(ctx, api, b, "long", threshv1.JobState_JOB_STATE_RUNNING, m2Wait)
		addEnv(job.GetEnvironmentId())
		awaitStarted(ctx, api, job.GetJobId())
		_, err := api.builds.CancelBuild(api.as(ctx), &threshv1.CancelBuildRequest{BuildId: b})
		Expect(err).NotTo(HaveOccurred())
		awaitJob(ctx, api, b, "long", threshv1.JobState_JOB_STATE_CANCELED, 5*time.Minute)
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_CANCELED, 2*time.Minute)
		Expect(jobOutput(ctx, api, job.GetJobId())).To(MatchRegexp(startedLine.String()))
		awaitTerminated(ctx, api, job.GetEnvironmentId())
	}, SpecTimeout(m2Wait+15*time.Minute))

	It("ends a job whose instance is terminated with exit -1, and retries it once by an exit_status -1 rule", Label(testsupport.Req(21)), func(ctx SpecContext) {
		b := build("lost.yml")
		job := awaitJob(ctx, api, b, "doomed", threshv1.JobState_JOB_STATE_RUNNING, m2Wait)
		addEnv(job.GetEnvironmentId())
		awaitStarted(ctx, api, job.GetJobId())
		var running []string
		for _, i := range instancesOf(ctx, ec, job.GetEnvironmentId()) {
			if i.State != nil && i.State.Name == ec2types.InstanceStateNameRunning {
				running = append(running, aws.ToString(i.InstanceId))
			}
		}
		Expect(running).To(HaveLen(1), "the job's environment's running instance")
		_, err := ec.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: running})
		Expect(err).NotTo(HaveOccurred())

		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
		js := attempts(ctx, api, b, "doomed")
		Expect(js).To(HaveLen(2))
		for _, j := range js {
			addEnv(j.GetEnvironmentId())
		}
		Expect(js[0].GetJobId()).To(Equal(job.GetJobId()))
		// Terminating an instance shuts its OS down, which stops the agent
		// with SIGTERM: the agent finishes the job with exit -1 itself, and
		// a deadline loses it with exit -1 only when the agent can't
		// report. Either is R21's abandoned job.
		Expect(js[0].GetState()).To(BeElementOf(threshv1.JobState_JOB_STATE_LOST, threshv1.JobState_JOB_STATE_FINISHED))
		Expect(js[0].ExitStatus).NotTo(BeNil())
		Expect(js[0].GetExitStatus()).To(BeEquivalentTo(-1))
		passedWith(js[1])
		Expect(js[1].GetRetryOf()).To(Equal(js[0].GetJobId()))
		Expect(js[1].GetEnvironmentId()).NotTo(Or(BeEmpty(), Equal(js[0].GetEnvironmentId())))
		expectLines(jobOutput(ctx, api, js[1].GetJobId()), "retried")
	}, SpecTimeout(2*m2Wait+5*time.Minute))

	It("times out a job that outlives timeout_in_minutes, and terminates its environment", Label(testsupport.Req(2), testsupport.Req(23)), func(ctx SpecContext) {
		// The job times out on its own, so it may have before this spec
		// runs: its own timestamps show when.
		b := build("timeout.yml")
		job := awaitJob(ctx, api, b, "slow", threshv1.JobState_JOB_STATE_TIMED_OUT, m2Wait+5*time.Minute)
		addEnv(job.GetEnvironmentId())
		Expect(job.GetStartedAt().IsValid()).To(BeTrue(), "the timed-out job's started_at")
		Expect(job.GetFinishedAt().IsValid()).To(BeTrue(), "the timed-out job's finished_at")
		// A real minute here, and Scheduler fires within the minute after
		// the deadline (docs/adr/0003-events-and-deadlines.md, "Timers"),
		// then the agent stops the command.
		ran := job.GetFinishedAt().AsTime().Sub(job.GetStartedAt().AsTime())
		AddReportEntry("the timed-out job ran", ran.String())
		Expect(ran).To(BeNumerically(">=", time.Minute), "the job ran its one-minute timeout")
		Expect(ran).To(BeNumerically("<", 3*time.Minute), "the timeout fired within a minute of its deadline, and the agent stopped the job")
		Expect(jobOutput(ctx, api, job.GetJobId())).To(MatchRegexp(startedLine.String()))
		awaitTerminated(ctx, api, job.GetEnvironmentId())
	}, SpecTimeout(m2Wait+15*time.Minute))

	It("retries an exit 255 once, in a second environment of its own", Label(testsupport.Req(1)), func(ctx SpecContext) {
		b := build("retry-255.yml")
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_FAILED, m2Wait)
		js := attempts(ctx, api, b, "agent-error")
		Expect(js).To(HaveLen(2))
		for _, j := range js {
			addEnv(j.GetEnvironmentId())
			Expect(j.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED))
			Expect(j.GetExitStatus()).To(BeEquivalentTo(255))
		}
		Expect(js[1].GetRetryOf()).To(Equal(js[0].GetJobId()))
		Expect(js[0].GetEnvironmentId()).NotTo(BeEmpty())
		Expect(js[1].GetEnvironmentId()).NotTo(Or(BeEmpty(), Equal(js[0].GetEnvironmentId())))
		Expect(instancesOf(ctx, ec, js[0].GetEnvironmentId())).To(HaveLen(1), "one instance for the first attempt")
		Expect(instancesOf(ctx, ec, js[1].GetEnvironmentId())).To(HaveLen(1), "one instance for the retry")
	}, SpecTimeout(m2Wait+5*time.Minute))

	It("holds the steps after a block step until UnblockJob releases it", Label(testsupport.Req(30)), func(ctx SpecContext) {
		b := build("block.yml")
		block := awaitJob(ctx, api, b, "Approve", threshv1.JobState_JOB_STATE_BLOCKED, m2Wait)
		jobs, _ := graphOf(ctx, api, b)
		Expect(one(jobs, "released").GetState()).To(BeElementOf(threshv1.JobState_JOB_STATE_PENDING, threshv1.JobState_JOB_STATE_WAITING), "the step after the block waits for it")
		_, err := api.builds.UnblockJob(api.as(ctx), &threshv1.UnblockJobRequest{JobId: block.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
		jobs, _ = graphOf(ctx, api, b)
		addEnvs(jobs, addEnv)
		Expect(one(jobs, "Approve").GetState()).To(Equal(threshv1.JobState_JOB_STATE_UNBLOCKED))
		for label, line := range map[string]string{"before": "before", "released": "released"} {
			j := one(jobs, label)
			passedWith(j)
			expectLines(jobOutput(ctx, api, j.GetJobId()), line)
		}
	}, SpecTimeout(m2Wait+5*time.Minute))

	It("runs a step after its depends_on, and the step after a continue_on_failure wait once a step before it failed",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			b := build("dag.yml")
			awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_FAILED, m2Wait)
			jobs, edges := graphOf(ctx, api, b)
			addEnvs(jobs, addEnv)
			for label, line := range map[string]string{"build": "built", "dep": "after-build", "after": "ran-after-failure"} {
				j := one(jobs, label)
				passedWith(j)
				expectLines(jobOutput(ctx, api, j.GetJobId()), line)
			}
			broken := one(jobs, "broken")
			Expect(broken.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED))
			Expect(broken.GetExitStatus()).To(BeEquivalentTo(2))
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", one(jobs, "build").GetJobId()), HaveField("ToJobId", one(jobs, "dep").GetJobId()))), "dep depends on build")
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", broken.GetJobId()), HaveField("ToJobId", one(jobs, "after").GetJobId()))), "after waits for broken, through the wait")
		}, SpecTimeout(m2Wait+5*time.Minute))

	It("runs a step of parallelism 3 as three jobs, each with its own index",
		Label(testsupport.Req(1), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			b := build("parallel.yml")
			awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
			jobs, _ := graphOf(ctx, api, b)
			addEnvs(jobs, addEnv)
			shards := commands(jobs)
			Expect(shards).To(HaveLen(3))
			var indexes []string
			for _, j := range shards {
				passedWith(j)
				log := jobOutput(ctx, api, j.GetJobId())
				expectLines(log, "BUILDKITE_PARALLEL_JOB_COUNT=3")
				for _, i := range []string{"0", "1", "2"} {
					if regexp.MustCompile(`(?m)^BUILDKITE_PARALLEL_JOB=` + i + `$`).MatchString(log) {
						indexes = append(indexes, i)
					}
				}
			}
			Expect(indexes).To(ConsistOf("0", "1", "2"))
		}, SpecTimeout(m2Wait+5*time.Minute))

	It("runs a 2x2 matrix with one combination skipped as three jobs",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			b := build("matrix.yml")
			awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
			jobs, _ := graphOf(ctx, api, b)
			addEnvs(jobs, addEnv)
			combinations := commands(jobs)
			Expect(combinations).To(HaveLen(3))
			for _, j := range combinations {
				passedWith(j)
				expectLines(jobOutput(ctx, api, j.GetJobId()), "combination")
			}
		}, SpecTimeout(m2Wait+5*time.Minute))

	It("inserts the steps a job uploads after it, before the wait that holds the last step",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			b := build("dynamic.yml")
			awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
			jobs, edges := graphOf(ctx, api, b)
			addEnvs(jobs, addEnv)
			inserted, last := one(jobs, "inserted"), one(jobs, "last")
			passedWith(one(jobs, "generate"))
			passedWith(inserted)
			passedWith(last)
			expectLines(jobOutput(ctx, api, inserted.GetJobId()), "inserted")
			expectLines(jobOutput(ctx, api, last.GetJobId()), "last")
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", inserted.GetJobId()), HaveField("ToJobId", last.GetJobId()))), "the last step waits for the inserted one")
		}, SpecTimeout(m2Wait+5*time.Minute))

	It("passes a build whose only failure is soft", Label(testsupport.Req(7)), func(ctx SpecContext) {
		b := build("soft-fail.yml")
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
		jobs, _ := graphOf(ctx, api, b)
		addEnvs(jobs, addEnv)
		Expect(one(jobs, "soft").GetExitStatus()).To(BeEquivalentTo(4))
		hard := one(jobs, "hard")
		passedWith(hard)
		expectLines(jobOutput(ctx, api, hard.GetJobId()), "fine")
	}, SpecTimeout(m2Wait+5*time.Minute))

	It("adds no job for a step whose if is false", Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
		b := build("if.yml")
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
		jobs, _ := graphOf(ctx, api, b)
		addEnvs(jobs, addEnv)
		always := one(jobs, "always")
		passedWith(always)
		expectLines(jobOutput(ctx, api, always.GetJobId()), "always")
		Expect(labelled(jobs, "never")).To(BeEmpty())
	}, SpecTimeout(m2Wait+5*time.Minute))

	It("passes a synchronous trigger step when the child build passes, whose jobs name the parent build", Label(testsupport.Req(7)), func(ctx SpecContext) {
		b := build("trigger.yml")
		awaitBuild(ctx, api, b, threshv1.BuildState_BUILD_STATE_PASSED, m2Wait)
		jobs, _ := graphOf(ctx, api, b)
		trigger := one(jobs, "trigger")
		Expect(trigger.GetType()).To(Equal(threshv1.JobType_JOB_TYPE_TRIGGER))
		Expect(trigger.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED))
		child := trigger.GetTriggeredBuildId()
		Expect(child).NotTo(BeEmpty())
		triggered = append(triggered, child)
		awaitBuild(ctx, api, child, threshv1.BuildState_BUILD_STATE_PASSED, 5*time.Minute)
		childJobs, _ := graphOf(ctx, api, child)
		addEnvs(childJobs, addEnv)
		j := one(childJobs, "child")
		passedWith(j)
		expectLines(jobOutput(ctx, api, j.GetJobId()), "BUILDKITE_TRIGGERED_FROM_BUILD_ID="+b)
	}, SpecTimeout(m2Wait+10*time.Minute))

	It("ends every job of the run, each attempt on an environment of its own, and terminates every environment, by the native API and by EC2", Label(testsupport.Req(1), testsupport.Req(5)), func(ctx SpecContext) {
		// m2_test.go's invariants, as far as the native API and EC2 show
		// them: every job of the builds and of the builds their triggers
		// started has ended, each command job attempt ran on one
		// environment of its own, which names it, and on one instance; and
		// the capacity counters match their items, by threshctl's audit.
		var commandJobs []*threshv1.Job
		for _, b := range slices.Concat(slices.Collect(maps.Values(builds)), triggered) {
			jobs, _ := graphOf(ctx, api, b)
			addEnvs(jobs, addEnv)
			for _, j := range jobs {
				Expect(state.Job.Terminal(domainState(j.GetState()))).To(BeTrue(), "job %s (%s) of build %s is %s", j.GetJobId(), j.GetLabel(), b, j.GetState())
				if j.GetTriggeredBuildId() != "" && !slices.Contains(triggered, j.GetTriggeredBuildId()) {
					triggered = append(triggered, j.GetTriggeredBuildId())
				}
				if j.GetType() == threshv1.JobType_JOB_TYPE_COMMAND {
					commandJobs = append(commandJobs, j)
				}
			}
		}
		owners := map[string]string{}
		for _, j := range commandJobs {
			env := j.GetEnvironmentId()
			Expect(env).NotTo(BeEmpty(), "job %s (%s) has an environment", j.GetJobId(), j.GetLabel())
			Expect(owners).NotTo(HaveKey(env), "environment %s holds job %s and job %s", env, owners[env], j.GetJobId())
			owners[env] = j.GetJobId()
			e, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: env})
			Expect(err).NotTo(HaveOccurred())
			Expect(e.GetEnvironment().GetJobId()).To(Equal(j.GetJobId()), "the job environment %s names", env)
			Expect(instancesOf(ctx, ec, env)).To(HaveLen(1), "the instances of environment %s, job %s's", env, j.GetJobId())
		}
		Expect(envs).NotTo(BeEmpty(), "the run's environments")
		Expect(queueID).NotTo(BeEmpty(), "the run's queue")
		Eventually(ctx, func(g Gomega) {
			live, err := liveEnvironments(ctx, api, queueID)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(live).To(BeEmpty(), "the queue's live environments")
		}).WithTimeout(10 * time.Minute).WithPolling(10 * time.Second).Should(Succeed())
		for _, id := range envs {
			awaitTerminated(ctx, api, id)
		}
		GinkgoWriter.Printf("the run's %d environments have terminated\n", len(envs))
		Expect(noInstanceOutlives(ctx, ec, envs)).To(Succeed())
		Eventually(ctx, func(g Gomega) {
			c, err := capacityAudit(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(c.Drift).To(BeEmpty(), "capacity counters that drifted from their items")
			g.Expect(c.ShareDrift).To(BeEmpty(), "share counters that drifted from their items")
		}).WithTimeout(3 * time.Minute).WithPolling(10 * time.Second).Should(Succeed())
	}, SpecTimeout(20*time.Minute))

	It("stays idle once the work drains: no function is invoked, no instance of the deployment runs, and the reconciler's schedule doesn't exist, through the idle window",
		Label(testsupport.Idle, testsupport.Req(17)), func(ctx SpecContext) {
			Expect(windowErr).NotTo(HaveOccurred())
			Expect(runStart).NotTo(BeZero(), "the Milestone 2 run, whose invocations show the probe sees the functions: run this spec with the others labelled aws && acceptance")
			// Everything the spec created goes first, since every call to
			// the native API invokes a function.
			Expect(removeAll(ctx)).To(Succeed())
			Expect(instancesGone(ctx)).To(Succeed())
			Expect(revokeToken(ctx)).To(Succeed())
			runEnd = time.Now()

			quiet := func(g Gomega) {
				running, err := deploymentInstances(ctx, ec, suite.Table)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(running).To(BeEmpty(), "instances tagged %s=%s", fleet.TagDeployment, suite.Table)
				scheduled, err := probe.ReconcilerScheduled(ctx, group)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(scheduled).To(BeFalse(), "the reconciler's schedule in group %s", group)
			}
			Eventually(ctx, quiet).WithTimeout(15 * time.Minute).WithPolling(30 * time.Second).Should(Succeed())
			GinkgoWriter.Printf("drained at %s; settling for %s\n", time.Now().UTC().Format(time.RFC3339), settle)
			pause(ctx, settle, "the settle before the idle window")

			// Whole minutes, as CloudWatch's one-minute periods are, so the
			// count covers the window and nothing outside it.
			start := time.Now().UTC().Truncate(time.Minute).Add(time.Minute)
			end := start.Add(window)
			pause(ctx, time.Until(start), "the wait for the idle window's first minute")
			GinkgoWriter.Printf("idle window of %s from %s\n", window, start.Format(time.RFC3339))
			for time.Now().Before(end) {
				pause(ctx, min(time.Minute, time.Until(end)), "the idle window")
				quiet(Default)
			}
			GinkgoWriter.Printf("idle window of %s from %s to %s\n", window, start.Format(time.RFC3339), end.Format(time.RFC3339))

			// Lambda publishes a minute's metrics a few minutes after it.
			pause(ctx, metricsDelay, "the wait for the window's metrics")
			var functions []string
			for _, f := range defs.Functions {
				functions = append(functions, suite.Table+"-"+f.Name)
			}

			// The control: the run invoked the functions, and the probe sees
			// it, so a zero below isn't a name, Region or metric it can't see.
			ran, err := probe.Invocations(ctx, functions, runStart.UTC().Truncate(time.Minute), runEnd.UTC().Truncate(time.Minute).Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			for _, fn := range functions {
				AddReportEntry("invocations of "+fn+" in the Milestone 2 run", ran[fn])
			}
			for _, name := range controlled {
				Expect(ran[suite.Table+"-"+name]).To(BeNumerically(">", 0), "invocations of %s-%s in the Milestone 2 run, from %s to %s", suite.Table, name, runStart.UTC().Format(time.RFC3339), runEnd.UTC().Format(time.RFC3339))
			}

			// The deployment's own writes and EC2 events: the run shows the
			// probe sees both.
			table, ec2Events := []string{suite.Table}, []string{deployed(defs.EC2Events.Name)}
			wrote, err := probe.Writes(ctx, table, runStart.UTC().Truncate(time.Minute), runEnd.UTC().Truncate(time.Minute).Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			Expect(wrote[suite.Table]).To(BeNumerically(">", 0), "write units %s consumed in the Milestone 2 run", suite.Table)
			heard, err := probe.Received(ctx, ec2Events, runStart.UTC().Truncate(time.Minute), runEnd.UTC().Truncate(time.Minute).Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			Expect(heard[ec2Events[0]]).To(BeNumerically(">", 0), "messages %s received in the Milestone 2 run", ec2Events[0])

			counts, err := probe.Invocations(ctx, functions, start, end)
			Expect(err).NotTo(HaveOccurred())
			for _, fn := range functions {
				AddReportEntry("invocations of "+fn+" in the idle window", counts[fn])
			}
			writes, err := probe.Writes(ctx, table, start, end)
			Expect(err).NotTo(HaveOccurred())
			// A message received in the minute before the window may invoke
			// the reactor in its first minute.
			received, err := probe.Received(ctx, ec2Events, start.Add(-time.Minute), end)
			Expect(err).NotTo(HaveOccurred())
			AddReportEntry("write units of "+suite.Table+" in the idle window", writes[suite.Table])
			AddReportEntry("messages "+ec2Events[0]+" received in the idle window", received[ec2Events[0]])

			// Nothing wrote to the table, so no stream record and no event
			// of a pipeline reached the reactor: TTL deletions consume no
			// write capacity, but the reactor's filter passes no removal
			// (defs.ReactorStream), so a deployment without that filter
			// fails here when TTL runs in the window. Each deployment's EC2 rule
			// matches every instance of the account, whose state-change
			// events carry no tags (docs/deployment.md), so another
			// deployment's instances reach this reactor through its EC2
			// events queue; no instance of this deployment ran in the
			// window, so each of its invocations was one of those, and the
			// reactor did no work of the deployment's.
			reactor := suite.Table + "-reactor"
			Expect(writes[suite.Table]).To(BeZero(), "write units %s consumed through the idle window", suite.Table)
			Expect(counts[reactor]).To(BeNumerically("<=", received[ec2Events[0]]), "the reactor's invocations through the idle window, at most one for each message %s received", ec2Events[0])
			delete(counts, reactor)
			Expect(counts).To(HaveEach(BeZero()), "every other function's invocations through the idle window")
		}, SpecTimeout(15*time.Minute+settle+time.Minute+window+metricsDelay+20*time.Minute))
})

// domainState is the job state machine's name for s: JOB_STATE_TIMED_OUT
// is timed_out.
func domainState(s threshv1.JobState) state.JobState {
	return state.JobState(strings.ToLower(strings.TrimPrefix(s.String(), "JOB_STATE_")))
}

// pause waits d, failing the spec with what if ctx ends first.
func pause(ctx context.Context, d time.Duration, what string) {
	GinkgoHelper()
	select {
	case <-ctx.Done():
		Fail(what + " was cut short: " + ctx.Err().Error())
	case <-time.After(d):
	}
}

// capacityAudit runs threshctl capacity -audit against the deployment's
// table and returns what it printed. A drifted audit is a result, not an
// error.
func capacityAudit(ctx context.Context) (capacityCounts, error) {
	cmd := exec.CommandContext(ctx, filepath.Join(suite.Bin, "threshctl"), "-aws", "capacity", "-audit", "-table", suite.Table)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Stdout, cmd.Stderr = suite.Root, &stdout, &stderr
	err := cmd.Run()
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) && exit.ExitCode() == 1 && stdout.Len() > 0 {
		err = nil
	}
	if err != nil {
		return capacityCounts{}, fmt.Errorf("threshctl -aws capacity -audit: %w: %s", err, stderr.String())
	}
	var c capacityCounts
	return c, json.Unmarshal(stdout.Bytes(), &c)
}

// capacityCounts is what threshctl capacity -audit prints, as far as the
// spec reads it.
type capacityCounts struct {
	Drift      []string `json:"drift"`
	ShareDrift []string `json:"share_drift"`
}

// idleWindow is how long the idle spec watches: THRESH_AWS_IDLE_MINUTES,
// 30 when unset.
func idleWindow() (time.Duration, error) {
	v := os.Getenv(idleMinutesVar)
	if v == "" {
		return 30 * time.Minute, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 30 * time.Minute, fmt.Errorf("%s must be a positive number of minutes, not %q", idleMinutesVar, v)
	}
	return time.Duration(n) * time.Minute, nil
}

// endBuilds ends every build of ids at once, as endBuild ends one.
func endBuilds(ctx context.Context, api *native, ids []string) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, id := range ids {
		wg.Go(func() {
			err := endBuild(ctx, api, id)
			mu.Lock()
			defer mu.Unlock()
			errs = append(errs, err)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// liveEnvironments lists queue's environments that haven't ended.
func liveEnvironments(ctx context.Context, api *native, queue string) ([]*threshv1.Environment, error) {
	var (
		out  []*threshv1.Environment
		page string
	)
	for {
		got, err := api.ops.ListEnvironments(api.as(ctx), &threshv1.ListEnvironmentsRequest{QueueId: queue, Live: true, PageSize: 100, PageToken: page})
		if err != nil {
			return out, err
		}
		out = append(out, got.GetEnvironments()...)
		if page = got.GetNextPageToken(); page == "" {
			return out, nil
		}
	}
}

// graphOf returns build's jobs, the latest attempt of each step's, and
// its edges.
func graphOf(ctx context.Context, api *native, build string) ([]*threshv1.Job, []*threshv1.JobEdge) {
	GinkgoHelper()
	got, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
	Expect(err).NotTo(HaveOccurred())
	return got.GetJobs(), got.GetEdges()
}

// addEnvs passes each job's environment to add.
func addEnvs(jobs []*threshv1.Job, add func(string)) {
	for _, j := range jobs {
		add(j.GetEnvironmentId())
	}
}

// labelled returns the jobs labelled label.
func labelled(jobs []*threshv1.Job, label string) []*threshv1.Job {
	var out []*threshv1.Job
	for _, j := range jobs {
		if j.GetLabel() == label {
			out = append(out, j)
		}
	}
	return out
}

// one returns the only job labelled label.
func one(jobs []*threshv1.Job, label string) *threshv1.Job {
	GinkgoHelper()
	js := labelled(jobs, label)
	Expect(js).To(HaveLen(1), "jobs labelled %q", label)
	return js[0]
}

// commands returns the command jobs but the upload step's.
func commands(jobs []*threshv1.Job) []*threshv1.Job {
	var out []*threshv1.Job
	for _, j := range jobs {
		if j.GetType() == threshv1.JobType_JOB_TYPE_COMMAND && j.GetLabel() != "upload" {
			out = append(out, j)
		}
	}
	return out
}

// attempts returns every attempt of the step labelled label, oldest
// first. GetBuildGraph holds only each step's latest attempt, so this
// lists all of the build's jobs.
func attempts(ctx context.Context, api *native, build, label string) []*threshv1.Job {
	GinkgoHelper()
	var all []*threshv1.Job
	token := ""
	for {
		got, err := api.jobs.ListJobs(api.as(ctx), &threshv1.ListJobsRequest{BuildId: build, PageSize: 100, PageToken: token})
		Expect(err).NotTo(HaveOccurred(), "listing build %s's jobs", build)
		all = append(all, got.GetJobs()...)
		if token = got.GetNextPageToken(); token == "" {
			break
		}
	}
	js := labelled(all, label)
	slices.SortFunc(js, func(a, b *threshv1.Job) int { return int(a.GetAttempt() - b.GetAttempt()) })
	return js
}

// passedWith expects j finished with exit status 0.
func passedWith(j *threshv1.Job) {
	GinkgoHelper()
	Expect(j.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED), j.GetLabel())
	Expect(j.ExitStatus).NotTo(BeNil(), j.GetLabel())
	Expect(j.GetExitStatus()).To(BeZero(), j.GetLabel())
}

// awaitBuild waits up to timeout for build to reach want, and stops at
// once if it ends otherwise.
func awaitBuild(ctx SpecContext, api *native, build string, want threshv1.BuildState, timeout time.Duration) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		got, err := api.builds.GetBuild(api.as(ctx), &threshv1.GetBuildRequest{BuildId: build})
		g.Expect(err).NotTo(HaveOccurred())
		state := got.GetBuild().GetState()
		if state != want && ended(state) {
			StopTrying(fmt.Sprintf("build %s ended %s, not %s", build, state, want)).Now()
		}
		g.Expect(state).To(Equal(want))
	}).WithTimeout(timeout).WithPolling(5 * time.Second).Should(Succeed())
}

// awaitJob waits up to timeout for the latest attempt of the step
// labelled label to reach want, and returns it; it stops at once if the
// attempt ends otherwise.
func awaitJob(ctx SpecContext, api *native, build, label string, want threshv1.JobState, timeout time.Duration) *threshv1.Job {
	GinkgoHelper()
	var job *threshv1.Job
	Eventually(ctx, func(g Gomega) {
		got, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
		g.Expect(err).NotTo(HaveOccurred())
		job = nil
		for _, j := range labelled(got.GetJobs(), label) {
			if job == nil || j.GetAttempt() > job.GetAttempt() {
				job = j
			}
		}
		g.Expect(job).NotTo(BeNil(), "a job labelled %q", label)
		if job.GetState() != want && jobEnded(job.GetState()) {
			StopTrying(fmt.Sprintf("the job labelled %q ended %s, not %s", label, job.GetState(), want)).Now()
		}
		g.Expect(job.GetState()).To(Equal(want), "the job labelled %q", label)
	}).WithTimeout(timeout).WithPolling(2 * time.Second).Should(Succeed())
	return job
}

// awaitStarted waits until the job's log so far holds the line started.
func awaitStarted(ctx SpecContext, api *native, job string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		l, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: job})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(agentFraming.ReplaceAllString(string(l.GetContent()), "")).To(MatchRegexp(startedLine.String()))
	}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
}

// awaitTerminated waits until environment env has terminated.
func awaitTerminated(ctx SpecContext, api *native, env string) {
	GinkgoHelper()
	Expect(env).NotTo(BeEmpty(), "an environment")
	Eventually(ctx, func(g Gomega) {
		e, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: env})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(e.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED), "environment %s", env)
	}).WithTimeout(5 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

// jobOutput reads the job's whole log once it is complete, page by page,
// and returns it without the agent's framing.
func jobOutput(ctx SpecContext, api *native, job string) string {
	GinkgoHelper()
	var log []byte
	Eventually(ctx, func(g Gomega) {
		log = nil
		var offset int64
		for {
			l, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: job, Offset: offset})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(l.GetGaps()).To(BeEmpty(), "ranges of job %s's log no chunk covers", job)
			log = append(log, l.GetContent()...)
			if l.GetComplete() {
				return
			}
			g.Expect(l.GetNextOffset()).To(BeNumerically(">", offset), "job %s's log is complete", job)
			offset = l.GetNextOffset()
		}
	}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	return agentFraming.ReplaceAllString(string(log), "")
}

// expectLines expects log to hold lines, one after another, each a whole
// line, byte for byte.
func expectLines(log string, lines ...string) {
	GinkgoHelper()
	want := "\n" + strings.Join(lines, "\n") + "\n"
	Expect(strings.Contains(log, want)).To(BeTrue(), "the log holds the lines %q:\n%s", lines, log)
}

// instancesOf returns every instance of the deployment, in any state,
// tagged with environment env.
func instancesOf(ctx context.Context, ec *ec2.Client, env string) []ec2types.Instance {
	GinkgoHelper()
	Expect(env).NotTo(BeEmpty(), "an environment to find the instances of")
	var out []ec2types.Instance
	pages := ec2.NewDescribeInstancesPaginator(ec, &ec2.DescribeInstancesInput{Filters: []ec2types.Filter{
		{Name: aws.String("tag:" + fleet.TagDeployment), Values: []string{suite.Table}},
		{Name: aws.String("tag:" + fleet.TagEnvID), Values: []string{env}},
	}})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			// An AWS SDK error is reported by its message alone.
			Fail(fmt.Sprintf("the instances of environment %s: %v", env, err))
		}
		for _, r := range page.Reservations {
			out = append(out, r.Instances...)
		}
	}
	return out
}

// deploymentInstances returns the IDs of the instances tagged with
// deployment that haven't stopped or terminated.
func deploymentInstances(ctx context.Context, ec *ec2.Client, deployment string) ([]string, error) {
	var out []string
	pages := ec2.NewDescribeInstancesPaginator(ec, &ec2.DescribeInstancesInput{Filters: []ec2types.Filter{
		{Name: aws.String("tag:" + fleet.TagDeployment), Values: []string{deployment}},
		{Name: aws.String("instance-state-name"), Values: []string{"pending", "running", "shutting-down", "stopping"}},
	}})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("the instances of deployment %s: %w", deployment, err)
		}
		for _, r := range page.Reservations {
			for _, i := range r.Instances {
				out = append(out, aws.ToString(i.InstanceId))
			}
		}
	}
	return out, nil
}

// metricsDelay is how long the idle spec waits after its window before it
// reads the window's invocations, which Lambda publishes to CloudWatch
// some minutes late.
const metricsDelay = 5 * time.Minute
