package aws_test

import (
	"context"
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The EC2 spec's job: one command on a real environment, whose log shows
// it ran on the queue's architecture.
const (
	ec2Queue  = "ec2"
	ec2Step   = "hello"
	ec2Marker = "hello from a thresh ec2 environment"
	// ec2Command prints the marker from two words that echo joins, so
	// the agent's echo of the command, which the log shows too, doesn't
	// match it.
	ec2Command = "echo 'hello from a' 'thresh ec2 environment' && uname -m"
	// ec2Repository is the public repository on GitHub the agent checks
	// out before it runs the command.
	ec2Repository = "https://github.com/steading-ai/workshop.git"
	// ec2ArchVar names the queue's arch, arm64 when unset.
	ec2ArchVar = "THRESH_AWS_EC2_ARCH"
)

// limitsScript prints the limits the job meets, after the command.
//
//go:embed testdata/limits.sh
var limitsScript string

// ec2DiskMiB is the disk the spec's queue gives each environment.
const ec2DiskMiB = 8192

// limitsLine is one line of the probe's: what it measured, then numbers.
var limitsLine = regexp.MustCompile(`(?m)^limits: (\w+)((?: \d+)+)$`)

// ec2Pipeline is the build the EC2 spec submits: the command, then the
// limits probe. The probe is base64, so its quotes and newlines need no
// escaping in the YAML.
func ec2Pipeline() string {
	run := ec2Command + " && echo " + base64.StdEncoding.EncodeToString([]byte(limitsScript)) + " | base64 -d > limits.sh && bash limits.sh"
	return "steps:\n  - label: " + ec2Step + "\n    command: \"" + run + "\"\n"
}

// agentFraming is what the agent adds to its log's lines: a timestamp
// before each (docs/specs/008-job-logs.md) and a carriage return.
var agentFraming = regexp.MustCompile("\x1b_bk;t=[0-9]+\x07|\r")

// unames is what uname -m prints on each queue arch.
var unames = map[string]string{"arm64": "aarch64", "amd64": "x86_64"}

// jobEnded reports whether a job is in a state it won't leave. A lost job is
// among them: its retry is another job, and this spec wants the first
// attempt to work.
func jobEnded(s threshv1.JobState) bool {
	switch s {
	case threshv1.JobState_JOB_STATE_FINISHED, threshv1.JobState_JOB_STATE_CANCELED, threshv1.JobState_JOB_STATE_TIMED_OUT,
		threshv1.JobState_JOB_STATE_LOST, threshv1.JobState_JOB_STATE_EXPIRED, threshv1.JobState_JOB_STATE_SKIPPED,
		threshv1.JobState_JOB_STATE_BROKEN:
		return true
	}
	return false
}

var _ = Describe("A job on an EC2 environment", Ordered, Label(testsupport.AWS, testsupport.EC2, testsupport.Req(4), testsupport.Req(5)), func() {
	var (
		run  = testkit.RunName("thresh-ec2")
		arch = "arm64"
		api  *native
		ec   *ec2.Client

		tokenID, clusterID, queueID, pipeline, build string
		job                                          *threshv1.Job
		// log is the job's log, without the agent's framing.
		log string
		// envs are the environments the build's jobs were seen with.
		envs []string
	)
	addEnv := func(id string) {
		if id != "" && !slices.Contains(envs, id) {
			envs = append(envs, id)
		}
	}

	BeforeAll(func(ctx SpecContext) {
		if a := os.Getenv(ec2ArchVar); a != "" {
			arch = a
		}
		Expect(unames).To(HaveKey(arch), "%s must be arm64 or amd64", ec2ArchVar)
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		ec = ec2.NewFromConfig(cfg)
		api = newNative()

		// Cleanups run last first. The token goes last, under its own
		// timeout, since every other removal needs it. Before it, the
		// check that no instance of the build's environments outlives
		// the spec, once the build has ended and everything else gone.
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred(), "finding the ec2 spec's token to revoke it")
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the ec2 spec's token")
			}
		}, NodeTimeout(time.Minute))
		DeferCleanup(func(ctx SpecContext) {
			if len(envs) > 0 {
				Expect(noInstanceOutlives(ctx, ec, envs)).To(Succeed())
			}
		}, NodeTimeout(6*time.Minute))
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			var errs []error
			if build != "" {
				errs = append(errs, endBuild(ctx, api, build))
			}
			if queueID != "" {
				// Environments the polls missed, such as one provisioned as
				// the build was canceled; once it has ended, no more come.
				live, err := api.ops.ListEnvironments(api.as(ctx), &threshv1.ListEnvironmentsRequest{QueueId: queueID, Live: true, PageSize: 100})
				errs = append(errs, err)
				for _, e := range live.GetEnvironments() {
					addEnv(e.GetEnvironmentId())
				}
			}
			if pipeline != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeletePipeline(api.as(ctx), &threshv1.DeletePipelineRequest{Slug: pipeline})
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
			Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the ec2 spec created")
		}, NodeTimeout(endBuildBudget+9*time.Minute))

		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		tokenID = mine.GetTokenId()
	}, NodeTimeout(5*time.Minute))

	It("launches a Spot environment that boots, registers, runs the job and terminates", Label(testsupport.Op("agent.register"), testsupport.Op("job.acquire"), testsupport.Op("job.finish")), func(ctx SpecContext) {
		cluster, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's ec2 spec"}})
		Expect(err).NotTo(HaveOccurred())
		clusterID = cluster.GetCluster().GetClusterId()
		queue, err := api.ops.CreateQueue(api.as(ctx), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: clusterID, Key: ec2Queue, ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Image: "latest", Arch: arch, VcpuMillis: 1000, MemoryMib: 2048, DiskMib: ec2DiskMiB},
		}})
		Expect(err).NotTo(HaveOccurred())
		queueID = queue.GetQueue().GetQueueId()
		created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: run, Name: run, ClusterId: clusterID, Repository: ec2Repository, DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		pipeline = created.GetPipeline().GetSlug()

		submitted, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: pipeline, Message: "the aws suite's ec2 spec", PipelineYaml: ec2Pipeline()})
		Expect(err).NotTo(HaveOccurred())
		build = submitted.GetBuild().GetBuildId()
		submittedAt := time.Now()

		// Each state's first sighting by this host's polls, every two
		// seconds, so each is late by up to a poll.
		seen := map[string]time.Time{}
		mark := func(what string) {
			if _, ok := seen[what]; !ok {
				seen[what] = time.Now()
			}
		}
		Eventually(ctx, func(g Gomega) {
			graph, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			job = byLabel(graph.GetJobs(), ec2Step)
			g.Expect(job).NotTo(BeNil())
			addEnv(job.GetEnvironmentId())
			g.Expect(job.GetEnvironmentId()).NotTo(BeEmpty())
			env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: job.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			state := env.GetEnvironment().GetState()
			switch state {
			case threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING:
				mark("launched")
			case threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND, threshv1.EnvironmentState_ENVIRONMENT_STATE_DRAINING:
				mark("launched")
				mark("registered")
			}
			if job.GetState() == threshv1.JobState_JOB_STATE_FINISHED {
				mark("finished")
				return
			}
			if jobEnded(job.GetState()) {
				StopTrying(fmt.Sprintf("the job ended %s, on an environment %s", job.GetState(), state)).Now()
			}
			if state == threshv1.EnvironmentState_ENVIRONMENT_STATE_FAILED || state == threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED {
				StopTrying(fmt.Sprintf("the environment ended %s with the job %s", state, job.GetState())).Now()
			}
			g.Expect(job.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED), "the job, on an environment %s", state)
		}).WithTimeout(15 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())

		got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: job.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		job = got.GetJob()
		Eventually(ctx, func(g Gomega) {
			l, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: job.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			log = agentFraming.ReplaceAllString(string(l.GetContent()), "")
			g.Expect(l.GetComplete()).To(BeTrue(), "the job's log is complete")
		}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		Expect(job.ExitStatus).NotTo(BeNil())
		Expect(job.GetExitStatus()).To(Equal(int32(0)), "the job's exit status; its log:\n%s", log)
		Expect(log).To(MatchRegexp(`(?m)^`+regexp.QuoteMeta(ec2Marker)+`$`), "the command's output")
		Expect(log).To(MatchRegexp(`(?m)^`+unames[arch]+`$`), "uname -m on a %s environment", arch)

		var env *threshv1.Environment
		Eventually(ctx, func(g Gomega) {
			e, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: job.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			env = e.GetEnvironment()
			g.Expect(env.GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED))
		}).WithTimeout(5 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		mark("terminated")

		GinkgoWriter.Printf("ec2 %s, by the deployment's clock: environment created, then job started %s later, finished %s after that, environment ended %s after that\n",
			arch, between(env.GetCreatedAt(), job.GetStartedAt()), between(job.GetStartedAt(), job.GetFinishedAt()), between(job.GetFinishedAt(), env.GetEndedAt()))
		GinkgoWriter.Printf("ec2 %s, by this host's polls every 2s: after submission, launched %s, registered %s, finished %s, terminated %s\n",
			arch, since(seen["launched"], submittedAt), since(seen["registered"], submittedAt), since(seen["finished"], submittedAt), since(seen["terminated"], submittedAt))
	}, SpecTimeout(25*time.Minute))

	It("gives the job 1048576 open files in its shell, a podman build step and a container, the image's inotify limits, and the queue's disk", func() {
		Expect(log).NotTo(BeEmpty(), "the job's log, from the spec before")
		limits := map[string][]int{}
		for _, m := range limitsLine.FindAllStringSubmatch(log, -1) {
			for _, f := range strings.Fields(m[2]) {
				n, err := strconv.Atoi(f)
				Expect(err).NotTo(HaveOccurred())
				limits[m[1]] = append(limits[m[1]], n)
			}
		}
		for _, where := range []string{"shell", "build", "run"} {
			Expect(limits).To(HaveKeyWithValue(where, []int{1048576, 1048576}), "soft and hard open files in the job's %s; the log:\n%s", where, log)
		}
		Expect(limits).To(HaveKeyWithValue("inotify", []int{8192, 1048576}), "inotify instances and watches per user; the log:\n%s", log)
		Expect(limits).To(HaveKeyWithValue("disk", HaveLen(1)), "the log:\n%s", log)
		// Ubuntu's image keeps /boot and the EFI system partition on the
		// volume too, about 1.1 GiB, and the file system is smaller than
		// its partition.
		Expect(limits["disk"][0]).To(BeNumerically(">=", ec2DiskMiB*3/4), "MiB of the root file system")
	})
})

// between is how long after a b was, or "unknown" when either is unset.
func between(a, b *timestamppb.Timestamp) string {
	if !a.IsValid() || !b.IsValid() {
		return "unknown"
	}
	return b.AsTime().Sub(a.AsTime()).Round(time.Second).String()
}

// since is how long after from at was, or "unseen": a state a poll can
// miss.
func since(at, from time.Time) string {
	if at.IsZero() {
		return "unseen"
	}
	return at.Sub(from).Round(time.Second).String()
}

// noInstanceOutlives waits until every instance of the deployment tagged
// with one of envIDs has terminated, and terminates any still running
// after five minutes, which fails the spec.
func noInstanceOutlives(ctx context.Context, ec *ec2.Client, envIDs []string) error {
	filter := []ec2types.Filter{
		{Name: aws.String("tag:" + fleet.TagDeployment), Values: []string{suite.Table}},
		{Name: aws.String("tag:" + fleet.TagEnvID), Values: envIDs},
	}
	deadline := time.Now().Add(5 * time.Minute)
	for {
		out, err := ec.DescribeInstances(ctx, &ec2.DescribeInstancesInput{Filters: filter})
		if err != nil {
			return fmt.Errorf("the instances of environments %v: %w", envIDs, err)
		}
		var live []string
		for _, r := range out.Reservations {
			for _, i := range r.Instances {
				if i.State == nil || i.State.Name != ec2types.InstanceStateNameTerminated {
					live = append(live, aws.ToString(i.InstanceId))
				}
			}
		}
		if len(live) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			_, err := ec.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: live})
			return errors.Join(fmt.Errorf("instances %v of environments %v outlived the spec", live, envIDs), err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}
