package aws_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The EC2 spec's job: one command on a real environment, whose log shows
// it ran on the queue's architecture.
const (
	ec2Queue   = "ec2"
	ec2Step    = "hello"
	ec2Marker  = "hello from a thresh ec2 environment"
	ec2Command = "echo '" + ec2Marker + "' && uname -m"
	// ec2Repository is the public repository the agent checks out before
	// it runs the command.
	ec2Repository = "https://github.com/steading-ai/workshop.git"
	// ec2ArchVar names the queue's arch, arm64 when unset.
	ec2ArchVar = "THRESH_AWS_EC2_ARCH"
)

// unames is what uname -m prints on each queue arch.
var unames = map[string]string{"arm64": "aarch64", "amd64": "x86_64"}

var _ = Describe("A job on an EC2 environment", Ordered, Label(testsupport.AWS, testsupport.EC2, testsupport.Req(4), testsupport.Req(5)), func() {
	var (
		run  = testkit.RunName("thresh-ec2")
		arch = "arm64"
		api  *native
		ec   *ec2.Client

		tokenID, clusterID, queueID, pipeline, build string
		job                                          *threshv1.Job
	)

	BeforeAll(func(ctx SpecContext) {
		if a := os.Getenv(ec2ArchVar); a != "" {
			arch = a
		}
		Expect(unames).To(HaveKey(arch), "%s must be arm64 or amd64", ec2ArchVar)
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		ec = ec2.NewFromConfig(cfg)
		api = newNative()
		api.bearer = threshctlToken(ctx, run)

		// Cleanups run last first: the token goes last, and before it
		// everything else, then the check that no instance of the run's
		// environments outlives it.
		DeferCleanup(func(ctx SpecContext) {
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred())
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the ec2 spec's token")
			}
		}, NodeTimeout(time.Minute))
		DeferCleanup(func(ctx SpecContext) {
			if job.GetEnvironmentId() == "" {
				return
			}
			Expect(noInstanceOutlives(ctx, ec, job.GetEnvironmentId())).To(Succeed())
		}, NodeTimeout(6*time.Minute))
		DeferCleanup(func(ctx SpecContext) {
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
		}, NodeTimeout(endBuildBudget+8*time.Minute))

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
			Template: &threshv1.EnvironmentTemplate{Image: "latest", Arch: arch, VcpuMillis: 1000, MemoryMib: 2048, DiskMib: 8192},
		}})
		Expect(err).NotTo(HaveOccurred())
		queueID = queue.GetQueue().GetQueueId()
		created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: run, Name: run, ClusterId: clusterID, Repository: ec2Repository, DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		pipeline = created.GetPipeline().GetSlug()

		submitted, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{
			PipelineSlug: pipeline, Message: "the aws suite's ec2 spec",
			PipelineYaml: "steps:\n  - label: " + ec2Step + "\n    command: \"" + ec2Command + "\"\n",
		})
		Expect(err).NotTo(HaveOccurred())
		build = submitted.GetBuild().GetBuildId()
		submittedAt := time.Now()

		// Each state's first sighting, polled, to time the launch.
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
			g.Expect(job.GetEnvironmentId()).NotTo(BeEmpty())
			env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: job.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			switch env.GetEnvironment().GetState() {
			case threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING:
				mark("launched")
			case threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND:
				mark("launched")
				mark("registered")
			case threshv1.EnvironmentState_ENVIRONMENT_STATE_FAILED:
				StopTrying("the backend failed the environment").Now()
			}
			g.Expect(job.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED), "the job, on %s", env.GetEnvironment().GetState())
		}).WithTimeout(15 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())

		got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: job.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		job = got.GetJob()
		Expect(job.GetExitStatus()).To(Equal(int32(0)))
		log, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: job.GetJobId()})
		Expect(err).NotTo(HaveOccurred())
		Expect(string(log.GetContent())).To(And(ContainSubstring(ec2Marker), ContainSubstring(unames[arch])))

		Eventually(ctx, func(g Gomega) {
			env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: job.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(env.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED))
		}).WithTimeout(5 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		terminated := time.Now()

		env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: job.GetEnvironmentId()})
		Expect(err).NotTo(HaveOccurred())
		created2 := env.GetEnvironment().GetCreatedAt().AsTime()
		GinkgoWriter.Printf("ec2 %s: environment created %s after submission; seen launched %s and registered %s after its creation; job started %s and finished %s after it; environment seen terminated %s after the job finished\n",
			arch, created2.Sub(submittedAt).Round(time.Second),
			since(seen["launched"], created2), since(seen["registered"], created2),
			job.GetStartedAt().AsTime().Sub(created2).Round(time.Second), job.GetFinishedAt().AsTime().Sub(created2).Round(time.Second),
			terminated.Sub(job.GetFinishedAt().AsTime()).Round(time.Second))
		Expect(noInstanceOutlives(ctx, ec, job.GetEnvironmentId())).To(Succeed())
	}, SpecTimeout(25*time.Minute))
})

// since is how long after from at was, or "unseen": a state a poll
// can miss.
func since(at, from time.Time) string {
	if at.IsZero() {
		return "unseen"
	}
	return at.Sub(from).Round(time.Second).String()
}

// threshctlToken issues an operator token described as run.
func threshctlToken(ctx context.Context, run string) string {
	GinkgoHelper()
	return strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
}

// noInstanceOutlives waits until every instance tagged with envID has
// terminated, and terminates any still running after five minutes, which
// fails the spec.
func noInstanceOutlives(ctx context.Context, ec *ec2.Client, envID string) error {
	filter := []ec2types.Filter{{Name: aws.String("tag:thresh:env-id"), Values: []string{envID}}}
	deadline := time.Now().Add(5 * time.Minute)
	for {
		out, err := ec.DescribeInstances(ctx, &ec2.DescribeInstancesInput{Filters: filter})
		if err != nil {
			return fmt.Errorf("the instances of environment %s: %w", envID, err)
		}
		var live []string
		for _, r := range out.Reservations {
			for _, i := range r.Instances {
				if i.State.Name != ec2types.InstanceStateNameTerminated {
					live = append(live, aws.ToString(i.InstanceId))
				}
			}
		}
		if len(live) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			_, err := ec.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: live})
			return errors.Join(fmt.Errorf("instances %v of environment %s outlived the spec", live, envID), err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}
