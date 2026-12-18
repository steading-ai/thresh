package aws_test

import (
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pelletier/go-toml/v2"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// signScript is the signing spec's job: it signs and attests an image with
// the key, then verifies both with the key's public key.
//
//go:embed testdata/sign.sh
var signScript string

const (
	// signingKeyVar names the key's cosign reference, awskms:///<alias or
	// ARN>; the spec skips without it.
	signingKeyVar = "THRESH_AWS_SIGNING_KEY"
	// signingPipelineVar names the slug of the pipeline the spec creates,
	// which the key's policy must admit through the session tag
	// thresh:pipeline; signingPipelineDefault when unset.
	signingPipelineVar     = "THRESH_AWS_SIGNING_PIPELINE"
	signingPipelineDefault = "thresh-signing-spec"
	// The two steps run the same script, one on a queue with workload
	// identity and one on a queue without.
	signedStep   = "signed"
	unsignedStep = "unsigned"
	signedMarker = "signature and attestation verified with the public key"
	// registryImage is the registry the job signs in: registry 3, pinned
	// by its index's digest.
	registryImage = "docker.io/library/registry@sha256:5899cc96578f6bebce9d7cf8a910ced5f15b42ca5914544d2552ba8e89cfb92a"
)

// signingPipeline runs the script on each queue. The script is base64, so
// its quotes and newlines need no escaping in the YAML.
func signingPipeline() string {
	run := "echo " + base64.StdEncoding.EncodeToString([]byte(signScript)) + " | base64 -d > sign.sh && bash sign.sh"
	step := func(label, queue string) string {
		return "  - label: " + label + "\n    agents:\n      queue: " + queue + "\n    command: \"" + run + "\"\n"
	}
	return "steps:\n" + step(signedStep, "signing") + step(unsignedStep, "plain")
}

// cosignLinux is the URL and SHA-256 mise.lock records for cosign's
// linux-x64 binary, the version mise.toml pins.
func cosignLinux() (url, sum string) {
	GinkgoHelper()
	raw, err := os.ReadFile(filepath.Join(suite.Root, "mise.lock"))
	Expect(err).NotTo(HaveOccurred())
	var lock struct {
		Tools map[string][]map[string]any `toml:"tools"`
	}
	Expect(toml.Unmarshal(raw, &lock)).To(Succeed())
	Expect(lock.Tools["cosign"]).To(HaveLen(1), "mise.lock locks one cosign")
	platform, ok := lock.Tools["cosign"][0]["platforms.linux-x64"].(map[string]any)
	Expect(ok).To(BeTrue(), "mise.lock locks cosign for linux-x64")
	url, ok = platform["url"].(string)
	Expect(ok).To(BeTrue(), "cosign's linux-x64 url")
	sum, ok = platform["checksum"].(string)
	Expect(ok).To(BeTrue(), "cosign's linux-x64 checksum")
	Expect(url).To(HavePrefix("https://github.com/sigstore/cosign/releases/download/"))
	Expect(sum).To(HavePrefix("sha256:"))
	return url, strings.TrimPrefix(sum, "sha256:")
}

var _ = Describe("Signing an image from a job", Ordered, Label(testsupport.AWS, testsupport.Signing, testsupport.Req(28)), func() {
	var (
		run      = testkit.RunName("thresh-signing")
		key      string
		slug     = signingPipelineDefault
		api      *native
		ec       *ec2.Client
		region   string
		tokenID  string
		cluster  string
		queues   []string
		pipeline string
		build    string
		envs     []string
	)
	addEnv := func(id string) {
		if id != "" && !slices.Contains(envs, id) {
			envs = append(envs, id)
		}
	}

	BeforeAll(func(ctx SpecContext) {
		key = os.Getenv(signingKeyVar)
		if key == "" {
			Skip(signingKeyVar + " names no signing key")
		}
		if s := os.Getenv(signingPipelineVar); s != "" {
			slug = s
		}
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		region = cfg.Region
		Expect(region).NotTo(BeEmpty(), "the profile names a Region")
		ec = ec2.NewFromConfig(cfg)
		api = newNative()

		// Cleanups run last first: the token, then the check that no
		// instance outlives the spec, then the build, pipeline, queues and
		// cluster, as the ec2 spec removes them.
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred(), "finding the signing spec's token to revoke it")
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the signing spec's token")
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
			for _, q := range queues {
				live, err := api.ops.ListEnvironments(api.as(ctx), &threshv1.ListEnvironmentsRequest{QueueId: q, Live: true, PageSize: 100})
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
			for _, q := range queues {
				errs = append(errs, retry(ctx, 5*time.Minute, func() error {
					_, err := api.ops.DeleteQueue(api.as(ctx), &threshv1.DeleteQueueRequest{QueueId: q})
					return gone(err)
				}))
			}
			if cluster != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeleteCluster(api.as(ctx), &threshv1.DeleteClusterRequest{ClusterId: cluster})
					return gone(err)
				}))
			}
			Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the signing spec created")
		}, NodeTimeout(endBuildBudget+14*time.Minute))

		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		tokenID = mine.GetTokenId()
	}, NodeTimeout(5*time.Minute))

	It("signs and attests through workload identity, verifies with the public key, and can't sign on a queue without it", func(ctx SpecContext) {
		created, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's signing spec"}})
		Expect(err).NotTo(HaveOccurred())
		cluster = created.GetCluster().GetClusterId()
		for _, q := range []struct {
			key      string
			identity bool
		}{{"signing", true}, {"plain", false}} {
			queue, err := api.ops.CreateQueue(api.as(ctx), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
				ClusterId: cluster, Key: q.key, ClusterDefault: q.key == "plain",
				Template: &threshv1.EnvironmentTemplate{Image: "latest", Arch: "amd64", VcpuMillis: 1000, MemoryMib: 2048, DiskMib: 8192, WorkloadIdentity: q.identity},
			}})
			Expect(err).NotTo(HaveOccurred())
			queues = append(queues, queue.GetQueue().GetQueueId())
		}
		p, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: slug, Name: run, ClusterId: cluster, Repository: ec2Repository, DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred(), "creating the pipeline %s, which %s must not already name", slug, signingPipelineVar)
		pipeline = p.GetPipeline().GetSlug()

		url, sum := cosignLinux()
		submitted, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{
			PipelineSlug: pipeline, Message: "the aws suite's signing spec", PipelineYaml: signingPipeline(),
			Env: map[string]string{
				"THRESH_SIGNING_KEY": key, "AWS_REGION": region,
				"COSIGN_URL": url, "COSIGN_SHA256": sum, "REGISTRY_IMAGE": registryImage,
			},
		})
		Expect(err).NotTo(HaveOccurred())
		build = submitted.GetBuild().GetBuildId()

		jobs := map[string]*threshv1.Job{}
		Eventually(ctx, func(g Gomega) {
			graph, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			// Every job is read before any is required to have ended, so one
			// that can't is seen whichever it is.
			var waiting []string
			for _, label := range []string{signedStep, unsignedStep} {
				j := byLabel(graph.GetJobs(), label)
				g.Expect(j).NotTo(BeNil())
				jobs[label] = j
				addEnv(j.GetEnvironmentId())
				if j.GetState() == threshv1.JobState_JOB_STATE_LOST || j.GetState() == threshv1.JobState_JOB_STATE_EXPIRED {
					StopTrying(fmt.Sprintf("the %s job ended %s", label, j.GetState())).Now()
				}
				if jobEnded(j.GetState()) {
					continue
				}
				waiting = append(waiting, fmt.Sprintf("%s %s", label, j.GetState()))
				if j.GetEnvironmentId() == "" {
					continue
				}
				env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: j.GetEnvironmentId()})
				g.Expect(err).NotTo(HaveOccurred())
				if st := env.GetEnvironment().GetState(); st == threshv1.EnvironmentState_ENVIRONMENT_STATE_FAILED || st == threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED {
					StopTrying(fmt.Sprintf("the %s job's environment ended %s with the job %s", label, st, j.GetState())).Now()
				}
			}
			g.Expect(waiting).To(BeEmpty(), "the jobs that haven't ended")
		}).WithTimeout(20 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())

		logOf := func(label string) (int32, string) {
			GinkgoHelper()
			got, err := api.jobs.GetJob(api.as(ctx), &threshv1.GetJobRequest{JobId: jobs[label].GetJobId()})
			Expect(err).NotTo(HaveOccurred())
			var log string
			Eventually(ctx, func(g Gomega) {
				l, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: jobs[label].GetJobId()})
				g.Expect(err).NotTo(HaveOccurred())
				log = agentFraming.ReplaceAllString(string(l.GetContent()), "")
				g.Expect(l.GetComplete()).To(BeTrue(), "the %s job's log is complete", label)
			}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
			Expect(got.GetJob().ExitStatus).NotTo(BeNil(), "the %s job ran its command; its log:\n%s", label, log)
			return got.GetJob().GetExitStatus(), log
		}
		marker := `(?m)^` + regexp.QuoteMeta(signedMarker) + `$`
		// The script prints the image it pushed just before cosign runs.
		reached := `(?m)^image=localhost:5000/signing-spec@sha256:[0-9a-f]{64}$`

		status, log := logOf(signedStep)
		Expect(status).To(BeZero(), "the job on the queue with workload identity signs; its log:\n%s", log)
		Expect(log).To(MatchRegexp(`(?m)^full_uri=https://`), "the job's SDK reads the edge's credential endpoint")
		Expect(log).To(MatchRegexp(marker))

		status, log = logOf(unsignedStep)
		Expect(status).NotTo(BeZero(), "the job on the queue without workload identity can't sign; its log:\n%s", log)
		Expect(log).To(MatchRegexp(`(?m)^full_uri=unset$`), "the job gets no credential endpoint")
		Expect(log).To(MatchRegexp(reached), "the job failed at cosign, not before it")
		Expect(log).NotTo(MatchRegexp(marker))
	}, SpecTimeout(30*time.Minute))
})
