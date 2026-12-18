package job_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

var _ = Describe("The job payload", Label(testsupport.Unit, testsupport.Op("job.acquire"), testsupport.Req(9)), func() {
	org := job.Org{Slug: "acme", ChunksMaxSizeBytes: job.ChunksMaxSizeBytes, ChunksIntervalSeconds: 1}
	c := job.Context{
		Pipeline:  job.Pipeline{ID: "p1", Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "trunk"},
		Build:     job.Build{ID: "b1", Number: 7},
		Step:      pipeline.Step{Kind: pipeline.KindCommand, Command: &pipeline.Command{Command: "true"}},
		Queue:     config.Queue{Key: "default", Template: config.Template{Tags: map[string]string{"os": "linux"}}},
		AgentName: "agent",
	}

	It("sets a meta-data variable for each of the queue's tags, over the step's env", func() {
		withEnv := c
		withEnv.Step.Env = map[string]string{"BUILDKITE_AGENT_META_DATA_OS": "mac"}
		p, err := job.NewPayload(org, job.Job{ID: "j1", StepID: "s1"}, withEnv, "bkaj_x")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_QUEUE", "default"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_OS", "linux"))
	})

	It("tells every job it runs in Buildkite's CI, over a step's own env", func() {
		withEnv := c
		withEnv.Step.Env = map[string]string{"CI": "false"}
		p, err := job.NewPayload(org, job.Job{ID: "j1", StepID: "s1"}, withEnv, "bkaj_x")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE", "true"))
		Expect(p.Env).To(HaveKeyWithValue("CI", "true"))
	})

	It("refuses a job that was placed on no queue", func() {
		unplaced := c
		unplaced.Queue = config.Queue{}
		_, err := job.NewPayload(org, job.Job{ID: "j1"}, unplaced, "bkaj_x")
		Expect(err).To(MatchError(ContainSubstring("has no queue")))
	})

	It("falls back to HEAD, the default branch and the git provider", func() {
		p, err := job.NewPayload(org, job.Job{ID: "j1", StepID: "s1", Attempt: 3}, c, "bkaj_x")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_COMMIT", "HEAD"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_BRANCH", "trunk"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_PIPELINE_PROVIDER", "git"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_RETRY_COUNT", "2"))
		Expect(p.Step).NotTo(HaveKey("secrets"))
		Expect(p.ChunksMaxSizeBytes).To(BeNumerically(">", 0))
	})

	It("refuses to build a payload the bootstrap would exit on", func() {
		bare := c
		bare.Pipeline.Repository = ""
		_, err := job.NewPayload(org, job.Job{ID: "j1"}, bare, "bkaj_x")
		Expect(err).To(MatchError(ContainSubstring("BUILDKITE_REPO")))
	})

	Describe("on a queue with workload identity", Label(testsupport.Req(28)), func() {
		deploy := c
		deploy.Queue = config.Queue{Key: "deploy", Template: config.Template{WorkloadIdentity: true}}
		withURL := org
		withURL.CredentialsURL = "https://ci.example.com/env/credentials"

		It("points the AWS SDKs at the credential endpoint with the job token, over the step's env", func() {
			spoofed := deploy
			spoofed.Step.Env = map[string]string{job.CredentialsURIVar: "https://attacker.example/creds"}
			p, err := job.NewPayload(withURL, job.Job{ID: "j1", StepID: "s1"}, spoofed, "bkaj_x")
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Env).To(HaveKeyWithValue(job.CredentialsURIVar, "https://ci.example.com/env/credentials"))
			Expect(p.Env).To(HaveKeyWithValue(job.CredentialsTokenVar, "Token bkaj_x"))
		})

		It("points the agent's cache commands at its pipeline's prefix of the cache store", func() {
			withStore := withURL
			withStore.CacheStore = job.CacheStore{Bucket: "thresh-cache", Endpoint: "http://moto:5000", Region: "us-east-1"}
			spoofed := deploy
			spoofed.Step.Env = map[string]string{job.CacheStoreURLVar: "s3://elsewhere"}
			p, err := job.NewPayload(withStore, job.Job{ID: "j1", StepID: "s1", PipelineID: "01PIPE"}, spoofed, "bkaj_x")
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Env).To(HaveKeyWithValue(job.CacheRegistryVar, "~"))
			Expect(p.Env).To(HaveKeyWithValue(job.CacheStoreURLVar, "s3://thresh-cache/01PIPE?endpoint=http%3A%2F%2Fmoto%3A5000&region=us-east-1&use_path_style=true"))
			p, err = job.NewPayload(withStore, job.Job{ID: "j1", StepID: "s1", PipelineID: "01PIPE"}, c, "bkaj_x")
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Env).NotTo(HaveKey(job.CacheStoreURLVar), "a queue without workload identity has no credentials for it")
			Expect(job.CacheStore{Bucket: "b"}.URL("p")).To(Equal("s3://b/p"))
		})

		It("gives a queue without it no credential variables", func() {
			p, err := job.NewPayload(withURL, job.Job{ID: "j1", StepID: "s1"}, c, "bkaj_x")
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Env).NotTo(HaveKey(job.CredentialsURIVar))
			Expect(p.Env).NotTo(HaveKey(job.CredentialsTokenVar))
		})

		It("refuses the job when the deployment has no credential endpoint", func() {
			_, err := job.NewPayload(org, job.Job{ID: "j1", StepID: "s1"}, deploy, "bkaj_x")
			Expect(err).To(MatchError(ContainSubstring("no credential endpoint")))
		})
	})

	It("is checked before a job on a queue with workload identity is acquired, when the deployment has no credential endpoint", Label(testsupport.Req(28)), func(ctx SpecContext) {
		c := payloadContext()
		c.Queue = config.Queue{Key: "deploy", Template: config.Template{WorkloadIdentity: true}}
		st := &clocked{
			j: job.Job{ID: "J", EnvID: "E", State: state.JobProvisioning, Version: 3}, c: c,
			deadlines: map[state.TimerKind]deadline{}, at: map[timers.Fired]time.Time{},
		}
		spent := &countingTokens{}
		s := &job.Service{Store: st, Tokens: spent, Org: job.Org{Slug: "org", ChunksMaxSizeBytes: 1}}
		_, err := s.Acquire(ctx, "E", "J")
		Expect(err).To(MatchError(ContainSubstring("no credential endpoint")))
		Expect(st.j.State).To(Equal(state.JobProvisioning), "the job isn't left acquired")
		Expect(spent.calls).To(BeZero(), "no acquisition token is spent and no job token issued")
	})
})

// countingTokens counts the token operations it is asked for.
type countingTokens struct{ calls int }

func (t *countingTokens) IssueJob(context.Context, string, string) (string, error) {
	t.calls++
	return "bkaj_t", nil
}

func (t *countingTokens) SpendAcquisitions(context.Context, string) error {
	t.calls++
	return nil
}
