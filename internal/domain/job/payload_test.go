package job_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The job payload", Label(testsupport.Unit, testsupport.Op("job.acquire"), testsupport.Req(9)), func() {
	org := job.Org{Slug: "acme", ChunksMaxSizeBytes: job.ChunksMaxSizeBytes, ChunksIntervalSeconds: 1}
	c := job.Context{
		Pipeline:  job.Pipeline{ID: "p1", Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "trunk"},
		Build:     job.Build{ID: "b1", Number: 7},
		Step:      pipeline.Step{Kind: pipeline.KindCommand, Command: &pipeline.Command{Command: "true"}},
		AgentName: "agent",
	}

	It("falls back to HEAD, the default branch, the git provider and the default queue", func() {
		p, err := job.NewPayload(org, job.Job{ID: "j1", StepID: "s1", Attempt: 3}, c, "bkaj_x")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_COMMIT", "HEAD"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_BRANCH", "trunk"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_PIPELINE_PROVIDER", "git"))
		Expect(p.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_QUEUE", job.DefaultQueue))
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
})
