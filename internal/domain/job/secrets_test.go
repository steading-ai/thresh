package job_test

import (
	"encoding/json"
	"strings"

	"github.com/buildkite/agent/v4/api"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Step secrets in the job payload", Label(testsupport.Unit, testsupport.Op("job.acquire"), testsupport.Op("secrets.get"), testsupport.Req(7)), func() {
	// payloadSecrets parses src, builds its first step's payload, decodes
	// it with the pinned agent's own types, and returns each secret's key
	// and variable.
	payloadSecrets := func(src string) [][2]string {
		GinkgoHelper()
		p, err := pipeline.Parse(strings.NewReader(src))
		Expect(err).NotTo(HaveOccurred())
		pipeline.InheritSecrets(p)
		c := job.Context{
			Pipeline:  job.Pipeline{ID: "p1", Slug: "app", Repository: "https://example.com/app.git", DefaultBranch: "main"},
			Build:     job.Build{ID: "b1", Number: 1},
			Step:      *p.Steps[0],
			Queue:     config.Queue{Key: "default"},
			AgentName: "agent",
		}
		pl, err := job.NewPayload(job.Org{Slug: "acme", ChunksMaxSizeBytes: job.ChunksMaxSizeBytes}, job.Job{ID: "j1", StepID: "s1"}, c, "bkaj_x")
		Expect(err).NotTo(HaveOccurred())
		b, err := json.Marshal(pl)
		Expect(err).NotTo(HaveOccurred())
		var decoded api.Job
		Expect(json.Unmarshal(b, &decoded)).To(Succeed(), string(b))
		var out [][2]string
		for _, s := range decoded.Step.Secrets {
			out = append(out, [2]string{s.Key, s.EnvironmentVariable})
		}
		return out
	}
	secret := func(key, env string) [2]string { return [2]string{key, env} }

	DescribeTable("carries each of the three forms as the agent decodes it",
		func(src string, want [][2]string) {
			Expect(payloadSecrets(src)).To(Equal(want))
		},
		Entry("a list of keys", "steps:\n  - command: 'true'\n    secrets: [DEPLOY_KEY, NPM_TOKEN]\n",
			[][2]string{secret("DEPLOY_KEY", "DEPLOY_KEY"), secret("NPM_TOKEN", "NPM_TOKEN")}),
		Entry("a list of objects", "steps:\n  - command: 'true'\n    secrets:\n      - {key: DEPLOY_KEY, environment_variable: BUILDKITE_GIT_SSH_KEY}\n      - {key: AUDIT_ONLY}\n",
			[][2]string{secret("DEPLOY_KEY", "BUILDKITE_GIT_SSH_KEY"), secret("AUDIT_ONLY", "")}),
		Entry("a map of variables to keys", "steps:\n  - command: 'true'\n    secrets: {MY_TOKEN: DEPLOY_KEY}\n",
			[][2]string{secret("DEPLOY_KEY", "MY_TOKEN")}),
	)

	It("leaves secrets out of a step without any, as a null would fail the agent's decode", func() {
		Expect(payloadSecrets("steps:\n  - command: 'true'\n")).To(BeEmpty())
	})

	It("adds the pipeline's secrets after the step's own, one per variable, the step's winning", func() {
		Expect(payloadSecrets("secrets: {MY_TOKEN: PIPELINE_KEY, OTHER: OTHER_KEY}\nsteps:\n  - command: 'true'\n    secrets: {MY_TOKEN: STEP_KEY}\n")).To(Equal(
			[][2]string{secret("STEP_KEY", "MY_TOKEN"), secret("OTHER_KEY", "OTHER")}))
		Expect(payloadSecrets("secrets: [SHARED]\nsteps:\n  - command: 'true'\n")).To(Equal([][2]string{secret("SHARED", "SHARED")}))
	})
})
