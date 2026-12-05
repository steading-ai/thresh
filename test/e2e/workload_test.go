package e2e_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Workload identity", Label(testsupport.E2E, testsupport.Req(28)), func() {
	It("gives a deploy job an STS session named for it, a default job none, and stores or logs no credential", Label(testsupport.Req(27)),
		func(ctx SpecContext) {
			b := submit(ctx, "workload.yml")
			Expect(b.Jobs).To(HaveLen(2))
			deploy, plain := b.Jobs[0], b.Jobs[1]
			deployLog := string(output(ctx, deploy.ID))
			Expect(b.State).To(Equal("passed"), "the deploy job's log:\n%s", deployLog)
			Expect(deployLog).To(ContainSubstring(":assumed-role/thresh-job-runner/"+workload.SessionName(workload.Job{ID: deploy.ID})+"\n"),
				"STS names the job's session")

			plainLog := string(output(ctx, plain.ID))
			Expect(plainLog).To(ContainSubstring("full_uri=unset"))
			Expect(plainLog).To(ContainSubstring("identity_exit=3"), "no credentials on a queue without workload identity:\n%s", plainLog)

			session := uploadedSession(ctx, b.BuildID, deploy.ID)
			secrets := map[string]string{
				"access key ID": session.AccessKeyID, "secret access key": session.SecretAccessKey, "session token": session.SessionToken,
			}
			for what, v := range secrets {
				Expect(v).NotTo(BeEmpty(), what)
			}

			logs := serviceLogs(ctx)
			dump := run(ctx, s.Root, s.Endpoints, filepath.Join(s.Bin, "threshctl"), "dump")
			Expect(dump).To(ContainSubstring(deploy.ID), "the dump holds the build's items")
			for what, v := range secrets {
				Expect(strings.Contains(logs, v)).To(BeFalse(), "a Thresh service logged the session's %s", what)
				Expect(strings.Contains(dump, v)).To(BeFalse(), "a DynamoDB item holds the session's %s", what)
			}
		}, SpecTimeout(10*time.Minute))
})

// uploadedSession downloads the session the job uploaded as session.json.
func uploadedSession(ctx SpecContext, build, job string) workload.Session {
	GinkgoHelper()
	u := newSubmitter(ctx)
	list, err := u.artifacts.ListArtifacts(u.as(ctx), &threshv1.ListArtifactsRequest{BuildId: build, JobId: job, PathGlob: "session.json"})
	Expect(err).NotTo(HaveOccurred())
	Expect(list.GetArtifacts()).To(HaveLen(1))
	got, err := u.artifacts.GetArtifactDownloadUrl(u.as(ctx), &threshv1.GetArtifactDownloadUrlRequest{
		ArtifactId: list.GetArtifacts()[0].GetArtifactId(), BuildId: build,
	})
	Expect(err).NotTo(HaveOccurred())
	var session workload.Session
	Expect(json.Unmarshal(fetchPresigned(ctx, got.GetUrl()), &session)).To(Succeed())
	return session
}

// fetchPresigned GETs a URL the stack presigned for the S3 endpoint as its
// services name it, through the stack's S3 port on this host, with the
// Host header the signature covers.
func fetchPresigned(ctx SpecContext, raw string) []byte {
	GinkgoHelper()
	signed, err := url.Parse(raw)
	Expect(err).NotTo(HaveOccurred())
	local, err := url.Parse(s.Endpoints.S3)
	Expect(err).NotTo(HaveOccurred())
	host := signed.Host
	signed.Scheme, signed.Host = local.Scheme, local.Host
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed.String(), nil)
	Expect(err).NotTo(HaveOccurred())
	req.Host = host
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(resp.Body.Close()).To(Succeed()) }()
	body, err := io.ReadAll(resp.Body)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.StatusCode).To(Equal(http.StatusOK), string(body))
	return body
}

// serviceLogs returns everything every container of the suite's stack has
// logged: Thresh's functions, its shims and the emulators.
func serviceLogs(ctx SpecContext) string {
	GinkgoHelper()
	names := docker(ctx, "ps", "--all", "--filter", "label=com.docker.compose.project="+s.Endpoints.Project, "--format", "{{.Names}}")
	Expect(names).NotTo(BeEmpty())
	var all strings.Builder
	for name := range strings.FieldsSeq(names) {
		out, err := exec.CommandContext(ctx, "docker", "logs", name).CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "docker logs %s:\n%s", name, out)
		all.Write(out)
	}
	return all.String()
}
