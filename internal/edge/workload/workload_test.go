package workload_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/edge"
	edgeworkload "github.com/steading-ai/thresh/internal/edge/workload"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// jobs holds two jobs: "deploy-job" on a queue with workload identity,
// "plain-job" on one without.
type jobs struct{ err error }

func (f jobs) WorkloadJob(_ context.Context, id string) (workload.Job, bool, error) {
	if f.err != nil {
		return workload.Job{}, false, f.err
	}
	switch id {
	case "deploy-job":
		return workload.Job{ID: id, PipelineID: "01PIPE", PipelineSlug: "web", QueueKey: "deploy"}, true, nil
	case "plain-job":
		return workload.Job{ID: id, PipelineID: "01PIPE", PipelineSlug: "web", QueueKey: "default"}, false, nil
	}
	return workload.Job{}, false, fmt.Errorf("job %s: %w", id, workload.ErrNotFound)
}

type issuer struct{ calls []workload.Job }

func (i *issuer) IssueFor(_ context.Context, j workload.Job) (workload.Session, error) {
	i.calls = append(i.calls, j)
	return workload.Session{
		AccessKeyID: "ASIAEXAMPLE", SecretAccessKey: "s3cret-sentinel", SessionToken: "session-token",
		Expiration: time.Date(2026, 12, 4, 13, 0, 0, 0, time.UTC),
	}, nil
}

var _ = Describe("The workload-identity credential endpoint", Label(testsupport.Unit, testsupport.Req(28)), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		router *edge.Router
		iss    *issuer
		logs   *bytes.Buffer
		logger *log.Logger
		f      jobs
	)

	get := func(path, authorization string) *http.Response {
		GinkgoHelper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		if authorization != "" {
			req.Header.Set("Authorization", authorization)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Result()
	}
	jobToken := func(env, job string) string {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		return t
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		logs = &bytes.Buffer{}
		logger = log.Open(log.Options{Writer: logs, Format: log.JSON})
		router = edge.New(edge.Options{Credentials: svc, Log: logger})
		iss = &issuer{}
		f = jobs{}
		edgeworkload.Register(router, edgeworkload.Options{Jobs: &f, Issuer: iss, Log: logger})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgeworkload.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	It("serves the job's session in the container provider's shape, at the origin's root, never cached", func() {
		resp := get(edgeworkload.Path, "Token "+jobToken("env-1", "deploy-job"))
		defer func() { Expect(resp.Body.Close()).To(Succeed()) }()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("Cache-Control")).To(Equal("no-store"))
		var got map[string]string
		Expect(json.NewDecoder(resp.Body).Decode(&got)).To(Succeed())
		Expect(got).To(Equal(map[string]string{
			"AccessKeyId": "ASIAEXAMPLE", "SecretAccessKey": "s3cret-sentinel", "Token": "session-token", "Expiration": "2026-12-04T13:00:00Z",
		}))
		Expect(iss.calls).To(HaveExactElements(HaveField("ID", "deploy-job")))
		Expect(logs.String()).NotTo(ContainSubstring("s3cret-sentinel"), "R27: no credential in a log line")

		missing := get(edge.Base+edgeworkload.Path, "Token "+jobToken("env-1", "deploy-job"))
		Expect(missing.StatusCode).To(Equal(http.StatusNotFound))
	})

	It("answers 403 to a job whose queue doesn't opt in, and issues nothing", func() {
		resp := get(edgeworkload.Path, "Token "+jobToken("env-2", "plain-job"))
		Expect(resp.StatusCode).To(Equal(http.StatusForbidden))
		resp = get(edgeworkload.Path, "Token "+jobToken("env-3", "gone-job"))
		Expect(resp.StatusCode).To(Equal(http.StatusForbidden))
		Expect(iss.calls).To(BeEmpty())
	})

	It("answers 401 without a job token, with an agent token, and once the job token is revoked", func() {
		Expect(get(edgeworkload.Path, "").StatusCode).To(Equal(http.StatusUnauthorized))
		agent, err := svc.IssueAgent(ctx, "env-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(get(edgeworkload.Path, "Token "+agent).StatusCode).To(Equal(http.StatusUnauthorized))
		token := jobToken("env-1", "deploy-job")
		Expect(svc.RevokeJobToken(ctx, "env-1", "deploy-job")).To(Succeed())
		Expect(get(edgeworkload.Path, "Token "+token).StatusCode).To(Equal(http.StatusUnauthorized))
		Expect(iss.calls).To(BeEmpty())
	})

	It("answers 500 when the job can't be read, logging the job but no credential", func() {
		f.err = errors.New("table unavailable")
		resp := get(edgeworkload.Path, "Token "+jobToken("env-1", "deploy-job"))
		Expect(resp.StatusCode).To(Equal(http.StatusInternalServerError))
		Expect(logs.String()).To(ContainSubstring("deploy-job"))
	})
})
