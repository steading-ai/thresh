package oidc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/creds/oidc/oidctest"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	edgeoidc "github.com/steading-ai/thresh/internal/edge/oidc"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The job IDs carry `.`, which the agent escapes as Rails does.
const (
	jobA = "job.a"
	jobB = "job.b"
)

type jobs map[string]oidc.Job

func (j jobs) Job(_ context.Context, id string) (oidc.Job, error) {
	if job, ok := j[id]; ok {
		return job, nil
	}
	return oidc.Job{}, fmt.Errorf("job %s: %w", id, oidc.ErrNotFound)
}

var _ = Describe("oidc.token", Label(testsupport.Unit, testsupport.Req(26), testsupport.Op("oidc.token")), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		router *edge.Router
		logs   *bytes.Buffer
	)

	client := func(token string) *api.Client {
		return api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
	}
	jobToken := func(envID, jobID string) string {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	refusal := func(resp *api.Response, err error) (int, string) {
		GinkgoHelper()
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), "%v", err)
		return resp.StatusCode, er.Message
	}
	// public reads path from the router with no credential.
	public := func(path string) *http.Response {
		GinkgoHelper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Result()
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		issuer := &oidc.Issuer{
			URL: "https://ci.example.com", Org: "acme", Keys: local, SigningKey: local.ID(),
			Jobs: jobs{
				jobA: {ID: jobA, PipelineSlug: "app", BuildBranch: "main", ClusterID: "cl", Audiences: []string{"sts.amazonaws.com"}},
				jobB: {ID: jobB, PipelineSlug: "other"},
			},
		}
		logs = new(bytes.Buffer)
		logger := log.Open(log.Options{Format: log.JSON, Writer: logs, Level: slog.LevelDebug})
		router = edge.New(edge.Options{Credentials: svc, Log: logger})
		edgeoidc.Register(router, edgeoidc.Options{Issuer: issuer, Log: logger})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgeoidc.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	It("issues a token that verifies with the key set discovery names, which anyone may read, and logs its ID, never the token", Label(testsupport.Req(27)), func() {
		token := jobToken("env-a", jobA)
		t, resp, err := client(token).OIDCToken(ctx, &api.OIDCTokenRequest{
			Job: jobA, Audience: "sts.amazonaws.com", Claims: []string{"cluster_id"}, AWSSessionTags: []string{"pipeline_slug"},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("Cache-Control")).To(Equal("no-store"))

		d := public(oidc.DiscoveryPath)
		Expect(d.StatusCode).To(Equal(http.StatusOK))
		var discovery struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		Expect(json.NewDecoder(d.Body).Decode(&discovery)).To(Succeed())
		Expect(discovery.JWKSURI).To(Equal("https://ci.example.com" + oidc.JWKSPath))
		k := public(oidc.JWKSPath)
		Expect(k.StatusCode).To(Equal(http.StatusOK))
		Expect(k.Header.Get("Content-Type")).To(Equal("application/json"))
		jwks, err := io.ReadAll(k.Body)
		Expect(err).NotTo(HaveOccurred())

		_, claims, err := oidctest.Verify(t.Token, jwks)
		Expect(err).NotTo(HaveOccurred())
		Expect(claims["iss"]).To(Equal(discovery.Issuer))
		Expect(claims["aud"]).To(Equal("sts.amazonaws.com"))
		Expect(claims["job_id"]).To(Equal(jobA))
		Expect(claims["cluster_id"]).To(Equal("cl"))
		Expect(claims[oidc.AWSTagsClaim]).To(Equal(map[string]any{"principal_tags": map[string]any{"pipeline_slug": []any{"app"}}}))

		Expect(logs.String()).To(ContainSubstring(`"jti":"` + claims["jti"].(string) + `"`))
		Expect(logs.String()).NotTo(ContainSubstring(t.Token))
		Expect(logs.String()).NotTo(ContainSubstring(token))
	})

	It("answers a request the policy refuses with 422 and a message, which the CLI exits 77 on", func() {
		_, resp, err := client(jobToken("env-a", jobA)).OIDCToken(ctx, &api.OIDCTokenRequest{Job: jobA, Audience: "https://evil.example"})
		status, message := refusal(resp, err)
		Expect(status).To(Equal(http.StatusUnprocessableEntity))
		Expect(message).To(Equal(`audience "https://evil.example" not allowed for pipeline "app"`))
	})

	It("answers a body that isn't the request's JSON with 400", func() {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, edge.Base+"/jobs/job.a/oidc/tokens", bytes.NewBufferString("{"))
		req.Header.Set("Authorization", "Token "+jobToken("env-a", jobA))
		router.ServeHTTP(w, req)
		Expect(w.Code).To(Equal(http.StatusBadRequest))
	})

	Describe("negative authorization", Label(testsupport.Req(24), testsupport.Req(25)), func() {
		It("refuses job A's token asking for job B's token with 403", func() {
			_, resp, err := client(jobToken("env-a", jobA)).OIDCToken(ctx, &api.OIDCTokenRequest{Job: jobB})
			status, message := refusal(resp, err)
			Expect(status).To(Equal(http.StatusForbidden))
			Expect(message).To(Equal(edgeoidc.MsgForbidden))
		})

		It("refuses the token of a job that reached its outcome, and an agent token, with 401", func() {
			token := jobToken("env-a", jobA)
			Expect(svc.RevokeJobToken(ctx, "env-a", jobA)).To(Succeed())
			_, resp, err := client(token).OIDCToken(ctx, &api.OIDCTokenRequest{Job: jobA})
			status, _ := refusal(resp, err)
			Expect(status).To(Equal(http.StatusUnauthorized))

			agent, err := svc.IssueAgent(ctx, "env-a")
			Expect(err).NotTo(HaveOccurred())
			_, resp, err = client(agent).OIDCToken(ctx, &api.OIDCTokenRequest{Job: jobA})
			status, _ = refusal(resp, err)
			Expect(status).To(Equal(http.StatusUnauthorized))
		})
	})

	It("serves the public documents at the origin's root only, never below /v3", func() {
		Expect(public(edge.Base + oidc.JWKSPath).StatusCode).To(Equal(http.StatusNotFound))
		Expect(public(oidc.DiscoveryPath).Header.Get("Cache-Control")).To(Equal("public, max-age=300"))
	})
})
