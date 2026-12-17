package secrets_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"sync"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/secret/secrettest"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	edgesecrets "github.com/steading-ai/thresh/internal/edge/secrets"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The job IDs carry `.`, which the agent escapes as Rails does.
const (
	jobA = "job.a"
	jobB = "job.b"
)

var _ = Describe("secrets.get", Label(testsupport.Unit, testsupport.Req(7), testsupport.Op("secrets.get")), func() {
	var (
		ctx    context.Context
		store  *secrettest.Store
		svc    *creds.Service
		router *edge.Router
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
	// refusal is the status and message of a failed read.
	refusal := func(resp *api.Response, err error) (int, string) {
		GinkgoHelper()
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), "%v", err)
		return resp.StatusCode, er.Message
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = secrettest.NewStore()
		store.AddJob(secret.Job{ID: jobA, PipelineID: "pl-a", ClusterID: "cl"})
		store.AddJob(secret.Job{ID: jobB, PipelineID: "pl-b", ClusterID: "cl"})
		secrets := &secret.Service{Values: store, Jobs: store, Meta: store}
		Expect(secrets.Put(ctx, secret.Scope{Kind: secret.Cluster, ID: "cl"}, "DEPLOY_KEY", "s3cr3t")).To(Succeed())
		Expect(secrets.Put(ctx, secret.Scope{Kind: secret.Pipeline, ID: "pl-b"}, "B_ONLY", "b-value")).To(Succeed())
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgesecrets.Register(router, edgesecrets.Options{Secrets: secrets, Log: log.Discard()})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgesecrets.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	It("answers the Secret response the agent decodes, for a job ID it escapes", func() {
		s, resp, err := client(jobToken("env-a", jobA)).GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "DEPLOY_KEY"})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("Cache-Control")).To(Equal("no-store"))
		Expect(s.Key).To(Equal("DEPLOY_KEY"))
		Expect(s.Value).To(Equal("s3cr3t"))
		Expect(s.UUID).NotTo(BeEmpty())
	})

	It("serves the same key requested many times at once, as the bootstrap's ten in flight do", func() {
		c := client(jobToken("env-a", jobA))
		var wg sync.WaitGroup
		values := make([]string, 20)
		for i := range values {
			wg.Go(func() {
				defer GinkgoRecover()
				s, _, err := c.GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "DEPLOY_KEY"})
				Expect(err).NotTo(HaveOccurred())
				values[i] = s.Value
			})
		}
		wg.Wait()
		Expect(values).To(HaveEach("s3cr3t"))
	})

	Describe("negative authorization", Label(testsupport.Req(25), testsupport.Req(24)), func() {
		It("answers a key its pipeline may not read with the same 404 as a key that doesn't exist (Q-012-02)", func() {
			c := client(jobToken("env-a", jobA))
			_, resp, err := c.GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "B_ONLY"})
			deniedStatus, deniedMessage := refusal(resp, err)
			_, resp, err = c.GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "NO_SUCH_KEY"})
			missingStatus, missingMessage := refusal(resp, err)
			Expect(deniedStatus).To(Equal(http.StatusNotFound))
			Expect(missingStatus).To(Equal(deniedStatus))
			Expect(deniedMessage).To(Equal(edgesecrets.MsgUnavailable))
			Expect(missingMessage).To(Equal(deniedMessage))
		})

		It("answers a job token naming another job with the same 404", func() {
			_, resp, err := client(jobToken("env-a", jobA)).GetSecret(ctx, &api.GetSecretRequest{JobID: jobB, Key: "B_ONLY"})
			status, message := refusal(resp, err)
			Expect(status).To(Equal(http.StatusNotFound))
			Expect(message).To(Equal(edgesecrets.MsgUnavailable))
		})

		It("refuses the token of a job that reached its outcome, and an agent token, with 401", func() {
			token := jobToken("env-a", jobA)
			Expect(svc.RevokeJobToken(ctx, "env-a", jobA)).To(Succeed())
			_, resp, err := client(token).GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "DEPLOY_KEY"})
			status, _ := refusal(resp, err)
			Expect(status).To(Equal(http.StatusUnauthorized))

			agent, err := svc.IssueAgent(ctx, "env-a")
			Expect(err).NotTo(HaveOccurred())
			_, resp, err = client(agent).GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "DEPLOY_KEY"})
			status, _ = refusal(resp, err)
			Expect(status).To(Equal(http.StatusUnauthorized))
		})
	})

	It("answers a store failure with 500, which the agent retries, and no value", func() {
		store.Fail = errors.New("throttled")
		_, resp, err := client(jobToken("env-a", jobA)).GetSecret(ctx, &api.GetSecretRequest{JobID: jobA, Key: "DEPLOY_KEY"})
		status, message := refusal(resp, err)
		Expect(status).To(Equal(http.StatusInternalServerError))
		Expect(message).To(Equal(edgesecrets.MsgInternal))
	})
})
