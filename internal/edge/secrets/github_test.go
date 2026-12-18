package secrets_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"net/http"
	"path/filepath"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/github"
	"github.com/steading-ai/thresh/internal/adapters/github/githubtest"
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

// The jobs of the GitHub token specs, each of its own pipeline.
const (
	jobSSH       = "job.ssh"       // git@github.com:ivy/app.git
	jobHTTPS     = "job.https"     // https://github.com/ivy/lib
	jobElsewhere = "job.elsewhere" // a repository not on github.com
	jobStored    = "job.stored"    // whose pipeline stores GITHUB_TOKEN
	jobAbsent    = "job.absent"    // on github.com, without the app
)

var _ = Describe("secrets.get of GITHUB_TOKEN, minted by the GitHub App", Label(testsupport.Unit, testsupport.Req(7), testsupport.Req(24), testsupport.Op("secrets.get")), func() {
	var (
		ctx    context.Context
		gh     *githubtest.Server
		svc    *creds.Service
		router *edge.Router
	)

	get := func(callerJob, pathJob string) (*api.Secret, *api.Response, error) {
		GinkgoHelper()
		token, err := svc.IssueJob(ctx, "env-"+callerJob, callerJob)
		Expect(err).NotTo(HaveOccurred())
		c := api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
		return c.GetSecret(ctx, &api.GetSecretRequest{JobID: pathJob, Key: secret.GitHubToken})
	}
	refused := func(resp *api.Response, err error) int {
		GinkgoHelper()
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), "%v", err)
		return resp.StatusCode
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).NotTo(HaveOccurred())
		gh = githubtest.New("1234", &key.PublicKey, map[string]int64{"ivy/app": 42, "ivy/lib": 42, "ivy/stored": 42})
		DeferCleanup(gh.Close)
		app := &github.App{ID: "1234", Key: key, BaseURL: gh.URL, HTTP: gh.Client()}

		store := secrettest.NewStore()
		for _, j := range []secret.Job{
			{ID: jobSSH, PipelineID: "pl-ssh", ClusterID: "cl", Repository: "git@github.com:ivy/app.git"},
			{ID: jobHTTPS, PipelineID: "pl-https", ClusterID: "cl", Repository: "https://github.com/ivy/lib"},
			{ID: jobElsewhere, PipelineID: "pl-elsewhere", ClusterID: "cl", Repository: "https://gitlab.com/ivy/app.git"},
			{ID: jobStored, PipelineID: "pl-stored", ClusterID: "cl", Repository: "https://github.com/ivy/stored.git"},
			{ID: jobAbsent, PipelineID: "pl-absent", ClusterID: "cl", Repository: "https://github.com/ivy/absent.git"},
		} {
			store.AddJob(j)
		}
		secrets := &secret.Service{Values: store, Jobs: store, Meta: store, RepoTokens: app}
		Expect(secrets.Put(ctx, secret.Scope{Kind: secret.Pipeline, ID: "pl-stored"}, secret.GitHubToken, "a-stored-token")).To(Succeed())
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgesecrets.Register(router, edgesecrets.Options{Secrets: secrets, Log: log.Discard()})
	})

	It("answers a token narrowed to the job's repository and to reading its contents", func() {
		s, resp, err := get(jobSSH, jobSSH)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("Cache-Control")).To(Equal("no-store"))
		Expect(s.Key).To(Equal(secret.GitHubToken))
		Expect(gh.Grants()).To(Equal([]githubtest.Grant{
			{Token: s.Value, Installation: 42, Repositories: []string{"app"}, Permissions: map[string]string{"contents": "read"}},
		}))

		s, _, err = get(jobHTTPS, jobHTTPS)
		Expect(err).NotTo(HaveOccurred())
		Expect(gh.Grants()[1]).To(Equal(githubtest.Grant{Token: s.Value, Installation: 42, Repositories: []string{"lib"}, Permissions: map[string]string{"contents": "read"}}))
	})

	It("answers the secret a pipeline stores by that name, and mints nothing", func() {
		s, _, err := get(jobStored, jobStored)
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Value).To(Equal("a-stored-token"))
		Expect(gh.Grants()).To(BeEmpty())
	})

	It("answers none for a repository not on github.com, or one the app isn't installed on", func() {
		for _, j := range []string{jobElsewhere, jobAbsent} {
			_, resp, err := get(j, j)
			Expect(refused(resp, err)).To(Equal(http.StatusNotFound), j)
		}
		Expect(gh.Grants()).To(BeEmpty())
	})

	It("answers a job of another pipeline none for this one's repository", func() {
		_, resp, err := get(jobHTTPS, jobSSH)
		Expect(refused(resp, err)).To(Equal(http.StatusNotFound))
		Expect(gh.Grants()).To(BeEmpty())
	})

	It("answers 500, which the agent retries, when GitHub fails", func() {
		gh.Close()
		_, resp, err := get(jobSSH, jobSSH)
		Expect(refused(resp, err)).To(Equal(http.StatusInternalServerError))
	})
})
