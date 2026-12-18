package github_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/github"
	"github.com/steading-ai/thresh/internal/adapters/github/githubtest"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("posting commit statuses as a GitHub App", Label(testsupport.Unit, testsupport.Req(20)), func() {
	var (
		key *rsa.PrivateKey
		gh  *githubtest.Server
		app *github.App
	)
	repo := status.Repo{Owner: "ivy", Name: "app"}
	pending := status.Status{State: status.Pending, Description: "Scheduled", Context: "thresh/app"}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		var err error
		key, err = rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).NotTo(HaveOccurred())
		gh = githubtest.New("1234", &key.PublicKey, map[string]int64{"ivy/app": 42})
		DeferCleanup(gh.Close)
		app = &github.App{ID: "1234", Key: key, BaseURL: gh.URL, HTTP: gh.Client()}
	})

	It("posts a status at the commit, with a token of the repository's installation", func(ctx SpecContext) {
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed())
		Expect(gh.Statuses()).To(Equal([]githubtest.Posted{{Repo: "ivy/app", SHA: "c0ffee", State: "pending", Description: "Scheduled", Context: "thresh/app"}}))
	})

	It("mints one token for many statuses while it lasts", func(ctx SpecContext) {
		for range 3 {
			Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed())
		}
		Expect(gh.Minted()).To(Equal(1))
	})

	It("mints another when the token is about to expire", func(ctx SpecContext) {
		now := time.Now()
		app.Now = func() time.Time { return now }
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed())
		now = now.Add(56 * time.Minute)
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed())
		Expect(gh.Minted()).To(Equal(2))
	})

	It("fails a post GitHub refuses, and mints a new token after a revoked one", func(ctx SpecContext) {
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed())
		gh.Revoke()
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(MatchError(ContainSubstring("HTTP 401")))
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(Succeed(), "the reactor's redelivery retries it with a new token")
		Expect(gh.Minted()).To(Equal(2))
	})

	It("fails, for the record to be redelivered, when GitHub is failing", func(ctx SpecContext) {
		gh.Fail = http.StatusBadGateway
		err := app.CreateStatus(ctx, repo, "c0ffee", pending)
		Expect(err).To(MatchError(ContainSubstring("HTTP 502")))
		Expect(err).NotTo(MatchError(status.ErrRefused), "a retry may pass")
	})

	DescribeTable("marks a status GitHub will never accept as refused", func(code int) {
		gh.Fail = code
		Expect(app.CreateStatus(context.Background(), repo, "c0ffee", pending)).To(MatchError(status.ErrRefused))
	},
		Entry("without permission", http.StatusForbidden),
		Entry("for a commit the repository hasn't", http.StatusNotFound),
		Entry("past the commit's limit of statuses", http.StatusUnprocessableEntity),
	)

	DescribeTable("retries a 403 that is GitHub's rate limit", func(header http.Header) {
		gh.Fail, gh.FailHeader = http.StatusForbidden, header
		err := app.CreateStatus(context.Background(), repo, "c0ffee", pending)
		Expect(err).To(MatchError(ContainSubstring("HTTP 403")))
		Expect(err).NotTo(MatchError(status.ErrRefused))
	},
		Entry("the primary limit, spent", http.Header{"X-Ratelimit-Remaining": {"0"}}),
		Entry("a secondary limit, with its wait", http.Header{"Retry-After": {"60"}}),
	)

	It("marks a repository the app isn't installed on as refused", func(ctx SpecContext) {
		err := app.CreateStatus(ctx, status.Repo{Owner: "ivy", Name: "other"}, "c0ffee", pending)
		Expect(err).To(MatchError(ContainSubstring("isn't installed on ivy/other")))
		Expect(err).To(MatchError(status.ErrRefused))
		Expect(gh.Statuses()).To(BeEmpty())
	})

	It("gives up on a GitHub that doesn't answer, within its timeout", func(ctx SpecContext) {
		gh.Hang = true
		app.Timeout = 200 * time.Millisecond
		start := time.Now()
		err := app.CreateStatus(ctx, repo, "c0ffee", pending)
		Expect(err).To(HaveOccurred())
		Expect(err).NotTo(MatchError(status.ErrRefused))
		Expect(time.Since(start)).To(BeNumerically("<", 2*time.Second))
	})

	It("is refused with another app's key", func(ctx SpecContext) {
		other, err := rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).NotTo(HaveOccurred())
		app.Key = other
		Expect(app.CreateStatus(ctx, repo, "c0ffee", pending)).To(MatchError(ContainSubstring("HTTP 401")))
	})

	DescribeTable("reads the app's private key", func(block func(*rsa.PrivateKey) *pem.Block) {
		parsed, err := github.ParseKey(string(pem.EncodeToMemory(block(key))))
		Expect(err).NotTo(HaveOccurred())
		Expect(parsed.Equal(key)).To(BeTrue())
	},
		Entry("as GitHub issues it, PKCS #1", func(k *rsa.PrivateKey) *pem.Block {
			return &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)}
		}),
		Entry("as PKCS #8", func(k *rsa.PrivateKey) *pem.Block {
			b, err := x509.MarshalPKCS8PrivateKey(k)
			Expect(err).NotTo(HaveOccurred())
			return &pem.Block{Type: "PRIVATE KEY", Bytes: b}
		}),
	)

	It("refuses a key that isn't PEM", func() {
		_, err := github.ParseKey("not a key")
		Expect(err).To(MatchError(ContainSubstring("isn't PEM")))
	})
})

var _ = Describe("minting a token that reads one repository", Label(testsupport.Unit, testsupport.Req(24)), func() {
	var (
		key *rsa.PrivateKey
		gh  *githubtest.Server
		app *github.App
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		var err error
		key, err = rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).NotTo(HaveOccurred())
		gh = githubtest.New("1234", &key.PublicKey, map[string]int64{"ivy/app": 42, "ivy/lib": 42})
		DeferCleanup(gh.Close)
		app = &github.App{ID: "1234", Key: key, BaseURL: gh.URL, HTTP: gh.Client()}
	})

	It("narrows each token to the repository and to reading its contents, minting one per call", func(ctx SpecContext) {
		first, err := app.ContentsToken(ctx, "ivy", "app")
		Expect(err).NotTo(HaveOccurred())
		second, err := app.ContentsToken(ctx, "ivy", "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(second).NotTo(Equal(first))
		Expect(gh.Grants()).To(Equal([]githubtest.Grant{
			{Token: first, Installation: 42, Repositories: []string{"app"}, Permissions: map[string]string{"contents": "read"}},
			{Token: second, Installation: 42, Repositories: []string{"app"}, Permissions: map[string]string{"contents": "read"}},
		}))
	})

	It("keeps a status's token, which the installation's whole grant mints, apart from a checkout's", func(ctx SpecContext) {
		tok, err := app.ContentsToken(ctx, "ivy", "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(app.CreateStatus(ctx, status.Repo{Owner: "ivy", Name: "app"}, "c0ffee", status.Status{State: status.Pending, Context: "thresh/app"})).To(Succeed())
		grants := gh.Grants()
		Expect(grants).To(HaveLen(2))
		Expect(grants[1].Token).NotTo(Equal(tok))
		Expect(grants[1].Repositories).To(BeEmpty())
	})

	DescribeTable("answers a token GitHub refuses for good as unavailable, and one it may give later as an error",
		func(ctx SpecContext, code int, header http.Header, unavailable bool) {
			gh.FailMint, gh.FailHeader = code, header
			_, err := app.ContentsToken(ctx, "ivy", "app")
			Expect(err).To(HaveOccurred())
			Expect(errors.Is(err, secret.ErrUnavailable)).To(Equal(unavailable), "%v", err)
		},
		Entry("a permission the app isn't granted", http.StatusUnprocessableEntity, nil, true),
		Entry("forbidden", http.StatusForbidden, nil, true),
		Entry("the rate limit, as 403", http.StatusForbidden, http.Header{"X-Ratelimit-Remaining": {"0"}}, false),
		Entry("a secondary rate limit", http.StatusForbidden, http.Header{"Retry-After": {"60"}}, false),
		Entry("GitHub failing", http.StatusBadGateway, nil, false),
	)

	It("answers a repository the app isn't installed on as unavailable", func(ctx SpecContext) {
		_, err := app.ContentsToken(ctx, "ivy", "other")
		Expect(err).To(MatchError(secret.ErrUnavailable))
		Expect(gh.Grants()).To(BeEmpty())
	})

	It("loads the app's private key once, from the parameter it names", func(ctx SpecContext) {
		pemText := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
		var asked []string
		loaded, err := github.Load(ctx, "1234", "/thresh/github/app-private-key", func(_ context.Context, name string) (string, error) {
			asked = append(asked, name)
			return pemText, nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(asked).To(Equal([]string{"/thresh/github/app-private-key"}))
		Expect(loaded.ID).To(Equal("1234"))
		Expect(loaded.Key.Equal(key)).To(BeTrue())
	})
})
