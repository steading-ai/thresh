package webhook_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/api/webhook"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const secretValue = "it's a secret to everybody"

func sign(key string, body []byte) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

// pushBody is a push of commit c0ffee to ref of repo.
func pushBody(repo, ref string) []byte {
	return fmt.Appendf(nil, `{"ref":%q,"after":"c0ffee","deleted":false,"head_commit":{"message":"fix the thing"},
		"repository":{"full_name":%q,"clone_url":"https://github.com/%s.git","ssh_url":"git@github.com:%s.git","html_url":"https://github.com/%s"}}`,
		ref, repo, repo, repo, repo)
}

// pullBody is a pull request into ivy/app from a branch of headRepo.
func pullBody(action, headRepo string) []byte {
	return fmt.Appendf(nil, `{"action":%q,"number":42,"repository":{"full_name":"ivy/app","clone_url":"https://github.com/ivy/app.git"},
		"pull_request":{"title":"Make it better","head":{"sha":"abc123","ref":"feature","repo":{"full_name":%q,"clone_url":"https://github.com/%s.git"}},"base":{"ref":"main"}}}`,
		action, headRepo, headRepo)
}

var _ = Describe("verifying a delivery's signature", Label(testsupport.Unit, testsupport.Req(31)), func() {
	body := []byte(`{"zen":"Keep it logically awesome."}`)

	It("accepts the body's HMAC-SHA-256 under the secret", func() {
		Expect(webhook.Verify([]byte(secretValue), body, sign(secretValue, body))).To(BeTrue())
	})

	DescribeTable("refuses", func(key string, b []byte, signature string) {
		Expect(webhook.Verify([]byte(key), b, signature)).To(BeFalse())
	},
		Entry("a signature under another secret", secretValue, body, sign("another", body)),
		Entry("no signature", secretValue, body, ""),
		Entry("a body altered after signing", secretValue, []byte(`{"zen":"Keep it logically awesome!"}`), sign(secretValue, body)),
		Entry("a signature that isn't hex", secretValue, body, "sha256=not-hex"),
		Entry("GitHub's SHA-1 signature header's form", secretValue, body, strings.Replace(sign(secretValue, body), "sha256=", "sha1=", 1)),
		Entry("any signature when the secret is empty", "", body, sign("", body)),
	)
})

var _ = Describe("what a delivery builds", Label(testsupport.Unit, testsupport.Req(30)), func() {
	It("builds a push to a branch at its commit, with its head commit's message", func() {
		t, ok, err := webhook.Parse("push", pushBody("ivy/app", "refs/heads/main"))
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(t.Commit).To(Equal("c0ffee"))
		Expect(t.Branch).To(Equal("main"))
		Expect(t.Message).To(Equal("fix the thing"))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_PULL_REQUEST", "false"))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_PULL_REQUEST_BASE_BRANCH", ""))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_SOURCE", "webhook"))
		Expect(t.Repositories).To(ContainElements("https://github.com/ivy/app.git", "git@github.com:ivy/app.git"))
	})

	It("builds nothing for a tag push", func() {
		_, ok, err := webhook.Parse("push", pushBody("ivy/app", "refs/tags/v1.0.0"))
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	})

	It("builds nothing for a branch deleted", func() {
		_, ok, err := webhook.Parse("push", []byte(`{"ref":"refs/heads/gone","after":"0000000000000000000000000000000000000000","deleted":true,"repository":{"full_name":"ivy/app"}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	})

	DescribeTable("builds a pull request's head commit when it is", func(action string) {
		t, ok, err := webhook.Parse("pull_request", pullBody(action, "ivy/app"))
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(t.Commit).To(Equal("abc123"))
		Expect(t.Branch).To(Equal("feature"))
		Expect(t.Message).To(Equal("Make it better"))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_PULL_REQUEST", "42"))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "main"))
		Expect(t.Env).To(HaveKeyWithValue("BUILDKITE_PULL_REQUEST_REPO", "https://github.com/ivy/app.git"))
	},
		Entry("opened", "opened"), Entry("pushed to", "synchronize"), Entry("reopened", "reopened"),
	)

	DescribeTable("builds nothing for a pull request", func(body []byte) {
		_, ok, err := webhook.Parse("pull_request", body)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	},
		Entry("closed", pullBody("closed", "ivy/app")),
		Entry("labeled", pullBody("labeled", "ivy/app")),
		Entry("from a fork, whose code its author controls", pullBody("opened", "mallory/app")),
		Entry("whose head repository was deleted", []byte(`{"action":"synchronize","number":1,"repository":{"full_name":"ivy/app"},"pull_request":{"head":{"sha":"abc","ref":"x","repo":null},"base":{"ref":"main"}}}`)),
	)

	It("builds nothing for an event it doesn't build", func() {
		_, ok, err := webhook.Parse("issues", []byte(`{}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	})

	It("refuses a delivery that isn't JSON", func() {
		_, _, err := webhook.Parse("push", []byte(`not json`))
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("matching a pipeline's repository", Label(testsupport.Unit, testsupport.Req(30)), func() {
	DescribeTable("matches the same repository written as", func(pipelineRepo string) {
		Expect(webhook.SameRepository(pipelineRepo, "https://github.com/ivy/app.git", "git@github.com:ivy/app.git", "https://github.com/ivy/app")).To(BeTrue())
	},
		Entry("its clone URL", "https://github.com/ivy/app.git"),
		Entry("its URL without .git", "https://github.com/ivy/app"),
		Entry("scp's SSH form", "git@github.com:ivy/app.git"),
		Entry("an SSH URL", "ssh://git@github.com/ivy/app.git"),
		Entry("a git URL", "git://github.com/ivy/app.git"),
		Entry("another case, with a trailing slash", "https://GitHub.com/Ivy/App/"),
	)

	DescribeTable("doesn't match", func(pipelineRepo string) {
		Expect(webhook.SameRepository(pipelineRepo, "https://github.com/ivy/app.git", "git@github.com:ivy/app.git")).To(BeFalse())
	},
		Entry("another repository", "https://github.com/ivy/other.git"),
		Entry("another owner's repository of the same name", "https://github.com/mallory/app.git"),
		Entry("another host", "https://gitlab.com/ivy/app.git"),
		Entry("a pipeline with no repository", ""),
		Entry("a path that names no host", "/srv/git/app.git"),
	)
})

// fakeSecrets holds the webhook's secret, or none.
type fakeSecrets struct {
	value string
	err   error
	reads int
}

func (f *fakeSecrets) Get(_ context.Context, name string) (string, error) {
	f.reads++
	if name != webhook.SecretParameter {
		return "", fmt.Errorf("unexpected parameter %s", name)
	}
	if f.err != nil {
		return "", f.err
	}
	if f.value == "" {
		return "", secret.ErrNotFound
	}
	return f.value, nil
}

type fakePipelines struct {
	pipelines []config.Pipeline
	reads     int
}

func (f *fakePipelines) Pipelines(context.Context) ([]config.Pipeline, error) {
	f.reads++
	return f.pipelines, nil
}

// fakeReceipts keeps receipts in memory; a write is committed by the
// submitter that holds it.
type fakeReceipts struct {
	mu       sync.Mutex
	receipts map[idempotency.Key]idempotency.Receipt
}

type receiptWrite struct {
	key     idempotency.Key
	receipt idempotency.Receipt
}

func (f *fakeReceipts) Lookup(_ context.Context, k idempotency.Key) (idempotency.Receipt, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.receipts[k]
	return r, ok, nil
}

func (f *fakeReceipts) ReceiptWrite(k idempotency.Key, hash [32]byte, response []byte, expiresAt time.Time) (idempotency.Write, error) {
	return receiptWrite{k, idempotency.Receipt{Hash: hash, Response: response, ExpiresAt: expiresAt}}, nil
}

// commit writes w's receipt unless one exists, as the store's conditional
// put does, failing the submission that holds it.
func (f *fakeReceipts) commit(w receiptWrite) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.receipts[w.key]; ok {
		return errors.New("transaction cancelled: the receipt exists")
	}
	f.receipts[w.key] = w.receipt
	return nil
}

// fakeSubmitter creates builds, committing each one's receipt with it.
type fakeSubmitter struct {
	receipts    *fakeReceipts
	submissions []build.Submission
	// refuse, when set, refuses every submission with it.
	refuse error
	n      uint64
}

func (f *fakeSubmitter) Submit(_ context.Context, s build.Submission) (build.Submitted, error) {
	f.submissions = append(f.submissions, s)
	if f.refuse != nil {
		return build.Submitted{}, f.refuse
	}
	f.n++
	id := fmt.Sprintf("build-%d", f.n)
	w, err := s.Receipt(build.Created{Build: build.NewBuild{ID: id}, Number: f.n})
	if err != nil {
		return build.Submitted{}, err
	}
	if err := f.receipts.commit(w.(receiptWrite)); err != nil {
		return build.Submitted{}, err
	}
	return build.Submitted{BuildID: id, Number: f.n}, nil
}

var _ = Describe("the webhook receiver", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var (
		secrets   *fakeSecrets
		pipelines *fakePipelines
		receipts  *fakeReceipts
		submitter *fakeSubmitter
		h         *webhook.Handler
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		secrets = &fakeSecrets{value: secretValue}
		pipelines = &fakePipelines{pipelines: []config.Pipeline{
			{ID: "p1", Slug: "app", Repository: "git@github.com:ivy/app.git"},
			{ID: "p2", Slug: "app-docs", Repository: "https://github.com/ivy/app"},
			{ID: "p3", Slug: "other", Repository: "https://github.com/ivy/other.git"},
		}}
		receipts = &fakeReceipts{receipts: map[idempotency.Key]idempotency.Receipt{}}
		submitter = &fakeSubmitter{receipts: receipts}
		h = &webhook.Handler{Secrets: secrets, Pipelines: pipelines, Submitter: submitter, Receipts: receipts}
	})

	deliver := func(event, delivery string, body []byte, signature string) (*httptest.ResponseRecorder, webhook.Response) {
		req := httptest.NewRequest(http.MethodPost, webhook.Path, strings.NewReader(string(body)))
		req.Header.Set("X-GitHub-Event", event)
		req.Header.Set("X-GitHub-Delivery", delivery)
		if signature != "" {
			req.Header.Set("X-Hub-Signature-256", signature)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var resp webhook.Response
		if rec.Code == http.StatusAccepted {
			Expect(json.Unmarshal(rec.Body.Bytes(), &resp)).To(Succeed())
		}
		return rec, resp
	}

	It("submits a push's build of each pipeline of its repository, and no other", func() {
		body := pushBody("ivy/app", "refs/heads/main")
		rec, resp := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds).To(ConsistOf(
			webhook.Built{PipelineSlug: "app", BuildID: "build-1", Number: 1},
			webhook.Built{PipelineSlug: "app-docs", BuildID: "build-2", Number: 2},
		))
		Expect(submitter.submissions).To(HaveLen(2))
		s := submitter.submissions[0]
		Expect(s.Commit).To(Equal("c0ffee"))
		Expect(s.Branch).To(Equal("main"))
		Expect(s.Message).To(Equal("fix the thing"))
		Expect(s.Source).To(Equal(build.SourceWebhook), "so its state is reported to GitHub")
	})

	It("answers a redelivery with the builds the first delivery submitted, submitting none", func() {
		body := pushBody("ivy/app", "refs/heads/main")
		_, first := deliver("push", "d-1", body, sign(secretValue, body))
		rec, again := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(again).To(Equal(first))
		Expect(submitter.submissions).To(HaveLen(2))
	})

	It("submits again for another delivery of the same push", func() {
		body := pushBody("ivy/app", "refs/heads/main")
		deliver("push", "d-1", body, sign(secretValue, body))
		deliver("push", "d-2", body, sign(secretValue, body))
		Expect(submitter.submissions).To(HaveLen(4))
	})

	It("answers a submission that lost to a concurrent delivery's from the winner's receipt", func() {
		body := pushBody("ivy/app", "refs/heads/main")
		// Another delivery of d-1 committed p1's receipt after this one
		// looked: the submission's transaction fails on it.
		winner := webhook.Built{PipelineSlug: "app", BuildID: "won", Number: 7}
		won, err := json.Marshal(winner)
		Expect(err).NotTo(HaveOccurred())
		pipelines.pipelines = pipelines.pipelines[:1]
		submitter.refuse = errors.New("transaction cancelled")
		h.Receipts = &racing{fakeReceipts: receipts, after: idempotency.Receipt{Hash: sha256.Sum256(body), Response: won}}
		rec, resp := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds).To(ConsistOf(winner))
	})

	It("refuses an unsigned or wrongly signed delivery, reading no state", func() {
		body := pushBody("ivy/app", "refs/heads/main")
		rec, _ := deliver("push", "d-1", body, "")
		Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		rec, _ = deliver("push", "d-1", body, sign("guess", body))
		Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		Expect(pipelines.reads).To(BeZero())
		Expect(receipts.receipts).To(BeEmpty())
	})

	It("refuses every delivery while the secret isn't set", func() {
		secrets.value = ""
		body := pushBody("ivy/app", "refs/heads/main")
		rec, _ := deliver("push", "d-1", body, sign("", body))
		Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		Expect(pipelines.reads).To(BeZero())
	})

	It("fails, for GitHub to redeliver, when the secret can't be read", func() {
		secrets.err = errors.New("throttled")
		body := pushBody("ivy/app", "refs/heads/main")
		rec, _ := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusInternalServerError))
	})

	It("answers a ping with no build", func() {
		body := []byte(`{"zen":"Design for failure."}`)
		rec, _ := deliver("ping", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(submitter.submissions).To(BeEmpty())
	})

	It("accepts an event it doesn't build, and one of a repository with no pipeline, with no build", func() {
		body := []byte(`{"action":"opened"}`)
		rec, resp := deliver("issues", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds).To(BeEmpty())
		body = pushBody("ivy/unknown", "refs/heads/main")
		rec, resp = deliver("push", "d-2", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds).To(BeEmpty())
		Expect(submitter.submissions).To(BeEmpty())
	})

	It("reports a pipeline that refuses the build and accepts the delivery, since redelivering can't help", func() {
		submitter.refuse = &build.Unsupported{Path: "steps[0]", Reason: "group steps aren't supported"}
		body := pushBody("ivy/app", "refs/heads/main")
		rec, resp := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds).To(HaveLen(2))
		Expect(resp.Builds[0].Error).To(ContainSubstring("group steps"))
	})

	It("reports a pipeline deleted since it was listed, and accepts the delivery", func() {
		submitter.refuse = fmt.Errorf("pipeline %q: %w", "app", config.ErrNotFound)
		body := pushBody("ivy/app", "refs/heads/main")
		rec, resp := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusAccepted))
		Expect(resp.Builds[0].Error).To(ContainSubstring("not found"))
	})

	It("keeps a delivery's receipts past GitHub's three days of redelivery", func() {
		now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
		h.Now = func() time.Time { return now }
		body := pushBody("ivy/app", "refs/heads/main")
		deliver("push", "d-1", body, sign(secretValue, body))
		for _, r := range receipts.receipts {
			Expect(r.ExpiresAt).To(BeTemporally(">", now.Add(72*time.Hour)))
		}
	})

	It("fails, for GitHub to redeliver, when a build can't be written", func() {
		submitter.refuse = errors.New("throttled")
		body := pushBody("ivy/app", "refs/heads/main")
		rec, _ := deliver("push", "d-1", body, sign(secretValue, body))
		Expect(rec.Code).To(Equal(http.StatusInternalServerError))
	})

	It("refuses a method other than POST", func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, webhook.Path, nil))
		Expect(rec.Code).To(Equal(http.StatusMethodNotAllowed))
	})
})

// racing is a receipt store whose first lookup finds nothing and whose
// later ones find after, as when a concurrent delivery commits between
// them.
type racing struct {
	*fakeReceipts
	after   idempotency.Receipt
	lookups int
}

func (r *racing) Lookup(_ context.Context, _ idempotency.Key) (idempotency.Receipt, bool, error) {
	r.lookups++
	if r.lookups == 1 {
		return idempotency.Receipt{}, false, nil
	}
	return r.after, true, nil
}
