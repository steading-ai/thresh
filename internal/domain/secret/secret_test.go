package secret_test

import (
	"context"
	"errors"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/secret/secrettest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// t0 is the specs' clock.
var t0 time.Time

// sentinel is a value no message has a reason to contain.
const sentinel = "s3nt1nel-Qx9"

var _ = Describe("Secrets", Label(testsupport.Unit, testsupport.Req(7), testsupport.Op("secrets.get")), func() {
	var (
		ctx   context.Context
		store *secrettest.Store
		svc   *secret.Service
		clA   = secret.Scope{Kind: secret.Cluster, ID: "cl-a"}
		plA   = secret.Scope{Kind: secret.Pipeline, ID: "pl-a"}
		plB   = secret.Scope{Kind: secret.Pipeline, ID: "pl-b"}
		clB   = secret.Scope{Kind: secret.Cluster, ID: "cl-b"}
	)

	BeforeEach(func() {
		ctx = context.Background()
		t0 = time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)
		store = secrettest.NewStore()
		store.AddJob(secret.Job{ID: "ja", PipelineID: "pl-a", ClusterID: "cl-a"})
		store.AddJob(secret.Job{ID: "jb", PipelineID: "pl-b", ClusterID: "cl-a"})
		svc = &secret.Service{Values: store, Jobs: store, Meta: store, Now: func() time.Time { return t0 }}
	})

	It("keeps a secret as an SSM SecureString name under its scope, its key in upper case", func() {
		Expect(svc.Put(ctx, clA, "deploy_key", "s3cr3t")).To(Succeed())
		Expect(store.Names()).To(Equal(map[string]string{"/thresh/secrets/cluster/cl-a/DEPLOY_KEY": "s3cr3t"}))
	})

	It("reads a job's cluster's secret by any spelling of its key, echoing the spelling asked for", func() {
		Expect(svc.Put(ctx, clA, "DEPLOY_KEY", "s3cr3t")).To(Succeed())
		s, err := svc.ForJob(ctx, "ja", "ja", "deploy_Key")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Key).To(Equal("deploy_Key"))
		Expect(s.Value).To(Equal("s3cr3t"))
		again, err := svc.ForJob(ctx, "jb", "jb", "DEPLOY_KEY")
		Expect(err).NotTo(HaveOccurred())
		Expect(again.UUID).To(Equal(s.UUID))
		Expect(s.UUID).To(MatchRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`))
	})

	It("prefers the job's pipeline's secret to its cluster's of the same key", func() {
		Expect(svc.Put(ctx, clA, "TOKEN", "cluster")).To(Succeed())
		Expect(svc.Put(ctx, plA, "TOKEN", "pipeline")).To(Succeed())
		s, err := svc.ForJob(ctx, "ja", "ja", "TOKEN")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Value).To(Equal("pipeline"))
		s, err = svc.ForJob(ctx, "jb", "jb", "TOKEN")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Value).To(Equal("cluster"))
	})

	Describe("negative authorization", Label(testsupport.Req(25)), func() {
		It("refuses another pipeline's secret exactly as it refuses a missing one", func() {
			Expect(svc.Put(ctx, plB, "B_ONLY", "b")).To(Succeed())
			_, denied := svc.ForJob(ctx, "ja", "ja", "B_ONLY")
			_, missing := svc.ForJob(ctx, "ja", "ja", "NO_SUCH_KEY")
			Expect(denied).To(MatchError(secret.ErrUnavailable))
			Expect(missing).To(MatchError(secret.ErrUnavailable))
			Expect(denied.Error()).To(Equal(missing.Error()))
		})

		It("refuses a read of another job's secrets, an unknown job, and a key no secret may have", func() {
			Expect(svc.Put(ctx, clA, "DEPLOY_KEY", "s3cr3t")).To(Succeed())
			for _, c := range [][3]string{{"ja", "jb", "DEPLOY_KEY"}, {"gone", "gone", "DEPLOY_KEY"}, {"ja", "ja", "../cl-a/DEPLOY_KEY"}, {"ja", "ja", ""}} {
				_, err := svc.ForJob(ctx, c[0], c[1], c[2])
				Expect(err).To(MatchError(secret.ErrUnavailable), "%v", c)
			}
		})
	})

	It("passes on a store failure, which is retryable, without its value", func() {
		Expect(svc.Put(ctx, clA, "DEPLOY_KEY", "s3cr3t")).To(Succeed())
		store.Fail = errors.New("throttled")
		_, err := svc.ForJob(ctx, "ja", "ja", "DEPLOY_KEY")
		Expect(err).To(MatchError("throttled"))
		Expect(err).NotTo(MatchError(secret.ErrUnavailable))
	})

	DescribeTable("refuses a secret that breaks Buildkite's documented limits (Q-012-01)",
		func(scope secret.Scope, key, value string) {
			err := svc.Put(ctx, scope, key, value)
			Expect(err).To(MatchError(secret.ErrInvalid))
			if value != "" {
				Expect(err.Error()).NotTo(ContainSubstring(value))
			}
			Expect(store.Names()).To(BeEmpty())
		},
		Entry("a key with other characters", clA, "DEPLOY-KEY", sentinel),
		Entry("a key over 255 characters", clA, strings.Repeat("K", 256), sentinel),
		Entry("a key starting with buildkite", clA, "BuildKite_TOKEN", sentinel),
		Entry("a key starting with bk", clA, "BK_TOKEN", sentinel),
		Entry("an empty value", clA, "K", ""),
		Entry("a value over 32 KiB", clA, "K", strings.Repeat(sentinel, secret.MaxValue+1)),
		Entry("a value that isn't UTF-8", clA, "K", "s3cr3t\xff"),
		Entry("an unknown kind of scope", secret.Scope{Kind: "org", ID: "x"}, "K", sentinel),
		Entry("a scope ID with a slash", secret.Scope{Kind: secret.Cluster, ID: "a/b"}, "K", sentinel),
	)

	It("creates a key only when it isn't set, and updates one only when it is, each with its receipt", Label(testsupport.Req(31)), func() {
		_, err := svc.Update(ctx, clA, "K", "one", nil)
		Expect(err).To(MatchError(secret.ErrNotFound))
		var receipted []secret.Info
		rcpt := func(i secret.Info) (idempotency.Write, error) {
			receipted = append(receipted, i)
			return i.Key, nil
		}
		created, err := svc.Create(ctx, clA, "k", "one", rcpt)
		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(Equal(secret.Info{Scope: clA, Key: "K", CreatedAt: t0, UpdatedAt: t0}))
		_, err = svc.Create(ctx, clA, "K", "two", nil)
		Expect(err).To(MatchError(secret.ErrExists))
		t0 = t0.Add(time.Hour)
		updated, err := svc.Update(ctx, clA, "k", "two", rcpt)
		Expect(err).NotTo(HaveOccurred())
		Expect(updated).To(Equal(secret.Info{Scope: clA, Key: "K", CreatedAt: t0.Add(-time.Hour), UpdatedAt: t0}))
		Expect(receipted).To(Equal([]secret.Info{created, updated}))
		Expect(store.Receipts(clA, "K")).To(Equal(2))
		Expect(store.Names()).To(Equal(map[string]string{"/thresh/secrets/cluster/cl-a/K": "two"}))
		got, err := svc.Get(ctx, clA, "k")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(updated))
	})

	It("lists a scope's secrets by key, including one whose write never finished, so no value is readable unlisted", Label(testsupport.Req(27), testsupport.Req(31)), func() {
		Expect(svc.Put(ctx, clA, "B", "b")).To(Succeed())
		Expect(svc.Put(ctx, plA, "OTHER", "o")).To(Succeed())
		store.Fail = errors.New("ssm: throttled")
		_, err := svc.Create(ctx, clA, "A", "a", nil)
		Expect(err).To(MatchError(store.Fail))
		store.Fail = nil
		list, err := svc.List(ctx, clA)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(Equal([]secret.Info{{Scope: clA, Key: "A", CreatedAt: t0}, {Scope: clA, Key: "B", CreatedAt: t0, UpdatedAt: t0}}))

		By("creating the key whose write never finished, which takes it over")
		created, err := svc.Create(ctx, clA, "A", "a", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(created.UpdatedAt).To(Equal(t0))
	})

	It("refuses to create over a value it has no finished record of, keeping the value and listing its key for Update", Label(testsupport.Req(27), testsupport.Req(31)), func() {
		Expect(store.Put(ctx, secret.Name(clA, "OLD"), "kept")).To(Succeed())
		_, err := svc.Create(ctx, clA, "old", "new", nil)
		Expect(err).To(MatchError(secret.ErrExists))
		Expect(store.Names()).To(HaveKeyWithValue(secret.Name(clA, "OLD"), "kept"))
		list, err := svc.List(ctx, clA)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(Equal([]secret.Info{{Scope: clA, Key: "OLD", CreatedAt: t0}}))
		_, err = svc.Update(ctx, clA, "OLD", "new", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(store.Names()).To(HaveKeyWithValue(secret.Name(clA, "OLD"), "new"))
	})

	It("refuses the second of two creates that both begin before either finishes", Label(testsupport.Req(31)), func() {
		var second error
		store.BeforeWritten = func() {
			store.BeforeWritten = nil
			_, second = svc.Create(ctx, clA, "K", "two", nil)
		}
		_, err := svc.Create(ctx, clA, "K", "one", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(second).To(MatchError(secret.ErrExists))
		Expect(store.Names()).To(Equal(map[string]string{secret.Name(clA, "K"): "one"}))
	})

	DescribeTable("leaves no value unlisted when a delete removes the record between a write's value and its record",
		Label(testsupport.Req(27)),
		func(write func() error) {
			Expect(svc.Put(ctx, clB, "SEED", "s")).To(Succeed())
			store.BeforeWritten = func() {
				store.BeforeWritten = nil
				Expect(svc.Delete(ctx, clA, "K", nil)).To(Succeed())
			}
			Expect(write()).To(MatchError(secret.ErrNotFound))
			Expect(store.Names()).NotTo(HaveKey(secret.Name(clA, "K")))
			list, err := svc.List(ctx, clA)
			Expect(err).NotTo(HaveOccurred())
			Expect(list).To(BeEmpty())
		},
		Entry("Create", func() error { _, err := svc.Create(ctx, clA, "K", "v", nil); return err }),
		Entry("Update", func() error {
			hook := store.BeforeWritten
			store.BeforeWritten = nil
			_, err := svc.Create(ctx, clA, "K", "v", nil)
			Expect(err).NotTo(HaveOccurred())
			store.BeforeWritten = hook
			_, err = svc.Update(ctx, clA, "K", "w", nil)
			return err
		}),
		Entry("Put", func() error { return svc.Put(ctx, clA, "K", "v") }),
	)

	It("takes the limits themselves, and deletes a key's value and record, answering ErrNotFound for one with none", func() {
		Expect(svc.Put(ctx, clA, strings.Repeat("K", 255), strings.Repeat("v", secret.MaxValue))).To(Succeed())
		receipted := 0
		Expect(svc.Delete(ctx, clA, strings.Repeat("k", 255), func() (idempotency.Write, error) { receipted++; return "r", nil })).To(Succeed())
		Expect(receipted).To(Equal(1))
		Expect(svc.Delete(ctx, clA, "NEVER_SET", nil)).To(MatchError(secret.ErrNotFound))
		Expect(store.Names()).To(BeEmpty())
		list, err := svc.List(ctx, clA)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(BeEmpty())
	})
})

var _ = Describe("a repository on github.com", Label(testsupport.Unit, testsupport.Req(24)), func() {
	DescribeTable("names its owner and repository, in every form a pipeline's repository takes",
		func(url, owner, name string) {
			o, n, ok := secret.GitHubRepo(url)
			Expect(ok).To(BeTrue(), url)
			Expect([]string{o, n}).To(Equal([]string{owner, name}))
		},
		Entry("HTTPS", "https://github.com/ivy/containerfiles", "ivy", "containerfiles"),
		Entry("HTTPS with .git", "https://github.com/ivy/containerfiles.git", "ivy", "containerfiles"),
		Entry("HTTPS with a trailing slash", "https://github.com/steading-ai/thresh/", "steading-ai", "thresh"),
		Entry("scp-like SSH", "git@github.com:ivy/containerfiles.git", "ivy", "containerfiles"),
		Entry("SSH", "ssh://git@github.com/ivy/containerfiles.git", "ivy", "containerfiles"),
		Entry("a host in capitals", "https://GitHub.com/ivy/dots.files.git", "ivy", "dots.files"),
	)

	DescribeTable("names nothing for any other",
		func(url string) {
			_, _, ok := secret.GitHubRepo(url)
			Expect(ok).To(BeFalse(), url)
		},
		Entry("another host", "https://gitlab.com/ivy/containerfiles.git"),
		Entry("a host that only starts with github.com", "https://github.com.evil.example/ivy/x.git"),
		Entry("a path deeper than a repository", "https://github.com/ivy/x/tree/main"),
		Entry("plain HTTP", "http://github.com/ivy/x.git"),
		Entry("credentials in the URL", "https://token@github.com/ivy/x.git"),
		Entry("a dot-dot repository", "https://github.com/ivy/.."),
		Entry("a local path", "/srv/git/x.git"),
		Entry("nothing", ""),
	)
})

var _ = Describe("reading GITHUB_TOKEN", Label(testsupport.Unit, testsupport.Req(7), testsupport.Req(24), testsupport.Op("secrets.get")), func() {
	var (
		store  *secrettest.Store
		minted []string
		svc    *secret.Service
	)
	BeforeEach(func() {
		store = secrettest.NewStore()
		minted = nil
		store.AddJob(secret.Job{ID: "j", PipelineID: "p", ClusterID: "c", Repository: "https://github.com/ivy/app.git"})
		svc = &secret.Service{Values: store, Jobs: store, Meta: store, RepoTokens: tokensFunc(func(_ context.Context, owner, name string) (string, error) {
			minted = append(minted, owner+"/"+name)
			return "ghs_minted", nil
		})}
	})

	It("mints for the job's repository whatever case the key is asked in", func(ctx SpecContext) {
		s, err := svc.ForJob(ctx, "j", "j", "github_token")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Key).To(Equal("github_token"))
		Expect(s.Value).To(Equal("ghs_minted"))
		Expect(minted).To(Equal([]string{"ivy/app"}))
	})

	It("prefers a cluster's stored secret too", func(ctx SpecContext) {
		Expect(svc.Put(ctx, secret.Scope{Kind: secret.Cluster, ID: "c"}, secret.GitHubToken, "from-cluster")).To(Succeed())
		s, err := svc.ForJob(ctx, "j", "j", secret.GitHubToken)
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Value).To(Equal("from-cluster"))
		Expect(minted).To(BeEmpty())
	})

	It("mints nothing without a GitHub App, or for another key", func(ctx SpecContext) {
		_, err := svc.ForJob(ctx, "j", "j", "OTHER_TOKEN")
		Expect(err).To(MatchError(secret.ErrUnavailable))
		svc.RepoTokens = nil
		_, err = svc.ForJob(ctx, "j", "j", secret.GitHubToken)
		Expect(err).To(MatchError(secret.ErrUnavailable))
		Expect(minted).To(BeEmpty())
	})
})

// tokensFunc is a secret.RepoTokens of a function.
type tokensFunc func(ctx context.Context, owner, name string) (string, error)

func (f tokensFunc) ContentsToken(ctx context.Context, owner, name string) (string, error) {
	return f(ctx, owner, name)
}
