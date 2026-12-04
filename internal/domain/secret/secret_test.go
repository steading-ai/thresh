package secret_test

import (
	"context"
	"errors"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/secret/secrettest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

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
	)

	BeforeEach(func() {
		ctx = context.Background()
		store = secrettest.NewStore()
		store.AddJob(secret.Job{ID: "ja", PipelineID: "pl-a", ClusterID: "cl-a"})
		store.AddJob(secret.Job{ID: "jb", PipelineID: "pl-b", ClusterID: "cl-a"})
		svc = &secret.Service{Values: store, Jobs: store}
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

	It("creates a key only when it isn't set, and updates one only when it is", func() {
		Expect(svc.Update(ctx, clA, "K", "one")).To(MatchError(secret.ErrNotFound))
		Expect(svc.Create(ctx, clA, "K", "one")).To(Succeed())
		Expect(svc.Create(ctx, clA, "k", "two")).To(MatchError(secret.ErrExists))
		Expect(svc.Update(ctx, clA, "k", "two")).To(Succeed())
		Expect(store.Names()).To(Equal(map[string]string{"/thresh/secrets/cluster/cl-a/K": "two"}))
	})

	It("takes the limits themselves, and deletes a key whether or not it is there", func() {
		Expect(svc.Put(ctx, clA, strings.Repeat("K", 255), strings.Repeat("v", secret.MaxValue))).To(Succeed())
		Expect(svc.Delete(ctx, clA, strings.Repeat("k", 255))).To(Succeed())
		Expect(svc.Delete(ctx, clA, "NEVER_SET")).To(Succeed())
		Expect(store.Names()).To(BeEmpty())
	})
})
