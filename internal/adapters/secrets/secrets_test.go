package secrets_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/secrets"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/secret/secrettest"
	"github.com/steading-ai/thresh/internal/edge"
	edgesecrets "github.com/steading-ai/thresh/internal/edge/secrets"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// sentinel is the secret value every spec stores; no log line may carry
// it.
const sentinel = "s3nt1nel-value-Qx9"

var _ = Describe("Secrets in SSM Parameter Store", Ordered, Label(testsupport.Integration, testsupport.Req(7), testsupport.Op("secrets.get")), func() {
	var (
		client *ssm.Client
		store  secrets.Store
		// scope is a cluster of this run's own, so runs don't share names.
		scope secret.Scope
	)

	BeforeAll(func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		client = ssm.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
		store = secrets.Store{SSM: client}
		scope = secret.Scope{Kind: secret.Cluster, ID: testkit.RunName("cl")}
	})

	It("stores a value as a standard SecureString, replaces it, reads it decrypted, and deletes it", func(ctx SpecContext) {
		name := secret.Name(scope, "DEPLOY_KEY")
		Expect(store.Put(ctx, name, "first")).To(Succeed())
		Expect(store.Put(ctx, name, sentinel)).To(Succeed())
		out, err := client.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name)})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Parameter.Type).To(Equal(types.ParameterTypeSecureString))
		Expect(*out.Parameter.Value).NotTo(Equal(sentinel), "a read without decryption shows the ciphertext")
		v, err := store.Get(ctx, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(Equal(sentinel))

		Expect(store.Create(ctx, name, "again")).To(MatchError(secret.ErrExists))

		Expect(store.Delete(ctx, name)).To(Succeed())
		Expect(store.Delete(ctx, name)).To(Succeed())
		_, err = store.Get(ctx, name)
		Expect(err).To(MatchError(secret.ErrNotFound))
		Expect(err.Error()).NotTo(ContainSubstring(sentinel))
	})

	It("lists a cluster's secret keys, and none of another's or a pipeline's", Label(testsupport.Req(30)), func(ctx SpecContext) {
		other := secret.Scope{Kind: secret.Cluster, ID: scope.ID + "x"}
		pipeline := secret.Scope{Kind: secret.Pipeline, ID: scope.ID}
		for _, n := range []string{secret.Name(scope, "B_KEY"), secret.Name(scope, "A_KEY"), secret.Name(other, "OTHER"), secret.Name(pipeline, "PIPE")} {
			Expect(store.Put(ctx, n, sentinel)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(store.Delete(ctx, n)).To(Succeed()) })
		}
		Expect(store.ClusterKeys(ctx, scope.ID)).To(Equal([]string{"A_KEY", "B_KEY"}))
		Expect(store.ClusterKeys(ctx, "none-"+scope.ID)).To(BeEmpty())
	})

	It("stores a value of the largest size a secret takes", func(ctx SpecContext) {
		name := secret.Name(scope, "LARGEST")
		Expect(store.Create(ctx, name, strings.Repeat("v", secret.MaxValue))).To(Succeed())
		v, err := store.Get(ctx, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(HaveLen(secret.MaxValue))
		Expect(store.Delete(ctx, name)).To(Succeed())
	})

	It("writes no secret value or token to Thresh's logs while serving secrets.get (R27)", Label(testsupport.Req(27)), func(ctx SpecContext) {
		var logs bytes.Buffer
		logger := log.Open(log.Options{Format: log.JSON, Writer: &logs, Level: slog.LevelDebug})
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		tokens := &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		jobs := secrettest.NewStore()
		jobs.AddJob(secret.Job{ID: "j1", PipelineID: "p1", ClusterID: scope.ID})
		svc := &secret.Service{Values: store, Jobs: jobs, Meta: jobs}
		Expect(svc.Put(ctx, scope, "LOGGED", sentinel)).To(Succeed())

		// broken is the same service over an SSM endpoint that refuses
		// every connection, so the handler logs its failure.
		broken := &secret.Service{Values: secrets.Store{SSM: ssm.NewFromConfig(aws.Config{
			Region:           devstack.Region,
			Credentials:      credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			RetryMaxAttempts: 1,
		}, func(o *ssm.Options) { o.BaseEndpoint = aws.String("http://127.0.0.1:1") })}, Jobs: jobs}

		token, err := tokens.IssueJob(ctx, "env-1", "j1")
		Expect(err).NotTo(HaveOccurred())
		for _, s := range []*secret.Service{svc, broken} {
			router := edge.New(edge.Options{Credentials: tokens, Log: logger})
			edgesecrets.Register(router, edgesecrets.Options{Secrets: s, Log: logger})
			for _, key := range []string{"LOGGED", "MISSING"} {
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, edge.Base+"/jobs/j1/secrets?"+url.Values{"key": {key}}.Encode(), nil)
				req.Header.Set("Authorization", "Token "+token)
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if s == svc && key == "LOGGED" {
					Expect(rec.Code).To(Equal(http.StatusOK))
					Expect(rec.Body.String()).To(ContainSubstring(sentinel))
				}
			}
		}
		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		Expect(lines).To(ContainElement(ContainSubstring(`"op":"secrets.get"`)))
		Expect(lines).To(ContainElement(ContainSubstring("secrets: request failed")), "the failure path logged nothing to check")
		for _, l := range lines {
			Expect(l).NotTo(ContainSubstring(sentinel))
			Expect(l).NotTo(ContainSubstring(token))
		}
		Expect(svc.Delete(ctx, scope, "LOGGED", nil)).To(Succeed())
	})
})
