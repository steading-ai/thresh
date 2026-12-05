package workload_test

import (
	"net/http/httptest"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	adapter "github.com/steading-ai/thresh/internal/adapters/workload"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/edge"
	edgeworkload "github.com/steading-ai/thresh/internal/edge/workload"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("A job's AWS SDK resolving its workload identity", Label(testsupport.Integration, "workload", testsupport.Req(28)), func() {
	// isolate leaves the SDK only what a job's environment gives it: no
	// static keys, profiles or shared files of the host's.
	isolate := func(e devstack.Endpoints) {
		dir := GinkgoT().TempDir()
		for k, v := range map[string]string{
			"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_SESSION_TOKEN": "", "AWS_PROFILE": "",
			"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "", "AWS_WEB_IDENTITY_TOKEN_FILE": "",
			"AWS_CONFIG_FILE": filepath.Join(dir, "config"), "AWS_SHARED_CREDENTIALS_FILE": filepath.Join(dir, "credentials"),
			"AWS_ENDPOINT_URL_STS": e.STS, "AWS_REGION": devstack.Region,
			"AWS_CONTAINER_CREDENTIALS_FULL_URI": "", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "",
		} {
			GinkgoT().Setenv(k, v)
		}
	}

	It("reads the edge's session through the container provider, and STS names the job's session", func(ctx SpecContext) {
		e := stack.Use(ctx)
		isolate(e)
		client := sts.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *sts.Options) { o.BaseEndpoint = aws.String(e.STS) })
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc := &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		router := edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgeworkload.Register(router, edgeworkload.Options{
			Jobs: oneJob{},
			Issuer: &workload.Issuer{STS: adapter.STS{API: client}, Config: workload.Config{
				RoleARN: "arn:aws:iam::123456789012:role/thresh-job-runner", Bucket: "thresh-local", CacheBucket: "thresh-cache",
			}},
			Log: log.Discard(),
		})
		// The SDKs take http on a loopback address; the local stack's
		// environments reach the gateway over HTTPS instead.
		srv := httptest.NewServer(router)
		DeferCleanup(srv.Close)
		token, err := svc.IssueJob(ctx, "env-1", "01IDENTITYSPEC")
		Expect(err).NotTo(HaveOccurred())
		GinkgoT().Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", srv.URL+edgeworkload.Path)
		GinkgoT().Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "Token "+token)

		id, err := adapter.WhoAmI(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(id.ARN).To(HaveSuffix(":assumed-role/thresh-job-runner/thresh-job-01IDENTITYSPEC"))
		Expect(id.Session.AccessKeyID).NotTo(BeEmpty())
		Expect(id.Session.Expiration).To(BeTemporally(">", time.Now()))
	})

	It("finds no credentials in an environment its queue gives none", func(ctx SpecContext) {
		isolate(stack.Use(ctx))
		_, err := adapter.WhoAmI(ctx)
		Expect(err).To(MatchError(adapter.ErrNoCredentials))
	})
})
