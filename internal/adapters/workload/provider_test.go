package workload_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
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

type oneJob struct{}

func (oneJob) WorkloadJob(_ context.Context, id string) (workload.Job, bool, error) {
	return workload.Job{ID: id, PipelineID: "01PIPE", QueueKey: "deploy"}, true, nil
}

type fixedIssuer struct{ expires time.Time }

func (f fixedIssuer) IssueFor(context.Context, workload.Job) (workload.Session, error) {
	return workload.Session{AccessKeyID: "ASIAEXAMPLE", SecretAccessKey: "secret", SessionToken: "token", Expiration: f.expires}, nil
}

var _ = Describe("The SDK's container credential provider", Label(testsupport.Unit, testsupport.Req(28)), func() {
	It("reads the edge's credential endpoint, sending the job token the job's environment names", func(ctx SpecContext) {
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc := &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		router := edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		expires := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
		edgeworkload.Register(router, edgeworkload.Options{Jobs: oneJob{}, Issuer: fixedIssuer{expires}, Log: log.Discard()})
		srv := httptest.NewTLSServer(router)
		DeferCleanup(srv.Close)
		token, err := svc.IssueJob(ctx, "env-1", "job-1")
		Expect(err).NotTo(HaveOccurred())

		// As AWS_CONTAINER_CREDENTIALS_FULL_URI and
		// AWS_CONTAINER_AUTHORIZATION_TOKEN configure it.
		p := endpointcreds.New(srv.URL+edgeworkload.Path, func(o *endpointcreds.Options) {
			o.HTTPClient = srv.Client()
			o.AuthorizationToken = "Token " + token
		})
		c, err := p.Retrieve(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(c.AccessKeyID).To(Equal("ASIAEXAMPLE"))
		Expect(c.SessionToken).To(Equal("token"))
		Expect(c.CanExpire).To(BeTrue())
		Expect(c.Expires).To(BeTemporally("==", expires))

		bad := endpointcreds.New(srv.URL+edgeworkload.Path, func(o *endpointcreds.Options) {
			o.HTTPClient = srv.Client()
			o.AuthorizationToken = "Token bkaj_nope"
		})
		_, err = bad.Retrieve(ctx)
		Expect(err).To(HaveOccurred())
	})
})
