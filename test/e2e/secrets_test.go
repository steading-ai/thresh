package e2e_test

import (
	"bytes"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/edge/secrets"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The secret values: each distinctive enough that finding it in a log
// can only mean it leaked.
const (
	injected  = "s3cr3t-e2e-Wq7z"
	forbidden = "other-e2e-Hm3v"
)

// threshctl runs threshctl against the stack, with stdin as its input.
func threshctl(ctx SpecContext, stdin string, args ...string) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "threshctl"), args...)
	var stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdin, cmd.Stderr = s.Root, append(os.Environ(), s.Endpoints.Env()...), bytes.NewBufferString(stdin), &stderr
	Expect(cmd.Run()).To(Succeed(), "threshctl %v:\n%s", args, stderr.String())
}

var _ = Describe("Secrets", Ordered, Label(testsupport.E2E, testsupport.Req(7), testsupport.Req(31), testsupport.Op("secrets.get")), func() {
	// An operator writes both secrets through OperatorService: the
	// cluster's, which the hello pipeline's jobs read, and the other
	// pipeline's, which they may not. Another spec may have put the
	// cluster's key already, so a key that exists is updated.
	BeforeAll(func(ctx SpecContext) {
		bearer := strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "operate", "-description", "secrets_test.go"))
		cctx, info := connect.NewClientContext(ctx)
		info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		operator := threshv1connect.NewOperatorServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway)))
		clusters, err := operator.ListClusters(cctx, &threshv1.ListClustersRequest{})
		Expect(err).NotTo(HaveOccurred())
		var cluster string
		for _, c := range clusters.GetClusters() {
			if c.GetName() == "default" {
				cluster = c.GetClusterId()
			}
		}
		Expect(cluster).NotTo(BeEmpty())
		for _, req := range []*threshv1.CreateSecretRequest{
			{Secret: &threshv1.Secret{ClusterId: cluster, Key: "DEPLOY_KEY"}, Value: injected},
			{Secret: &threshv1.Secret{PipelineSlug: "other", Key: "OTHER_ONLY"}, Value: forbidden},
		} {
			_, err := operator.CreateSecret(cctx, req)
			if connect.CodeOf(err) == connect.CodeAlreadyExists {
				_, err = operator.UpdateSecret(cctx, &threshv1.UpdateSecretRequest{Secret: req.GetSecret(), Value: proto.String(req.GetValue())})
			}
			Expect(err).NotTo(HaveOccurred())
		}
	})

	It("injects a cluster secret into its variable and keeps it out of the stored log", func(ctx SpecContext) {
		b := submit(ctx, "secrets.yml")
		Expect(b.Jobs).To(HaveLen(1))
		log := string(output(ctx, b.Jobs[0].ID))
		Expect(b.State).To(Equal("passed"), "the job's log:\n%s", log)
		Expect(log).To(ContainSubstring("token=[REDACTED]"))
		Expect(log).NotTo(ContainSubstring(injected))
	}, SpecTimeout(10*time.Minute))

	It("fails a job that declares another pipeline's secret as it fails one that declares a missing key", Label(testsupport.Req(25)), func(ctx SpecContext) {
		b := submit(ctx, "secrets-refused.yml")
		Expect(b.Jobs).To(HaveLen(2))
		Expect(b.State).To(Equal("failed"))
		lines := map[string]string{"forbidden": "OTHER_ONLY", "missing": "NO_SUCH_KEY"}
		for i, j := range b.Jobs {
			key := lines[[]string{"forbidden", "missing"}[i]]
			log := string(output(ctx, j.ID))
			Expect(j.State).To(Equal("finished"), "job %s's log:\n%s", key, log)
			// The bootstrap's setup failure, 125, reaches the server as -1
			// (docs/specs/012-secrets-oidc-repository-credentials.md
			// "Caller 1").
			Expect(j.ExitStatus).To(Equal("-1"), "job %s's log:\n%s", key, log)
			Expect(log).To(ContainSubstring(key+": 404 Not Found: "+secrets.MsgUnavailable), "job %s's log:\n%s", key, log)
			Expect(log).NotTo(ContainSubstring("never runs"))
			Expect(log).NotTo(ContainSubstring(forbidden))
		}
	}, SpecTimeout(10*time.Minute))
})
