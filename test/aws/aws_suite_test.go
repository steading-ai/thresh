package aws_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/devstack"
)

func TestAWS(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "aws suite")
}

// The variables that point the suite at a deployment.
const (
	// profileVar names the local AWS profile the suite reaches the
	// deployment's account with; without it the suite skips.
	profileVar = "THRESH_AWS_PROFILE"
	// endpointVar is the native API's base URL, the deployment's
	// endpoints.api output; the edge is its /v3.
	endpointVar = "THRESH_AWS_ENDPOINT"
	// tableVar is the deployment's table, its name; tableDefault when
	// unset.
	tableVar     = "THRESH_AWS_TABLE"
	tableDefault = "thresh-sandbox"
)

// suite is what every spec reaches the deployment with.
var suite struct {
	Root string
	// Profile is the AWS profile THRESH_AWS_PROFILE names.
	Profile string
	// Endpoint is the native API's base URL, and Endpoint + "/v3" the
	// edge.
	Endpoint string
	Table    string
	// Bin holds threshctl, built for this host.
	Bin string
}

// overriding are the variables that would have the AWS SDK use something
// other than the profile: static keys and web identity or container
// credentials, which take precedence over a profile; a Region other than
// the profile's; and endpoint overrides, such as a local stack's
// endpoints.env sets.
func overriding(env []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
			"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME",
			"AWS_REGION", "AWS_DEFAULT_REGION":
			out = append(out, k)
			continue
		}
		if strings.HasPrefix(k, "AWS_ENDPOINT_URL") || strings.HasPrefix(k, "AWS_CONTAINER_CREDENTIALS_") || strings.HasPrefix(k, "AWS_CONTAINER_AUTHORIZATION_TOKEN") {
			out = append(out, k)
		}
	}
	return out
}

var _ = BeforeSuite(func(ctx SpecContext) {
	suite.Profile = os.Getenv(profileVar)
	if suite.Profile == "" {
		Skip(profileVar + " names no AWS profile, so the aws suite has no deployment to reach")
	}
	suite.Endpoint = strings.TrimSuffix(os.Getenv(endpointVar), "/")
	Expect(suite.Endpoint).To(HavePrefix("https://"), "%s must be the deployment's native API URL, its endpoints.api output", endpointVar)
	suite.Table = os.Getenv(tableVar)
	if suite.Table == "" {
		suite.Table = tableDefault
	}

	// The AWS SDK in this process (acquisition.Reader) and in threshctl
	// reaches AWS with the profile alone.
	for _, k := range overriding(os.Environ()) {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(os.Setenv("AWS_PROFILE", suite.Profile)).To(Succeed())

	var err error
	suite.Root, err = devstack.Root()
	Expect(err).NotTo(HaveOccurred())
	suite.Bin, err = os.MkdirTemp("", "thresh-aws-")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, suite.Bin)
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", suite.Bin+string(filepath.Separator), "./cmd/threshctl")
	cmd.Dir = suite.Root
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "go build ./cmd/threshctl:\n%s", out)
}, NodeTimeout(5*time.Minute))

// threshctl runs threshctl -aws against the deployment and returns its
// standard output, which only the caller sees: it may hold a token.
func threshctl(ctx context.Context, args ...string) string {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, filepath.Join(suite.Bin, "threshctl"), append([]string{"-aws"}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Stdout, cmd.Stderr = suite.Root, &stdout, &stderr
	Expect(cmd.Run()).To(Succeed(), "threshctl -aws %v: %s", args, stderr.String())
	return stdout.String()
}

// native is the native API's client, sending a token when it has one.
type native struct {
	ops    threshv1connect.OperatorServiceClient
	builds threshv1connect.BuildServiceClient
	jobs   threshv1connect.JobServiceClient
	logs   threshv1connect.LogServiceClient
	bearer string
}

func newNative() *native {
	c := connect.NewClient(connecthttp.NewTransport(&http.Client{Timeout: time.Minute}, suite.Endpoint))
	return &native{
		ops:    threshv1connect.NewOperatorServiceClient(c),
		builds: threshv1connect.NewBuildServiceClient(c),
		jobs:   threshv1connect.NewJobServiceClient(c),
		logs:   threshv1connect.NewLogServiceClient(c),
	}
}

// as returns ctx carrying the token as Authorization: Bearer.
func (n *native) as(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+n.bearer)
	return ctx
}
