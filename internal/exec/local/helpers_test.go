package local_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	osexec "os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/local"
)

// standIn runs in the stand-in image in place of the agent: it marks itself
// ready unless STANDIN is booting, then waits to be stopped.
var standIn = []string{"sh", "-c", `trap 'exit 0' TERM; if [ "$STANDIN" != booting ]; then touch /tmp/ready; fi; sleep 600 & wait`}

// ready is the stand-in's readiness check.
var ready = []string{"test", "-e", "/tmp/ready"}

var seq atomic.Int64

// newRunID returns a deployment name no other spec or process uses.
func newRunID() string {
	return fmt.Sprintf("spec-%d-%d-%d", time.Now().UnixNano(), GinkgoParallelProcess(), seq.Add(1))
}

// standInConfig configures a backend that runs the stand-in image.
func standInConfig(runID string) local.Config {
	return local.Config{
		RunID:       runID,
		Network:     endpoints.Network(),
		SSMEndpoint: devstack.InNetworkSSM,
		SSMRegion:   devstack.Region,
		Command:     standIn,
		Ready:       ready,
		StopGrace:   2 * time.Second,
		Limits:      exec.Limits{Rate: 2, Burst: 3},
	}
}

// start builds a backend and closes it after the spec, removing whatever
// containers of its deployment are left.
func start(cfg local.Config) (*local.Backend, *contract.Recorder) {
	GinkgoHelper()
	rec := &contract.Recorder{}
	b, err := local.New(cfg, rec)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		_, err := b.Reap(ctx, func(context.Context, string) (bool, error) { return true, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Close()).To(Succeed())
	})
	return b, rec
}

// standInSpec is an environment of the stand-in image.
func standInSpec(id string, scenario contract.Scenario) exec.EnvSpec {
	spec := exec.EnvSpec{
		ID:                  id,
		JobID:               "job-" + id,
		Queue:               "default",
		Template:            exec.Template{Image: devstack.StandInImage, Resources: exec.Resources{MilliCPU: 250, MemoryMiB: 64}},
		Endpoint:            "http://edge.invalid/v3",
		BootstrapCredential: "/thresh/env/" + id + "/acquisition-token",
		Env:                 map[string]string{"STANDIN": "boots"},
	}
	switch scenario {
	case contract.StaysBooting:
		spec.Env["STANDIN"] = "booting"
	case contract.FailsToLaunch:
		// No such image is ever built or pulled, and the backend never
		// pulls, so creating the container fails.
		spec.Template.Image = "thresh.invalid/never-built:" + strings.ToLower(id)
	}
	return spec
}

// docker runs the docker CLI and returns its trimmed output.
func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := osexec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %s: %s", strings.Join(args, " "), out)
	return strings.TrimSpace(string(out))
}

// containersOf lists the IDs of the containers labelled with an
// environment's ID.
func containersOf(ctx context.Context, envID string) []string {
	GinkgoHelper()
	return strings.Fields(docker(ctx, "ps", "-aq", "--filter", "label="+local.LabelEnvID+"="+envID))
}

// putParameter writes a SecureString parameter to the stack's Moto, which
// authorizes any request whose credential scope names SSM.
func putParameter(ctx context.Context, name, value string) {
	GinkgoHelper()
	body := fmt.Sprintf(`{"Name":%q,"Value":%q,"Type":"SecureString","Overwrite":true}`, name, value)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoints.SSM+"/", strings.NewReader(body))
	Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=spec/20260101/"+devstack.Region+"/ssm/aws4_request, SignedHeaders=host, Signature=unsigned")
	req.Header.Set("X-Amz-Target", "AmazonSSM.PutParameter")
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	Expect(resp.StatusCode).To(Equal(http.StatusOK))
}

// agentImage is the image mise run image:agent last built.
func agentImage() string {
	GinkgoHelper()
	data, err := os.ReadFile("../../../images/agent/TAG")
	if err != nil {
		Fail("images/agent/TAG is missing: run mise run image:agent first")
	}
	return strings.TrimSpace(string(data))
}

// logBuffer is a slog handler's destination safe for concurrent writes.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *logBuffer) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}
