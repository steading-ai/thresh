package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
)

func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "e2e suite")
}

// suite is what the first process sets up and hands every process: a
// stack of its own, offline, whose reactor runs each environment as a
// container of the agent image, and the commands the specs run.
type suite struct {
	Root      string
	Endpoints devstack.Endpoints
	// Bin holds thresh-dev, built for this host.
	Bin string
	// Recorder is the recording proxy's container.
	Recorder string
}

var s suite

// awsCredentials are the variables that would let a run reach AWS. The
// suite clears them, so nothing it runs can rely on them.
var awsCredentials = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"}

var _ = SynchronizedBeforeSuite(func(ctx SpecContext) []byte {
	for _, k := range awsCredentials {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	root, err := devstack.Root()
	Expect(err).NotTo(HaveOccurred())
	project := testkit.RunName("thresh-e2e")
	bin, err := os.MkdirTemp("", "thresh-e2e-")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx context.Context) {
		Expect(devstack.Down(ctx, root, project)).To(Succeed())
		Expect(os.RemoveAll(bin)).To(Succeed())
		expectNoResidue(ctx, project)
	})

	goBuild(ctx, root, bin, nil, "./cmd/thresh-dev", "./cmd/threshctl")
	goBuild(ctx, root, bin, []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + runtime.GOARCH}, "./test/e2e/recorder")

	// The reactor gives every environment the recorder as its edge, which
	// forwards to the gateway shim (compose.containers.yaml).
	Expect(os.Setenv("THRESH_ENV_EDGE_ENDPOINT", "http://recorder:8080/v3")).To(Succeed())
	e, err := devstack.Up(ctx, root, project, devstack.Mode{Offline: true, Containers: true}, "edge", "api", "reactor")
	Expect(err).NotTo(HaveOccurred())
	recorder := startRecorder(ctx, project, filepath.Join(bin, "recorder"))

	image, err := os.ReadFile(filepath.Join(root, "images", "agent", "TAG"))
	Expect(err).NotTo(HaveOccurred())
	run(ctx, root, e, filepath.Join(bin, "threshctl"), "seed", "-image", strings.TrimSpace(string(image)), "test/e2e/testdata/config.yaml")

	data, err := json.Marshal(suite{Root: root, Endpoints: e, Bin: bin, Recorder: recorder})
	Expect(err).NotTo(HaveOccurred())
	return data
}, func(data []byte) {
	for _, k := range awsCredentials {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(json.Unmarshal(data, &s)).To(Succeed())
}, NodeTimeout(30*time.Minute))

// goBuild builds pkgs into dir, with env added to the environment.
func goBuild(ctx context.Context, root, dir string, env []string, pkgs ...string) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "go", append([]string{"build", "-trimpath", "-o", dir + string(filepath.Separator)}, pkgs...)...)
	cmd.Dir, cmd.Env = root, append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "go build %v:\n%s", pkgs, out)
}

// startRecorder runs the recorder on project's network as "recorder",
// in the image the gateway shim runs, labelled as the project's
// environment so devstack's Down removes it. It returns the container's
// name.
func startRecorder(ctx context.Context, project, binary string) string {
	GinkgoHelper()
	image := docker(ctx, "inspect", "--format", "{{.Config.Image}}", project+"-shim-gateway-1")
	name := project + "-recorder"
	docker(ctx, "create", "--name", name,
		"--network", project+"_default", "--network-alias", "recorder",
		"--label", devstack.RunLabel+"="+project,
		"--env", "UPSTREAM=http://shim-gateway:8080", "--env", "RECORDINGS=/tmp/replays.jsonl",
		"--entrypoint", "/opt/recorder", image)
	docker(ctx, "cp", binary, name+":/opt/recorder")
	docker(ctx, "start", name)
	return name
}

// docker runs the docker CLI and returns its trimmed output.
func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %v:\n%s", args, out)
	return strings.TrimSpace(string(out))
}

// run runs a command from the repository root against the stack, and
// returns its standard output.
func run(ctx context.Context, root string, e devstack.Endpoints, name string, args ...string) string {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, append(os.Environ(), e.Env()...), &stdout, &stderr
	Expect(cmd.Run()).To(Succeed(), "%s %v:\n%s", filepath.Base(name), args, stderr.String())
	return stdout.String()
}

// threshDev runs thresh-dev against the stack.
func threshDev(ctx context.Context, args ...string) string {
	GinkgoHelper()
	return run(ctx, s.Root, s.Endpoints, filepath.Join(s.Bin, "thresh-dev"), args...)
}

// submit submits testdata/file through thresh-dev, waits for the build
// to end, and returns it. It doesn't use thresh-dev wait, which fails a
// build that didn't pass.
func submit(ctx context.Context, file string) devroute.BuildResponse {
	GinkgoHelper()
	id := strings.TrimSpace(threshDev(ctx, "submit", filepath.Join("test", "e2e", "testdata", file)))
	var b devroute.BuildResponse
	Eventually(ctx, func(g Gomega) {
		get(g, ctx, "builds/"+id, &b)
		g.Expect(b.State).To(BeElementOf("passed", "failed", "canceled", "skipped", "not_run"))
	}).WithTimeout(5 * time.Minute).WithPolling(time.Second).Should(Succeed())
	return b
}

// get reads path below the development route into v.
func get(g Gomega, ctx context.Context, path string, v any) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Endpoints.Gateway+devroute.Prefix+path, nil)
	g.Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Authorization", "Bearer thresh-dev")
	resp, err := http.DefaultClient.Do(req)
	g.Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(resp.StatusCode).To(Equal(http.StatusOK), "GET %s: %s", path, body)
	g.Expect(json.Unmarshal(body, v)).To(Succeed())
}

// environments lists the containers, running or not, labelled with
// label's value.
func environments(ctx context.Context, label, value string) []string {
	GinkgoHelper()
	return strings.Fields(docker(ctx, "ps", "--all", "--quiet", "--filter", "label="+label+"="+value))
}

// created counts the containers the runtime created for job since start.
func created(ctx context.Context, job string, since time.Time) int {
	GinkgoHelper()
	out := docker(ctx, "events", "--since", since.Format(time.RFC3339Nano), "--until", time.Now().Format(time.RFC3339Nano),
		"--filter", "type=container", "--filter", "event=create", "--filter", "label=thresh.job_id="+job, "--format", "{{.Actor.ID}}")
	return len(strings.Fields(out))
}

// expectNoResidue asserts nothing of project is left in the runtime:
// containers (environments included), volumes, which hold every
// emulator's tables, queues and buckets, and networks.
func expectNoResidue(ctx context.Context, project string) {
	GinkgoHelper()
	compose := "label=com.docker.compose.project=" + project
	for _, args := range [][]string{
		{"ps", "--all", "--quiet", "--filter", compose},
		{"ps", "--all", "--quiet", "--filter", "label=" + devstack.RunLabel + "=" + project},
		{"volume", "ls", "--quiet", "--filter", compose},
		{"network", "ls", "--quiet", "--filter", compose},
	} {
		Expect(docker(ctx, args...)).To(BeEmpty(), fmt.Sprintf("docker %v after the suite", args))
	}
}
