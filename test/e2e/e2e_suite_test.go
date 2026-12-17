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
	"strconv"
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
	// Bin holds thresh-dev, threshctl and thresh, built for this host.
	Bin string
	// Recorder is the recording proxy's container.
	Recorder string
	// FaultProxy is the fault proxy's container, which faults_test.go
	// gives rules.
	FaultProxy string
	// Events is the file the runtime's container create events for the
	// stack's environments stream to, one job ID per line.
	Events string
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
	// Cleanups run last first, each whether or not another failed.
	DeferCleanup(os.RemoveAll, bin)
	DeferCleanup(expectNoResidue, project)
	DeferCleanup(devstack.Down, root, project)
	recorder, faultProxy := project+"-recorder", project+"-faultproxy"
	for _, name := range []string{recorder, faultProxy} {
		DeferCleanup(func(ctx context.Context) {
			out, err := exec.CommandContext(ctx, "docker", "rm", "--force", name).CombinedOutput()
			if err != nil && !strings.Contains(string(out), "No such container") {
				Fail(fmt.Sprintf("docker rm %s: %v\n%s", name, err, out))
			}
		})
	}
	events := filepath.Join(bin, "events")
	followEnvironments(project, events)

	goBuild(ctx, root, bin, nil, "./cmd/thresh-dev", "./cmd/threshctl", "./cmd/thresh")
	goBuild(ctx, root, bin, []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + runtime.GOARCH}, "./test/e2e/recorder", "./test/faultproxy")

	image, err := os.ReadFile(filepath.Join(root, "images", "agent", "TAG"))
	Expect(err).NotTo(HaveOccurred(), "no agent image: run mise run image:agent")
	// The queue's environments run on the host's architecture, which the
	// agent image is built for.
	config, err := os.ReadFile(filepath.Join(root, "test", "e2e", "testdata", "config.yaml"))
	Expect(err).NotTo(HaveOccurred())
	seeded := filepath.Join(bin, "config.yaml")
	Expect(os.WriteFile(seeded, bytes.ReplaceAll(config, []byte("arch: arm64"), []byte("arch: "+runtime.GOARCH)), 0o644)).To(Succeed())

	// The reactor gives every environment the fault proxy as its edge,
	// which forwards to the recorder, which forwards to the gateway shim
	// (compose.containers.yaml). Compose reads the variable when it
	// creates the reactor's container.
	Expect(os.Setenv("THRESH_ENV_EDGE_ENDPOINT", "http://faultproxy:8080/v3")).To(Succeed())
	// While this file is in the streams shim's container, the shim
	// delivers every batch twice; faults_test.go creates it.
	Expect(os.Setenv("THRESH_SHIM_REDELIVER_FILE", redeliverFile)).To(Succeed())
	// The edge uploads artifacts over 16 MiB in parts of 8 MiB, so
	// artifacts_test.go's large file takes the multipart path without
	// gigabytes of data.
	Expect(os.Setenv("THRESH_ARTIFACT_MULTIPART_THRESHOLD_BYTES", strconv.Itoa(multipartThreshold))).To(Succeed())
	Expect(os.Setenv("THRESH_ARTIFACT_PART_SIZE_BYTES", strconv.Itoa(partSize))).To(Succeed())
	// A Watch ends with its cursor after streamMax, so observe_test.go's
	// streams resume several times.
	Expect(os.Setenv("THRESH_STREAM_MAX_SECONDS", strconv.Itoa(int(streamMax/time.Second)))).To(Succeed())
	// A job no environment acquires expires jobExpiry after its
	// creation, so m3_test.go waits one out; the timers profile fires it.
	Expect(os.Setenv("THRESH_DEADLINE_JOB_EXPIRY_SECONDS", strconv.Itoa(int(jobExpiry/time.Second)))).To(Succeed())
	// A minute of a job's timeout lasts timeoutMinute, so m2_test.go
	// watches a job time out without waiting a real one.
	Expect(os.Setenv("THRESH_JOB_TIMEOUT_MINUTE_SECONDS", strconv.Itoa(int(timeoutMinute/time.Second)))).To(Succeed())
	e, err := devstack.Up(ctx, root, project, devstack.Mode{Offline: true, Containers: true}, "edge", "api", "reactor", "timers")
	for _, k := range []string{"THRESH_ENV_EDGE_ENDPOINT", "THRESH_SHIM_REDELIVER_FILE", "THRESH_ARTIFACT_MULTIPART_THRESHOLD_BYTES", "THRESH_ARTIFACT_PART_SIZE_BYTES", "THRESH_STREAM_MAX_SECONDS", "THRESH_DEADLINE_JOB_EXPIRY_SECONDS", "THRESH_JOB_TIMEOUT_MINUTE_SECONDS"} {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(err).NotTo(HaveOccurred())
	startRecorder(ctx, project, recorder, filepath.Join(bin, "recorder"))
	startFaultProxy(ctx, project, faultProxy, filepath.Join(bin, "faultproxy"))

	run(ctx, root, e, filepath.Join(bin, "threshctl"), "seed", "-image", strings.TrimSpace(string(image)), seeded)

	data, err := json.Marshal(suite{Root: root, Endpoints: e, Bin: bin, Recorder: recorder, FaultProxy: faultProxy, Events: events})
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

// Where the recorder writes, in its container.
const (
	replaysFile = "/tmp/replays.jsonl"
	chunksFile  = "/tmp/chunks.jsonl"
	// artifactsFile is where the recorder writes the artifact state
	// updates it forwarded.
	artifactsFile = "/tmp/artifacts.jsonl"
	// cacheFile is where the recorder writes every cache registry request
	// and its answer.
	cacheFile = "/tmp/cache.jsonl"
	// probesFile is where the recorder writes the answer to each request
	// it sent itself, with the pinned agent's API client.
	probesFile = "/tmp/probes.jsonl"
)

const (
	// faultControlPort is the fault proxy's control API's port, in its
	// container.
	faultControlPort = "8081"
	// devToken is the development route's token in compose.yaml.
	devToken = "thresh-dev"
	// redeliverFile is the streams shim's redelivery switch, in its
	// container.
	redeliverFile = "/tmp/thresh-redeliver"
)

// startRecorder runs the recorder as the container name, on project's
// network as "recorder", in the image the gateway shim runs.
func startRecorder(ctx context.Context, project, name, binary string) {
	GinkgoHelper()
	image := docker(ctx, "inspect", "--format", "{{.Config.Image}}", project+"-shim-gateway-1")
	docker(ctx, "create", "--name", name,
		"--network", project+"_default", "--network-alias", "recorder",
		"--env", "UPSTREAM=http://shim-gateway:8080", "--env", "RECORDINGS="+replaysFile, "--env", "CHUNKS="+chunksFile, "--env", "ARTIFACTS="+artifactsFile, "--env", "CACHE="+cacheFile, "--env", "PROBES="+probesFile,
		"--entrypoint", "/opt/recorder", image)
	docker(ctx, "cp", binary, name+":/opt/recorder")
	docker(ctx, "start", name)
}

// startFaultProxy runs the fault proxy as the container name, on
// project's network as "faultproxy", in the image the gateway shim runs,
// forwarding to the recorder, with no rules.
func startFaultProxy(ctx context.Context, project, name, binary string) {
	GinkgoHelper()
	image := docker(ctx, "inspect", "--format", "{{.Config.Image}}", project+"-shim-gateway-1")
	docker(ctx, "create", "--name", name,
		"--network", project+"_default", "--network-alias", "faultproxy",
		"--env", "UPSTREAM=http://recorder:8080", "--env", "CONTROL_ADDR=:"+faultControlPort, "--env", "DEV_TOKEN="+devToken,
		"--entrypoint", "/opt/faultproxy", image)
	docker(ctx, "cp", binary, name+":/opt/faultproxy")
	docker(ctx, "start", name)
}

// followEnvironments streams the job ID of every environment container
// the runtime creates for project to the file at path, until the suite
// ends. It follows the runtime's events as they happen, since the
// runtime keeps only its latest few hundred for a later reader.
func followEnvironments(project, path string) {
	GinkgoHelper()
	f, err := os.Create(path)
	Expect(err).NotTo(HaveOccurred())
	cmd := exec.Command("docker", "events", "--since", time.Now().Format(time.RFC3339Nano),
		"--filter", "type=container", "--filter", "event=create", "--filter", "label="+devstack.RunLabel+"="+project,
		"--format", `{{index .Actor.Attributes "thresh.job_id"}}`)
	cmd.Stdout = f
	Expect(cmd.Start()).To(Succeed())
	DeferCleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = f.Close()
	})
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
	return await(ctx, start(ctx, "hello", file), 5*time.Minute)
}

// start submits testdata/file to pipeline through thresh-dev, and
// returns the build's ID without waiting for it.
func start(ctx context.Context, pipeline, file string) string {
	GinkgoHelper()
	return strings.TrimSpace(threshDev(ctx, "submit", "-pipeline", pipeline, filepath.Join("test", "e2e", "testdata", file)))
}

// await waits up to timeout for build id to end, and returns it.
func await(ctx context.Context, id string, timeout time.Duration) devroute.BuildResponse {
	GinkgoHelper()
	var b devroute.BuildResponse
	Eventually(ctx, func(g Gomega) {
		get(ctx, g, "builds/"+id, &b)
		g.Expect(b.State).To(BeElementOf("passed", "failed", "canceled", "skipped", "not_run"))
	}).WithTimeout(timeout).WithPolling(time.Second).Should(Succeed())
	return b
}

// get reads path below the development route into v.
func get(ctx context.Context, g Gomega, path string, v any) {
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

// created counts the environment containers the runtime created for job.
func created(job string) int {
	GinkgoHelper()
	data, err := os.ReadFile(s.Events)
	Expect(err).NotTo(HaveOccurred())
	n := 0
	for _, id := range strings.Fields(string(data)) {
		if id == job {
			n++
		}
	}
	return n
}

// recorded reads a file the recorder writes, one JSON value per line,
// into a slice of T.
func recorded[T any](ctx context.Context, file string) []T {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", "exec", s.Recorder, "cat", file).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "the recorder wrote no %s: %s", file, out)
	var vs []T
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		var v T
		Expect(json.Unmarshal([]byte(line), &v)).To(Succeed(), line)
		vs = append(vs, v)
	}
	return vs
}

// expectNoResidue asserts nothing of project is left in the runtime:
// containers, the recorder's included, volumes, which hold every
// emulator's tables, queues and buckets, and networks.
func expectNoResidue(ctx context.Context, project string) {
	GinkgoHelper()
	compose := "label=com.docker.compose.project=" + project
	for _, args := range [][]string{
		{"ps", "--all", "--quiet", "--filter", compose},
		{"ps", "--all", "--quiet", "--filter", "name=^" + project},
		{"ps", "--all", "--quiet", "--filter", "label=" + devstack.RunLabel + "=" + project},
		{"volume", "ls", "--quiet", "--filter", compose},
		{"network", "ls", "--quiet", "--filter", compose},
	} {
		Expect(docker(ctx, args...)).To(BeEmpty(), fmt.Sprintf("docker %v after the suite", args))
	}
}
