package load_test

import (
	"bufio"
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
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/test/load/monitor"
	"github.com/steading-ai/thresh/test/load/report"
)

func TestLoad(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "load suite")
}

// The load suite's stack: offline, with the edge, api, reactor, timers and
// the load driver, whose environments are synthetic agents. The fault
// proxy is the agents' edge, in front of the gateway shim, with no rules
// unless a scenario gives it some.
var (
	root    string
	project string
	e       devstack.Endpoints
	bin     string
	proxy   string
	watcher *watch
	// measured are the scenarios that ran, for the report.
	measured []report.Scenario
)

// awsCredentials are the variables that would let a run reach AWS. The
// suite clears them, so nothing it runs can rely on them.
var awsCredentials = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"}

// The settings the suite starts the stack with, which Compose reads when
// it creates the containers.
var stackEnv = map[string]string{
	// The fault proxy is every synthetic agent's edge.
	"THRESH_ENV_EDGE_ENDPOINT": "http://faultproxy:8080/v3",
	// The driver admits environments as fast as a scenario submits them.
	"THRESH_LOAD_RATE":  "100",
	"THRESH_LOAD_BURST": "250",
}

const (
	faultControlPort = "8081"
	devToken         = "thresh-dev"
)

var _ = BeforeSuite(func(ctx SpecContext) {
	for _, k := range awsCredentials {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	var err error
	root, err = devstack.Root()
	Expect(err).NotTo(HaveOccurred())
	project = testkit.RunName("thresh-load")
	bin, err = os.MkdirTemp("", "thresh-load-")
	Expect(err).NotTo(HaveOccurred())
	// Cleanups run last first, each whether or not another failed.
	DeferCleanup(os.RemoveAll, bin)
	DeferCleanup(devstack.Down, root, project)
	proxy = project + "-faultproxy"
	DeferCleanup(func(ctx context.Context) {
		out, err := exec.CommandContext(ctx, "docker", "rm", "--force", proxy).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			Fail(fmt.Sprintf("docker rm %s: %v\n%s", proxy, err, out))
		}
	})

	goBuild(ctx, bin, nil, "./cmd/threshctl")
	goBuild(ctx, bin, []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + runtime.GOARCH}, "./test/faultproxy")

	for k, v := range stackEnv {
		Expect(os.Setenv(k, v)).To(Succeed())
	}
	e, err = devstack.Up(ctx, root, project, devstack.Mode{Offline: true}, "edge", "api", "reactor", "timers", "compactor", "synthetic")
	for k := range stackEnv {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(err).NotTo(HaveOccurred())
	startFaultProxy(ctx)
	threshctl(ctx, "seed", filepath.Join(root, "test", "load", "testdata", "config.yaml"))
	Expect(clockSkew(ctx)).To(BeNumerically("<=", skewTolerance), "the containers' clock against the host's")

	watcher = startWatch(bin)
	DeferCleanup(watcher.stop)
}, NodeTimeout(30*time.Minute))

// skewTolerance is how far the containers' clock may be from the host's.
// A scenario compares the host's times with log lines and items stamped
// on the containers' clock, so it allows this much either way.
const skewTolerance = 2 * time.Second

// clockSkew is how far the containers' clock is from the host's: the
// gateway shim's Date header, which has whole seconds, against the
// middle of the request on the host, the most of several requests.
func clockSkew(ctx context.Context) time.Duration {
	GinkgoHelper()
	var most time.Duration
	for range 5 {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, e.Gateway+devroute.Prefix+"builds/none", nil)
		Expect(err).NotTo(HaveOccurred())
		before := time.Now()
		res, err := http.DefaultClient.Do(r)
		Expect(err).NotTo(HaveOccurred())
		after := time.Now()
		_ = res.Body.Close()
		date, err := http.ParseTime(res.Header.Get("Date"))
		Expect(err).NotTo(HaveOccurred(), "the gateway's Date header")
		// date truncates the container's time to the second.
		mid := before.Add(after.Sub(before) / 2)
		skew := date.Add(500 * time.Millisecond).Sub(mid)
		most = max(most, skew.Abs())
	}
	return most.Round(time.Millisecond)
}

// The report is written once every scenario ran, whether or not one
// failed, so a failed run still says what it measured.
var _ = AfterSuite(func(ctx SpecContext) {
	if len(measured) == 0 {
		return
	}
	writeReport(ctx)
}, NodeTimeout(10*time.Minute))

// goBuild builds pkgs into bin, with env added to the environment.
func goBuild(ctx context.Context, dir string, env []string, pkgs ...string) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "go", append([]string{"build", "-trimpath", "-o", dir + string(filepath.Separator)}, pkgs...)...)
	cmd.Dir, cmd.Env = root, append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "go build %v:\n%s", pkgs, out)
}

// docker runs docker with args and returns its trimmed output.
func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %v:\n%s", args, out)
	return strings.TrimSpace(string(out))
}

// startFaultProxy runs test/faultproxy on the stack's network as
// "faultproxy", in the image the gateway shim runs, forwarding to the
// gateway shim, with no rules.
func startFaultProxy(ctx context.Context) {
	GinkgoHelper()
	image := docker(ctx, "inspect", "--format", "{{.Config.Image}}", project+"-shim-gateway-1")
	docker(ctx, "create", "--name", proxy,
		"--network", project+"_default", "--network-alias", "faultproxy",
		"--env", "UPSTREAM=http://shim-gateway:8080", "--env", "CONTROL_ADDR=:"+faultControlPort, "--env", "DEV_TOKEN="+devToken,
		"--entrypoint", "/opt/faultproxy", image)
	docker(ctx, "cp", filepath.Join(bin, "faultproxy"), proxy+":/opt/faultproxy")
	docker(ctx, "start", proxy)
}

// setFaults gives the fault proxy rules, a test/faultproxy rules file;
// empty removes them.
func setFaults(ctx context.Context, rules string) {
	GinkgoHelper()
	method := http.MethodPut
	if rules == "" {
		method = http.MethodDelete
	}
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", proxy, "curl", "-sS", "--fail-with-body", "-X", method, "--data-binary", "@-", "http://127.0.0.1:"+faultControlPort+"/rules")
	cmd.Stdin = strings.NewReader(rules)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "fault proxy rules: %s", out)
}

// threshctl runs threshctl against the stack and returns its output.
func threshctl(ctx context.Context, args ...string) []byte {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, filepath.Join(bin, "threshctl"), args...)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, append(os.Environ(), e.Env()...), &stdout, &stderr
	Expect(cmd.Run()).To(Succeed(), "threshctl %v: %s", args, stderr.String())
	return stdout.Bytes()
}

// item is a job or environment item as threshctl dump prints it.
type item struct {
	SK        string `json:"sk"`
	ID        string `json:"id"`
	BuildID   string `json:"build_id"`
	JobID     string `json:"job_id"`
	State     string `json:"state"`
	Version   uint64 `json:"version"`
	EnvID     string `json:"env_id"`
	RetryOf   string `json:"retry_of"`
	CreatedAt string `json:"created_at"`
	// ReservedAt is when an environment's capacity was reserved.
	ReservedAt string `json:"reserved_at"`
	Finish     *struct {
		ExitStatus string `json:"exit_status"`
	} `json:"finish"`
}

// dump reads every job and environment item of the stack's table.
func dump(ctx context.Context) (jobs, envs []item) {
	GinkgoHelper()
	for line := range strings.Lines(string(threshctl(ctx, "dump"))) {
		var it item
		Expect(json.Unmarshal([]byte(line), &it)).To(Succeed(), line)
		switch it.SK {
		case "JOB":
			jobs = append(jobs, it)
		case "ENV":
			envs = append(envs, it)
		}
	}
	return jobs, envs
}

func (it item) job() monitor.Job {
	return monitor.Job{ID: it.ID, BuildID: it.BuildID, State: it.State, Version: it.Version, EnvID: it.EnvID, RetryOf: it.RetryOf}
}

func (it item) env() monitor.Env {
	return monitor.Env{ID: it.ID, JobID: it.JobID, State: it.State}
}

// dev sends a development route request and decodes its JSON answer into
// out, or returns the body when out is nil.
func dev(ctx context.Context, method, path string, body, out any) []byte {
	GinkgoHelper()
	var rd io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		Expect(err).NotTo(HaveOccurred())
		rd = bytes.NewReader(data)
	}
	r, err := http.NewRequestWithContext(ctx, method, e.Gateway+devroute.Prefix+path, rd)
	Expect(err).NotTo(HaveOccurred())
	r.Header.Set("Authorization", "Bearer "+devToken)
	res, err := http.DefaultClient.Do(r)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	Expect(err).NotTo(HaveOccurred())
	Expect(res.StatusCode/100).To(Equal(2), "%s %s: %d %s", method, path, res.StatusCode, data)
	if out != nil {
		Expect(json.Unmarshal(data, out)).To(Succeed())
	}
	return data
}

// storedLog is a job's whole log as the development route reads it.
func storedLog(ctx context.Context, id string) []byte {
	GinkgoHelper()
	var out []byte
	for {
		page := dev(ctx, http.MethodGet, fmt.Sprintf("jobs/%s/log?offset=%d", id, len(out)), nil, nil)
		if len(page) == 0 {
			return out
		}
		out = append(out, page...)
	}
}

// watch runs threshctl capacity -watch for the whole suite and hands each
// sample to the monitor of the scenario running, if any.
type watch struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu  sync.Mutex
	mon *monitor.Monitor
	err error
}

// sampleInterval is how often the counters are sampled.
const sampleInterval = 500 * time.Millisecond

func startWatch(bin string) *watch {
	GinkgoHelper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &watch{cancel: cancel, done: make(chan struct{})}
	cmd := exec.CommandContext(ctx, filepath.Join(bin, "threshctl"), "capacity", "-watch", sampleInterval.String())
	var stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stderr = root, append(os.Environ(), e.Env()...), &stderr
	out, err := cmd.StdoutPipe()
	Expect(err).NotTo(HaveOccurred())
	Expect(cmd.Start()).To(Succeed())
	go func() {
		defer close(w.done)
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var s monitor.Sample
			if err := json.Unmarshal(sc.Bytes(), &s); err != nil {
				w.fail(fmt.Errorf("a sample that isn't JSON: %w: %s", err, sc.Bytes()))
				continue
			}
			w.mu.Lock()
			if w.mon != nil {
				w.mon.Sample(s)
			}
			w.mu.Unlock()
		}
		if err := cmd.Wait(); err != nil && ctx.Err() == nil {
			w.fail(fmt.Errorf("threshctl capacity -watch stopped: %w: %s", err, stderr.String()))
		}
	}()
	return w
}

func (w *watch) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = err
	}
}

// watching hands the samples to m until the next call; nil stops.
func (w *watch) watching(m *monitor.Monitor) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.mon = m
}

// Err is why the watch stopped early, if it did.
func (w *watch) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

func (w *watch) stop() {
	w.cancel()
	<-w.done
}
