package load_test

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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/test/load/report"
)

// local is the load suite's own stack: offline, with the edge, api,
// reactor, timers and the load driver, whose environments are synthetic
// agents. The fault proxy is the agents' edge, in front of the gateway
// shim.
type local struct {
	project string
	e       devstack.Endpoints
	// proxy is the fault proxy's container.
	proxy string
}

// awsCredentials are the variables that would let a run reach AWS. The
// local target clears them, so nothing it runs can rely on them.
var awsCredentials = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"}

func newLocal() *local {
	GinkgoHelper()
	for _, k := range awsCredentials {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	return &local{}
}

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

func (l *local) up(ctx context.Context) {
	GinkgoHelper()
	l.project = testkit.RunName("thresh-load")
	DeferCleanup(devstack.Down, root, l.project)
	l.proxy = l.project + "-faultproxy"
	DeferCleanup(func(ctx context.Context) {
		out, err := exec.CommandContext(ctx, "docker", "rm", "--force", l.proxy).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			Fail(fmt.Sprintf("docker rm %s: %v\n%s", l.proxy, err, out))
		}
	})
	goBuild(ctx, bin, []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + runtime.GOARCH}, "./test/faultproxy")

	for k, v := range stackEnv {
		Expect(os.Setenv(k, v)).To(Succeed())
	}
	var err error
	l.e, err = devstack.Up(ctx, root, l.project, devstack.Mode{Offline: true}, "edge", "api", "reactor", "timers", "compactor", "synthetic")
	for k := range stackEnv {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(err).NotTo(HaveOccurred())
	l.startFaultProxy(ctx)
	threshctl(ctx, "seed", filepath.Join(root, "test", "load", "testdata", "config.yaml"))
}

func (l *local) ctl(command string, args ...string) []string {
	return append([]string{command}, args...)
}

func (l *local) ctlEnv() []string { return l.e.Env() }

// clockSkew is how far the containers' clock is from the host's, by the
// gateway shim's Date header.
func (l *local) clockSkew(ctx context.Context) time.Duration {
	GinkgoHelper()
	return dateSkew(ctx, l.e.Gateway+devroute.Prefix+"builds/none")
}

// dateSkew is how far the clock of the server that answers url is from
// the host's, by its Date header, which has whole seconds, against the
// middle of the request on the host, the most of several requests.
func dateSkew(ctx context.Context, url string) time.Duration {
	GinkgoHelper()
	var most time.Duration
	for range 5 {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		Expect(err).NotTo(HaveOccurred())
		before := time.Now()
		res, err := http.DefaultClient.Do(r)
		Expect(err).NotTo(HaveOccurred())
		after := time.Now()
		_ = res.Body.Close()
		date, err := http.ParseTime(res.Header.Get("Date"))
		Expect(err).NotTo(HaveOccurred(), "the Date header of %s", url)
		// date truncates the server's time to the second.
		mid := before.Add(after.Sub(before) / 2)
		skew := date.Add(500 * time.Millisecond).Sub(mid)
		most = max(most, skew.Abs())
	}
	return most.Round(time.Millisecond)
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
func (l *local) startFaultProxy(ctx context.Context) {
	GinkgoHelper()
	image := docker(ctx, "inspect", "--format", "{{.Config.Image}}", l.project+"-shim-gateway-1")
	docker(ctx, "create", "--name", l.proxy,
		"--network", l.project+"_default", "--network-alias", "faultproxy",
		"--env", "UPSTREAM=http://shim-gateway:8080", "--env", "CONTROL_ADDR=:"+faultControlPort, "--env", "DEV_TOKEN="+devToken,
		"--entrypoint", "/opt/faultproxy", image)
	docker(ctx, "cp", filepath.Join(bin, "faultproxy"), l.proxy+":/opt/faultproxy")
	docker(ctx, "start", l.proxy)
}

func (l *local) setFaults(ctx context.Context, rules string) {
	GinkgoHelper()
	method := http.MethodPut
	if rules == "" {
		method = http.MethodDelete
	}
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", l.proxy, "curl", "-sS", "--fail-with-body", "-X", method, "--data-binary", "@-", "http://127.0.0.1:"+faultControlPort+"/rules")
	cmd.Stdin = strings.NewReader(rules)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "fault proxy rules: %s", out)
}

// dev sends a development route request and decodes its JSON answer into
// out, or returns the body when out is nil.
func (l *local) dev(ctx context.Context, method, path string, body, out any) []byte {
	GinkgoHelper()
	var rd io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		Expect(err).NotTo(HaveOccurred())
		rd = bytes.NewReader(data)
	}
	r, err := http.NewRequestWithContext(ctx, method, l.e.Gateway+devroute.Prefix+path, rd)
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

func (l *local) submit(ctx context.Context, pipeline string, steps []string) (string, []string) {
	GinkgoHelper()
	var res devroute.SubmitResponse
	l.dev(ctx, http.MethodPost, "builds", devroute.SubmitRequest{Pipeline: pipeline, YAML: stepsYAML(steps)}, &res)
	return res.BuildID, res.JobIDs
}

// stepsYAML is a pipeline of steps, each a YAML flow mapping.
func stepsYAML(steps []string) string {
	var yaml strings.Builder
	yaml.WriteString("steps:\n")
	for _, s := range steps {
		yaml.WriteString("  - " + s + "\n")
	}
	return yaml.String()
}

func (l *local) buildState(ctx context.Context, id string) state.BuildState {
	GinkgoHelper()
	var b devroute.BuildResponse
	l.dev(ctx, http.MethodGet, "builds/"+id, nil, &b)
	return state.BuildState(b.State)
}

func (l *local) pollEvery() time.Duration { return 2 * time.Second }

// log is a job's whole log as the development route reads it.
func (l *local) log(ctx context.Context, id string) []byte {
	GinkgoHelper()
	var out []byte
	for {
		page := l.dev(ctx, http.MethodGet, fmt.Sprintf("jobs/%s/log?offset=%d", id, len(out)), nil, nil)
		if len(page) == 0 {
			return out
		}
		out = append(out, page...)
	}
}

func (l *local) lines(ctx context.Context, service string) ([]report.Line, bool) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "docker", "compose", "--project-name", l.project, "logs", "--no-color", "--no-log-prefix", service)
	cmd.Dir = root
	out, err := cmd.Output()
	Expect(err).NotTo(HaveOccurred(), "docker compose logs %s", service)
	lines, err := report.Parse(service, strings.NewReader(string(out)))
	Expect(err).NotTo(HaveOccurred())
	return lines, true
}

func (l *local) err() error { return nil }

// measuredServices are the services whose lines the report reads.
var measuredServices = []string{"edge", "reactor", "scheduler", "timers", "thresh-load", "shim-gateway", "shim-streams", "shim-sqs-scheduler", "shim-sqs-timers", "shim-timers", "compactor", "shim-sqs-compactor"}

// writeReport measures every scenario that ran and writes
// docs/load/report.md.
func (l *local) writeReport(ctx context.Context, scenarios []report.Scenario) {
	GinkgoHelper()
	var lines []report.Line
	for _, svc := range measuredServices {
		got, _ := l.lines(ctx, svc)
		lines = append(lines, got...)
	}
	ms := make([]report.Measurements, len(scenarios))
	for i, sc := range scenarios {
		ms[i] = report.Measure(sc, lines)
	}
	h := report.Header{Commit: commit(ctx), Machine: l.machine(ctx), At: time.Now(), Command: "mise run test:load"}
	f, err := os.Create(filepath.Join(root, "docs", "load", "report.md"))
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(f.Close()).To(Succeed()) }()
	Expect(report.Render(f, h, ms)).To(Succeed())
}

// commit is the checkout's short commit.
func commit(ctx context.Context) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "git", "-C", root, "rev-parse", "--short", "HEAD").Output()
	Expect(err).NotTo(HaveOccurred())
	return strings.TrimSpace(string(out))
}

// machine describes the host and the container runtime the run had.
func (l *local) machine(ctx context.Context) string {
	GinkgoHelper()
	vm := docker(ctx, "info", "--format", "{{.NCPU}} CPUs and {{.MemTotal}} bytes")
	var cpus int
	var bytes int64
	if _, err := fmt.Sscanf(vm, "%d CPUs and %d bytes", &cpus, &bytes); err == nil {
		vm = fmt.Sprintf("%d CPUs and %.1f GiB", cpus, float64(bytes)/(1<<30))
	}
	return fmt.Sprintf("%s; the container runtime has %s", host(ctx), vm)
}
