package load_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/test/load/monitor"
	"github.com/steading-ai/thresh/test/load/report"
)

// stuckAfter is how long a job may keep its state and version before the
// monitor fails the run. A stalled agent's job is lost once its heartbeat
// loss deadline passes, 3 minutes by default (ADR 0003), so a job still
// unmoved after twice that is stuck.
const stuckAfter = 6 * time.Minute

// progressEvery is how often a scenario reads every job, for the
// monitor's stuck check.
const progressEvery = 15 * time.Second

// minPeak is the fewest environments every scenario must hold at once
// (R36).
const minPeak = 200

// scenario is one scenario's run: its monitor, the builds it submitted,
// and when it began.
type scenario struct {
	name   string
	mon    *monitor.Monitor
	from   time.Time
	builds []string
	// pipeline is each build's pipeline.
	pipeline map[string]string
}

// begin starts a scenario: a new monitor gets every counter sample from
// now on.
func begin(name string) *scenario {
	sc := &scenario{name: name, mon: monitor.New(stuckAfter), from: time.Now().UTC()}
	watcher.watching(sc.mon)
	return sc
}

// submit submits pipeline's steps, each a YAML step mapping on one line,
// in builds of at most build.MaxSubmittedSteps, and returns their job IDs in order.
func (sc *scenario) submit(ctx context.Context, pipeline string, steps []string) []string {
	GinkgoHelper()
	var ids []string
	for part := range slices.Chunk(steps, build.MaxSubmittedSteps) {
		ids = append(ids, sc.build(ctx, pipeline, part)...)
	}
	return ids
}

// build submits one build of pipeline whose steps are steps.
func (sc *scenario) build(ctx context.Context, pipeline string, steps []string) []string {
	GinkgoHelper()
	var yaml strings.Builder
	yaml.WriteString("steps:\n")
	for _, s := range steps {
		yaml.WriteString("  - " + s + "\n")
	}
	var res devroute.SubmitResponse
	dev(ctx, http.MethodPost, "builds", devroute.SubmitRequest{Pipeline: pipeline, YAML: yaml.String()}, &res)
	Expect(res.JobIDs).To(HaveLen(len(steps)))
	sc.builds = append(sc.builds, res.BuildID)
	if sc.pipeline == nil {
		sc.pipeline = map[string]string{}
	}
	sc.pipeline[res.BuildID] = pipeline
	return res.JobIDs
}

// step is a step on queue running command, at priority.
func step(command, queue string, priority int) string {
	return fmt.Sprintf("{command: %q, agents: {queue: %s}, priority: %d}", command, queue, priority)
}

// check fails the spec at once on the first invariant violation.
func (sc *scenario) check() {
	GinkgoHelper()
	if err := watcher.Err(); err != nil {
		StopTrying("the counter watch stopped").Wrap(err).Now()
	}
	if err := sc.mon.Err(); err != nil {
		StopTrying("an invariant failed").Wrap(err).Now()
	}
}

// await waits until every build of the scenario ended, reading every job
// each progressEvery for the monitor, and fails at the first violation.
func (sc *scenario) await(ctx context.Context, timeout time.Duration) map[string]devroute.BuildResponse {
	GinkgoHelper()
	out := map[string]devroute.BuildResponse{}
	var read time.Time
	Eventually(ctx, func(g Gomega) {
		sc.check()
		if time.Since(read) >= progressEvery {
			read = time.Now()
			jobs, _ := sc.items(ctx)
			sc.mon.Progress(read, jobs)
			sc.check()
		}
		for _, id := range sc.builds {
			if b, ok := out[id]; ok && state.Build.Terminal(state.BuildState(b.State)) {
				continue
			}
			var b devroute.BuildResponse
			dev(ctx, http.MethodGet, "builds/"+id, nil, &b)
			out[id] = b
			g.Expect(state.Build.Terminal(state.BuildState(b.State))).To(BeTrue(), "build %s is %s", id, b.State)
		}
	}).WithTimeout(timeout).WithPolling(2 * time.Second).Should(Succeed())
	return out
}

// items reads the scenario's jobs, and their environments.
func (sc *scenario) items(ctx context.Context) ([]monitor.Job, []monitor.Env) {
	GinkgoHelper()
	allJobs, allEnvs := dump(ctx)
	var jobs []monitor.Job
	mine := map[string]bool{}
	for _, j := range allJobs {
		if slices.Contains(sc.builds, j.BuildID) {
			jobs = append(jobs, j.job())
			mine[j.ID] = true
		}
	}
	var envs []monitor.Env
	for _, env := range allEnvs {
		if mine[env.JobID] {
			envs = append(envs, env.env())
		}
	}
	return jobs, envs
}

// end checks what every scenario leaves behind once its builds ended:
// every job ended and every environment terminated or failed (R1, R2), the
// counters back at zero with no drift (R11, R12), and at least minPeak
// environments held at once (R36). It records the scenario for the report
// and returns its job items.
func (sc *scenario) end(ctx context.Context) []item {
	GinkgoHelper()
	watcher.watching(nil)
	sc.check()
	var mine []item
	Eventually(ctx, func(g Gomega) {
		jobs, envs := sc.items(ctx)
		g.Expect(monitor.Ended(jobs, envs)).To(Succeed())
	}).WithTimeout(4 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
	Eventually(ctx, audit).WithTimeout(2*time.Minute).WithPolling(5*time.Second).Should(Succeed(), "the counters at zero, with no drift")

	allJobs, allEnvs := dump(ctx)
	created, reserved := map[string]time.Time{}, map[string]time.Time{}
	for _, j := range allJobs {
		if slices.Contains(sc.builds, j.BuildID) {
			mine = append(mine, j)
			t, err := time.Parse(time.RFC3339Nano, j.CreatedAt)
			Expect(err).NotTo(HaveOccurred(), "job %s's created_at", j.ID)
			created[j.ID] = t
		}
	}
	for _, env := range allEnvs {
		if _, ok := created[env.JobID]; !ok || env.ReservedAt == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, env.ReservedAt)
		Expect(err).NotTo(HaveOccurred(), "environment %s's reserved_at", env.ID)
		if r, ok := reserved[env.JobID]; !ok || t.Before(r) {
			reserved[env.JobID] = t
		}
	}
	peak, samples := sc.mon.Peak()
	measured = append(measured, report.Scenario{Name: sc.name, From: sc.from, To: time.Now().UTC(), Jobs: len(mine), Peak: peak, Samples: samples, Created: created, Reserved: reserved})
	AddReportEntry("environments at the peak", peak)
	Expect(samples).To(BeNumerically(">", 0))
	Expect(peak).To(BeNumerically(">=", minPeak), "the most environments held at once, over %d samples", samples)
	return mine
}

// audit recounts the capacity counters and fails on drift, or on any
// environment still counted.
func audit(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, filepath.Join(bin, "threshctl"), "capacity", "-audit")
	cmd.Dir, cmd.Env = root, append(os.Environ(), e.Env()...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	if strings.Contains(string(out), `"global":`) {
		return errors.New("environments still counted: " + string(out))
	}
	return nil
}

// serviceLines reads the JSON lines every replica of service logged.
func serviceLines(ctx context.Context, service string) []report.Line {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "docker", "compose", "--project-name", project, "logs", "--no-color", "--no-log-prefix", service)
	cmd.Dir = root
	out, err := cmd.Output()
	Expect(err).NotTo(HaveOccurred(), "docker compose logs %s", service)
	lines, err := report.Parse(service, strings.NewReader(string(out)))
	Expect(err).NotTo(HaveOccurred())
	return lines
}

// measuredServices are the services whose lines the report reads.
var measuredServices = []string{"edge", "reactor", "scheduler", "timers", "thresh-load", "shim-gateway", "shim-streams", "shim-sqs-scheduler", "shim-sqs-timers", "shim-timers", "compactor", "shim-sqs-compactor"}

// writeReport measures every scenario that ran and writes
// docs/load/report.md.
func writeReport(ctx context.Context) {
	GinkgoHelper()
	var lines []report.Line
	for _, svc := range measuredServices {
		lines = append(lines, serviceLines(ctx, svc)...)
	}
	ms := make([]report.Measurements, len(measured))
	for i, sc := range measured {
		ms[i] = report.Measure(sc, lines)
	}
	commit, err := exec.CommandContext(ctx, "git", "-C", root, "rev-parse", "--short", "HEAD").Output()
	Expect(err).NotTo(HaveOccurred())
	h := report.Header{Commit: strings.TrimSpace(string(commit)), Machine: machine(ctx), At: time.Now(), Command: "mise run test:load"}
	f, err := os.Create(filepath.Join(root, "docs", "load", "report.md"))
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(f.Close()).To(Succeed()) }()
	Expect(report.Render(f, h, ms)).To(Succeed())
}

// machine describes the host and the container runtime the run had.
func machine(ctx context.Context) string {
	GinkgoHelper()
	model := runtime.GOOS + "/" + runtime.GOARCH
	if out, err := exec.CommandContext(ctx, "sysctl", "-n", "hw.model", "hw.memsize").Output(); err == nil {
		f := strings.Fields(string(out))
		if len(f) == 2 {
			var mem int64
			_, _ = fmt.Sscan(f[1], &mem)
			model = fmt.Sprintf("%s (%s), %d GiB", f[0], model, mem>>30)
		}
	}
	vm := docker(ctx, "info", "--format", "{{.NCPU}} CPUs and {{.MemTotal}} bytes")
	var cpus int
	var bytes int64
	if _, err := fmt.Sscanf(vm, "%d CPUs and %d bytes", &cpus, &bytes); err == nil {
		vm = fmt.Sprintf("%d CPUs and %.1f GiB", cpus, float64(bytes)/(1<<30))
	}
	return fmt.Sprintf("%s with %d CPUs; the container runtime has %s", model, runtime.NumCPU(), vm)
}
