package load_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/test/load/monitor"
	"github.com/steading-ai/thresh/test/load/report"
)

func TestLoad(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "load suite")
}

var (
	root string
	// bin holds the commands the suite builds for this host.
	bin string
	// tgt is the control plane the run loads.
	tgt     target
	watcher *watch
	// measured are the scenarios that ran, for the report.
	measured []report.Scenario
)

var _ = BeforeSuite(func(ctx SpecContext) {
	tgt = selectTarget()
	var err error
	root, err = devstack.Root()
	Expect(err).NotTo(HaveOccurred())
	bin, err = os.MkdirTemp("", "thresh-load-")
	Expect(err).NotTo(HaveOccurred())
	// Cleanups run last first, each whether or not another failed.
	DeferCleanup(os.RemoveAll, bin)
	goBuild(ctx, bin, nil, "./cmd/threshctl")

	tgt.up(ctx)
	Expect(tgt.clockSkew(ctx)).To(BeNumerically("<=", skewTolerance), "the control plane's clock against the host's")

	watcher = startWatch()
	DeferCleanup(watcher.stop)
}, NodeTimeout(30*time.Minute))

// skewTolerance is how far the control plane's clock may be from the
// host's. A scenario compares the host's times with log lines and items
// stamped on the control plane's clock, so it allows this much either
// way.
const skewTolerance = 2 * time.Second

// The report is written once every scenario ran, whether or not one
// failed, so a failed run still says what it measured.
var _ = AfterSuite(func(ctx SpecContext) {
	if len(measured) == 0 {
		return
	}
	tgt.writeReport(ctx, measured)
}, NodeTimeout(10*time.Minute))

// goBuild builds pkgs into bin, with env added to the environment.
func goBuild(ctx context.Context, dir string, env []string, pkgs ...string) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "go", append([]string{"build", "-trimpath", "-o", dir + string(filepath.Separator)}, pkgs...)...)
	cmd.Dir, cmd.Env = root, append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "go build %v:\n%s", pkgs, out)
}

// threshctlCmd is threshctl's command for the target, running command
// with args.
func threshctlCmd(ctx context.Context, command string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, filepath.Join(bin, "threshctl"), tgt.ctl(command, args...)...)
	cmd.Dir, cmd.Env = root, append(os.Environ(), tgt.ctlEnv()...)
	return cmd
}

// threshctl runs threshctl against the target and returns its output.
func threshctl(ctx context.Context, command string, args ...string) []byte {
	GinkgoHelper()
	cmd := threshctlCmd(ctx, command, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	Expect(cmd.Run()).To(Succeed(), "threshctl %v: %s", cmd.Args[1:], stderr.String())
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

// dump reads every job and environment item of the target's table.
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

// host describes the machine the suite runs on.
func host(ctx context.Context) string {
	model := runtime.GOOS + "/" + runtime.GOARCH
	if out, err := exec.CommandContext(ctx, "sysctl", "-n", "hw.model", "hw.memsize").Output(); err == nil {
		f := strings.Fields(string(out))
		if len(f) == 2 {
			var mem int64
			_, _ = fmt.Sscan(f[1], &mem)
			model = fmt.Sprintf("%s (%s), %d GiB", f[0], model, mem>>30)
		}
	}
	return fmt.Sprintf("%s with %d CPUs", model, runtime.NumCPU())
}

// watch runs threshctl capacity -watch for the whole suite and hands each
// sample to the sampler watching, if any: the monitor of the scenario
// running, or a check of its own.
type watch struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu  sync.Mutex
	mon sampler
	err error
}

// sampler takes the counter samples.
type sampler interface {
	Sample(monitor.Sample)
}

// sampleInterval is how often the counters are sampled.
const sampleInterval = 500 * time.Millisecond

func startWatch() *watch {
	GinkgoHelper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &watch{cancel: cancel, done: make(chan struct{})}
	cmd := threshctlCmd(ctx, "capacity", "-watch", sampleInterval.String())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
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
func (w *watch) watching(m sampler) {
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
