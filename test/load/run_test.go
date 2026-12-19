package load_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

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
	id, jobs := tgt.submit(ctx, pipeline, steps)
	Expect(jobs).To(HaveLen(len(steps)))
	sc.builds = append(sc.builds, id)
	if sc.pipeline == nil {
		sc.pipeline = map[string]string{}
	}
	sc.pipeline[id] = pipeline
	return jobs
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
	if err := tgt.err(); err != nil {
		StopTrying("the target stopped serving the run").Wrap(err).Now()
	}
}

// await waits until every build of the scenario ended, reading every job
// each progressEvery for the monitor, and fails at the first violation.
func (sc *scenario) await(ctx context.Context, timeout time.Duration) map[string]state.BuildState {
	GinkgoHelper()
	out := map[string]state.BuildState{}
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
			if b, ok := out[id]; ok && state.Build.Terminal(b) {
				continue
			}
			b := tgt.buildState(ctx, id)
			out[id] = b
			g.Expect(state.Build.Terminal(b)).To(BeTrue(), "build %s is %s", id, b)
		}
	}).WithTimeout(timeout).WithPolling(tgt.pollEvery()).Should(Succeed())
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
	out, err := threshctlCmd(ctx, "capacity", "-audit").CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	if strings.Contains(string(out), `"global":`) {
		return errors.New("environments still counted: " + string(out))
	}
	return nil
}
