package load_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/test/load/monitor"
	"github.com/steading-ai/thresh/test/load/report"
)

// A normal job runs normalFor, logging normalRate bytes a second, long
// enough that the scenarios hold minPeak environments at once.
const (
	normalFor  = 90 * time.Second
	normalRate = 100
)

func normal(d time.Duration) string {
	return fmt.Sprintf("synthetic:normal:%ds:%dbps", int(d/time.Second), normalRate)
}

// expectWhole checks every one of jobs' stored log is the log its normal
// behaviour of d writes: complete and in order (R10).
func expectWhole(ctx context.Context, jobs []string, d time.Duration) {
	GinkgoHelper()
	for _, id := range jobs {
		Expect(monitor.Whole(id, tgt.log(ctx, id), synthetic.Log(id, int64(d/time.Second)*normalRate))).To(Succeed())
	}
}

func byID(jobs []item) map[string]item {
	out := make(map[string]item, len(jobs))
	for _, j := range jobs {
		out[j.ID] = j
	}
	return out
}

func exit(j item) string {
	if j.Finish == nil {
		return ""
	}
	return j.Finish.ExitStatus
}

var _ = Describe("Load scenarios", Serial, Label(testsupport.Acceptance, testsupport.Load, testsupport.Req(36)), func() {
	It("saturates a global limit of 200 with 600 jobs across 6 pipelines and 3 queues at mixed priorities, never oversubscribing", Label(testsupport.Req(11), testsupport.Req(12), testsupport.Req(14)), func(ctx SpecContext) {
		sc := begin("Saturation")
		d := tgt.hold(normalFor)
		queues := []string{"a", "a", "b", "b", "c", "c"}
		var all []string
		for p := range 6 {
			steps := make([]string, 100)
			for i := range steps {
				steps[i] = step(normal(d), queues[p], i%3)
			}
			all = append(all, sc.submit(ctx, fmt.Sprintf("load-%d", p+1), steps)...)
		}
		builds := sc.await(ctx, 20*time.Minute)
		for id, b := range builds {
			Expect(b).To(Equal(state.BuildPassed), "build %s", id)
		}
		jobs := byID(sc.end(ctx))
		Expect(jobs).To(HaveLen(600))
		for _, id := range all {
			Expect(jobs[id].State).To(Equal("finished"), "job %s", id)
			Expect(exit(jobs[id])).To(Equal("0"), "job %s", id)
		}
		expectWhole(ctx, all, d)
	}, SpecTimeout(40*time.Minute))

	It("takes a burst of 400 jobs and drains, leaving no environment and no invocation for 60 seconds", Label(testsupport.Req(17), testsupport.Req(1)), func(ctx SpecContext) {
		sc := begin("Burst and drain")
		burstFor := tgt.hold(60 * time.Second)
		queues := []string{"a", "b", "c", "a"}
		var all []string
		for p := range 4 {
			steps := make([]string, 100)
			for i := range steps {
				steps[i] = step(normal(burstFor), queues[p], 0)
			}
			all = append(all, sc.submit(ctx, fmt.Sprintf("load-%d", p+1), steps)...)
		}
		for id, b := range sc.await(ctx, 15*time.Minute) {
			Expect(b).To(Equal(state.BuildPassed), "build %s", id)
		}
		Expect(sc.end(ctx)).To(HaveLen(400))
		expectWhole(ctx, all, burstFor)

		if !tgt.logs() {
			// The shims' and the scheduler's invocation lines are the
			// functions' logs, in CloudWatch on a deployment, so what
			// the drain leaves is read from the items and counters.
			By("no environment live or reserved, and every counter at zero, for 60 seconds once drained")
			quietByItems(ctx)
			return
		}
		By("the streams and timers shims, and the scheduler, invoking nothing for 60 seconds once drained")
		// The lines carry the containers' clock, which skewTolerance
		// bounds against the host's.
		quiet := time.Minute + skewTolerance
		drained := time.Now()
		Eventually(ctx, func(g Gomega) {
			now := time.Now()
			g.Expect(now.Sub(drained)).To(BeNumerically(">=", quiet))
			var busy []report.Line
			for _, svc := range []string{"shim-streams", "shim-timers", "scheduler"} {
				for _, l := range tgt.lines(ctx, svc) {
					if l.Time.After(now.Add(-quiet)) && slices.Contains([]string{"delivered", "fired", "invocation"}, l.Msg) {
						busy = append(busy, l)
					}
				}
			}
			g.Expect(busy).To(BeEmpty(), "invocations in the last minute")
		}).WithTimeout(8 * time.Minute).WithPolling(15 * time.Second).Should(Succeed())
	}, SpecTimeout(40*time.Minute))

	It("resolves 250 jobs whose agents crash, stall or finish twice behind an edge answering 2% of requests 503", Label(testsupport.Req(21), testsupport.Req(8), testsupport.Req(9), testsupport.Req(20)), func(ctx SpecContext) {
		seed := GinkgoRandomSeed()
		AddReportEntry("fault seed", seed)
		tgt.setFaults(ctx, fmt.Sprintf("seed: %d\nrules:\n  - {name: edge-503, path: '^/v3/', action: status, status: 503, probability: 0.02}\n", seed))
		DeferCleanup(tgt.setFaults, context.WithoutCancel(ctx), "")

		sc := begin("Chaos")
		d := tgt.hold(normalFor)
		queues := []string{"a", "b", "c"}
		const crash = "synthetic:crash_after:start:first"
		kinds := map[string][]string{}
		for p := range 5 {
			steps := make([]string, 50)
			var cmds []string
			for i := range steps {
				k := p*50 + i
				q := queues[k%3]
				switch {
				case k%10 == 0:
					cmds = append(cmds, crash)
					steps[i] = fmt.Sprintf("{command: %q, agents: {queue: %s}, retry: {automatic: [{exit_status: -1, limit: 1}]}}", crash, q)
				case k%20 == 1:
					cmds = append(cmds, "synthetic:stall_heartbeat")
					steps[i] = step("synthetic:stall_heartbeat", q, 0)
				case k%20 == 11:
					cmds = append(cmds, "synthetic:duplicate_finish")
					steps[i] = step("synthetic:duplicate_finish:30s", q, 0)
				default:
					cmds = append(cmds, "normal")
					steps[i] = step(normal(d), q, 0)
				}
			}
			for i, id := range sc.submit(ctx, fmt.Sprintf("load-%d", p+1), steps) {
				kinds[cmds[i]] = append(kinds[cmds[i]], id)
			}
		}
		Expect(kinds[crash]).To(HaveLen(25), "10%")
		Expect(kinds["synthetic:stall_heartbeat"]).To(HaveLen(13), "5%")
		Expect(kinds["synthetic:duplicate_finish"]).To(HaveLen(12), "5%")
		sc.await(ctx, 20*time.Minute)
		jobs := sc.end(ctx)
		by := byID(jobs)

		By("each crashed agent's job lost with exit -1 and passing on its automatic retry (R21)")
		for _, id := range kinds[crash] {
			Expect(by[id].State).To(Equal("lost"), "job %s", id)
			Expect(exit(by[id])).To(Equal("-1"), "job %s", id)
			i := slices.IndexFunc(jobs, func(j item) bool { return j.RetryOf == id })
			Expect(i).NotTo(Equal(-1), "job %s was retried", id)
			Expect(jobs[i].State).To(Equal("finished"), "job %s's retry", id)
			Expect(exit(jobs[i])).To(Equal("0"), "job %s's retry", id)
		}
		By("each stalled agent's job lost with exit -1 (R21)")
		for _, id := range kinds["synthetic:stall_heartbeat"] {
			Expect(by[id].State).To(Equal("lost"), "job %s", id)
			Expect(exit(by[id])).To(Equal("-1"), "job %s", id)
		}
		By("every job that finished twice recorded once, at the version a job that finished once has (R8, R20)")
		versions := map[uint64][]string{}
		for _, id := range append(slices.Clone(kinds["normal"]), kinds["synthetic:duplicate_finish"]...) {
			Expect(by[id].State).To(Equal("finished"), "job %s", id)
			Expect(exit(by[id])).To(Equal("0"), "job %s", id)
			versions[by[id].Version] = append(versions[by[id].Version], id)
		}
		Expect(versions).To(HaveLen(1), "every finished job's version: %v", versions)
		expectWhole(ctx, kinds["normal"], d)

		if !tgt.logs() {
			By("one environment acting for each job: every request about a job an agent sent that was answered below 400 came from the job's own environment (R9)")
			checked := 0
			for _, x := range tgt.agentExchanges() {
				j, ok := by[x.Job]
				if !ok || !slices.Contains(jobRequests, x.Op) || x.Status == 0 || x.Status >= 400 {
					continue
				}
				checked++
				Expect(x.Env).To(Equal(j.EnvID), "a %s request for job %s from another environment", x.Op, x.Job)
			}
			Expect(checked).To(BeNumerically(">", 0), "the agents' requests about the scenario's jobs")
			return
		}
		By("one environment acting for each job: every job-token request the edge answered below 400 came from the job's own (R9)")
		for _, l := range tgt.lines(ctx, "edge") {
			job, _ := l.Fields["job_id"].(string)
			env, _ := l.Fields["env_id"].(string)
			status, _ := l.Fields["status"].(float64)
			if j, ok := by[job]; ok && status < 400 {
				Expect(env).To(Equal(j.EnvID), "a request for job %s from another environment: %v", job, l.Fields)
			}
		}
	}, SpecTimeout(40*time.Minute))

	It("reserves each of 5 small pipelines' first job within the fair-share bound while another floods 1,000 jobs", Label(testsupport.Req(16)), func(ctx SpecContext) {
		sc := begin("Fairness")
		floodFor := tgt.hold(60 * time.Second)
		for range 5 {
			steps := make([]string, 200)
			for i := range steps {
				steps[i] = step(normal(floodFor), "a", 0)
			}
			sc.submit(ctx, "load-1", steps)
		}
		By("the flood holding every environment before the small pipelines submit")
		Eventually(ctx, func() int {
			sc.check()
			peak, _ := sc.mon.Peak()
			return peak
		}).WithTimeout(5 * time.Minute).WithPolling(time.Second).Should(BeNumerically(">=", minPeak))

		var small []string
		for p := 2; p <= 6; p++ {
			steps := make([]string, 10)
			for i := range steps {
				steps[i] = step(normal(10*time.Second), "a", 0)
			}
			small = append(small, sc.submit(ctx, fmt.Sprintf("load-%d", p), steps)[0])
		}
		for id, b := range sc.await(ctx, 20*time.Minute) {
			Expect(b).To(Equal(state.BuildPassed), "build %s", id)
		}
		sc.end(ctx)

		By("counting, for each small pipeline's first job, the rounds over queue a before its own: at most the aging threshold plus the pipelines eligible (ADR 0005)")
		// Each small pipeline's first job becomes runnable once the reactor
		// applies its build, after its item is written, and no item keeps
		// when. ready is the job's created_at, a lower bound on the
		// container clock reserved_at is on, so a round between it and the
		// job becoming runnable counts against the job.
		jobs, envs := dump(ctx)
		pipelineOf, ready := map[string]string{}, map[string]time.Time{}
		for _, j := range jobs {
			if p, ok := sc.pipeline[j.BuildID]; ok {
				pipelineOf[j.ID] = p
				t, err := time.Parse(time.RFC3339Nano, j.CreatedAt)
				Expect(err).NotTo(HaveOccurred())
				ready[j.ID] = t
			}
		}
		// Every job of the scenario runs on queue a, so each of its
		// reservations is a round in queue a.
		var rounds []reservedEnv
		for _, env := range envs {
			p, ok := pipelineOf[env.JobID]
			if !ok || env.ReservedAt == "" {
				continue
			}
			t, err := time.Parse(time.RFC3339Nano, env.ReservedAt)
			Expect(err).NotTo(HaveOccurred())
			rounds = append(rounds, reservedEnv{job: env.JobID, pipeline: p, at: t})
		}
		const bound = scheduler.DefaultAging + 6
		for _, id := range small {
			var mine time.Time
			for _, r := range rounds {
				if r.job == id && (mine.IsZero() || r.at.Before(mine)) {
					mine = r.at
				}
			}
			Expect(mine).NotTo(BeZero(), "job %s's environment's reservation", id)
			var before []string
			for _, r := range rounds {
				if r.at.After(ready[id]) && r.at.Before(mine) {
					before = append(before, r.pipeline)
				}
			}
			AddReportEntry("rounds before "+pipelineOf[id]+"'s first job", len(before))
			Expect(len(before)+1).To(BeNumerically("<=", bound), "the rounds up to job %s's (%s), from %s to %s, served %v", id, pipelineOf[id], ready[id], mine, before)
		}
	}, SpecTimeout(40*time.Minute))
})

// jobRequests are the agent's operations about its job, each answered
// only for the environment that holds it.
var jobRequests = []string{"job.acquire", "job.start", "job.state", "job.finish", "logs.chunk.upload"}

// reservedEnv is one reservation: the job, its pipeline and when.
type reservedEnv struct {
	job, pipeline string
	at            time.Time
}
