package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// faultHit is a request the fault proxy (test/faultproxy) acted on.
type faultHit struct {
	Rule    string `json:"rule"`
	Action  string `json:"action"`
	Path    string `json:"path"`
	JobID   string `json:"job_id"`
	Status  int    `json:"status"`
	Copies  []int  `json:"copies"`
	Version uint64 `json:"version"`
	Error   string `json:"error"`
}

// faultControl calls the fault proxy's control API from inside its
// container, sending stdin as the body, and returns the answer.
func faultControl(ctx context.Context, method, path, stdin string) string {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", s.FaultProxy,
		"curl", "--silent", "--show-error", "--fail-with-body", "--request", method, "--data-binary", "@-",
		"http://localhost:"+faultControlPort+path)
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "%s %s:\n%s", method, path, out)
	return string(out)
}

// setFaults replaces the fault proxy's rules with a rules file.
func setFaults(ctx context.Context, rules string) {
	GinkgoHelper()
	faultControl(ctx, "PUT", "/rules", rules)
}

// faultHits returns the requests the fault proxy's rules acted on, by rule.
func faultHits(ctx context.Context) map[string][]faultHit {
	GinkgoHelper()
	out := map[string][]faultHit{}
	for line := range strings.Lines(faultControl(ctx, "GET", "/hits", "")) {
		var h faultHit
		Expect(json.Unmarshal([]byte(line), &h)).To(Succeed(), line)
		out[h.Rule] = append(out[h.Rule], h)
	}
	return out
}

// streamsShim is the streams shim's container.
func streamsShim() string { return s.Endpoints.Project + "-shim-streams-1" }

// redeliver switches the streams shim's redelivery of every batch on or
// off.
func redeliver(ctx context.Context, on bool) {
	GinkgoHelper()
	if on {
		docker(ctx, "exec", streamsShim(), "touch", redeliverFile)
	} else {
		docker(ctx, "exec", streamsShim(), "rm", "-f", redeliverFile)
	}
}

// redeliveries counts the batches the streams shim has delivered twice.
func redeliveries(ctx context.Context) int {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", "logs", streamsShim()).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "%s", out)
	return bytes.Count(out, []byte(`"msg":"redelivered"`))
}

// chunkLines is chunks.yml's output.
func chunkLines() []byte {
	var b bytes.Buffer
	for i := 1; i <= 1500; i++ {
		fmt.Fprintf(&b, "fault line %05d of the chunk scenario\n", i)
	}
	return b.Bytes()
}

// envOf returns the environment that holds job.
func envOf(ctx context.Context, job string) string {
	GinkgoHelper()
	var env string
	Eventually(ctx, func(g Gomega) {
		for _, j := range dumpJobs(ctx, g) {
			if j.ID == job {
				env = j.EnvID
			}
		}
		g.Expect(env).NotTo(BeEmpty())
	}).WithTimeout(time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	return env
}

// answered2xx counts the requests of op the edge answered below 300 that
// match.
func answered2xx(requests []edgeRequest, op string, match func(edgeRequest) bool) int {
	n := 0
	for _, r := range requests {
		if r.Op == op && r.Status/100 == 2 && match(r) {
			n++
		}
	}
	return n
}

// Every probabilistic rule and random kill draws from a source seeded with
// the run's random seed, which a spec records: `--seed` gives the same
// draws in the same order.
var _ = Describe("Thresh's invariants under injected faults", Serial, Label(testsupport.Acceptance, testsupport.E2E, "faults"), func() {
	var seed uint64

	BeforeEach(func() {
		tracked = nil
		seed = uint64(GinkgoRandomSeed())
		AddReportEntry("fault seed", seed)
	})

	AfterEach(func(ctx SpecContext) {
		faultControl(ctx, "DELETE", "/rules", "")
		redeliver(ctx, false)
		expectInvariants(ctx)
	}, NodeTimeout(8*time.Minute))

	// run submits file, tracks its build and waits for it to end.
	run := func(ctx SpecContext, file string, timeout time.Duration) devroute.BuildResponse {
		GinkgoHelper()
		id := start(ctx, "hello", file)
		track(id)
		return await(ctx, id, timeout)
	}

	Describe("responses lost after Thresh applied the request", Label(testsupport.Req(8), testsupport.Req(9), testsupport.Req(2),
		testsupport.Op("job.acquire"), testsupport.Op("job.start"), testsupport.Op("job.finish")), func() {
		// The finish Thresh applied ends the job, and the job's end tears
		// its environment down at once (R1), before the agent's retry,
		// which waits 2 seconds or more (docs/specs/014); so the proxy
		// sends the finish again itself while the job's token is live.
		It("ends the job with one finished transition when the agent retries acquire and start, and the finish is sent again", func(ctx SpecContext) {
			setFaults(ctx, fmt.Sprintf(`seed: %d
rules:
  - {name: acquire-lost, method: PUT, path: '^/v3/jobs/[^/]+/acquire$', action: drop-response, times: 1}
  - {name: start-lost, method: PUT, path: '^/v3/jobs/[^/]+/start$', action: drop-response, times: 1}
  - {name: finish-lost, method: PUT, path: '^/v3/jobs/[^/]+/finish$', action: drop-response, copies: 1, times: 1}
`, seed))
			b := run(ctx, "faults/one-job.yml", 5*time.Minute)
			j := onlyJob(b)
			Expect(b.State).To(Equal("passed"), "seed %d", seed)
			Expect(j.State).To(Equal("finished"))
			Expect(j.ExitStatus).To(Equal("0"))

			hits := faultHits(ctx)
			for _, rule := range []string{"acquire-lost", "start-lost", "finish-lost"} {
				Expect(hits[rule]).To(ConsistOf(And(HaveField("JobID", j.ID), HaveField("Status", BeNumerically("~", 200, 99)), HaveField("Error", BeEmpty()))),
					"%s: Thresh applied the request whose answer was lost", rule)
			}

			By("the agent's retries of acquire and start, each answered 2xx")
			requests := edgeRequests(ctx)
			env := envOf(ctx, j.ID)
			logged := func(op string) []edgeRequest {
				return slices.DeleteFunc(slices.Clone(requests), func(r edgeRequest) bool { return r.Op != op || (r.JobID != j.ID && r.EnvID != env) })
			}
			Expect(answered2xx(requests, "job.acquire", func(r edgeRequest) bool { return r.EnvID == env })).To(BeNumerically(">=", 2), "%+v", logged("job.acquire"))
			Expect(answered2xx(requests, "job.start", func(r edgeRequest) bool { return r.JobID == j.ID })).To(BeNumerically(">=", 2), "%+v", logged("job.start"))
			Expect(hits["finish-lost"][0].Copies).To(HaveExactElements(BeNumerically("~", 200, 99)), "the finish sent again")
			Expect(answered2xx(requests, "job.finish", func(r edgeRequest) bool { return r.JobID == j.ID })).To(BeNumerically(">=", 2), "%+v", logged("job.finish"))
			Expect(logged("job.finish")).To(HaveEach(HaveField("Status", BeNumerically("~", 200, 99))))

			By("no transition after the finish Thresh applied first, and one environment")
			var now devroute.Job
			get(ctx, Default, "jobs/"+j.ID, &now)
			Expect(now.Version).To(Equal(hits["finish-lost"][0].Version), "the retried finish moved the job again")
			Expect(created(j.ID)).To(Equal(1))
		}, SpecTimeout(10*time.Minute))
	})

	Describe("log chunk uploads refused and repeated", Label(testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
		// The first two uploads are refused and the next two repeated, so
		// both faults happen whatever the draws; then a draw repeats 10%
		// of uploads, and refuses 2/9 of the rest, 20% of all.
		It("reads the log back byte-identical with 20% of chunk uploads answered 503 and 10% sent twice", func(ctx SpecContext) {
			setFaults(ctx, fmt.Sprintf(`seed: %d
rules:
  - {name: refused, method: POST, path: '^/v3/jobs/[^/]+/chunks$', action: status, status: 503, times: 2}
  - {name: repeated, method: POST, path: '^/v3/jobs/[^/]+/chunks$', action: duplicate, copies: 1, times: 2}
  - {name: repeated-drawn, method: POST, path: '^/v3/jobs/[^/]+/chunks$', action: duplicate, copies: 1, probability: 0.1}
  - {name: refused-drawn, method: POST, path: '^/v3/jobs/[^/]+/chunks$', action: status, status: 503, probability: 0.2222}
`, seed))
			b := run(ctx, "faults/chunks.yml", 5*time.Minute)
			j := onlyJob(b)
			Expect(b.State).To(Equal("passed"), "seed %d", seed)

			hits := faultHits(ctx)
			Expect(hits["refused"]).To(HaveLen(2))
			Expect(hits["repeated"]).To(HaveLen(2))
			Expect(append(hits["repeated"], hits["repeated-drawn"]...)).To(HaveEach(And(HaveField("Status", BeNumerically("~", 200, 99)), HaveField("Copies", HaveEach(BeNumerically("~", 200, 99))))),
				"a repeated chunk is accepted again")
			GinkgoWriter.Printf("seed %d: %d uploads refused, %d repeated\n", seed, len(hits["refused"])+len(hits["refused-drawn"]), len(hits["repeated"])+len(hits["repeated-drawn"]))
			expectLogIntact(ctx, j.ID, chunkLines())
		}, SpecTimeout(10*time.Minute))
	})

	Describe("environment containers killed mid-job", Label(testsupport.Req(1), testsupport.Req(21)), func() {
		It("ends every job of ten whose containers are killed at random points, and leaves no container", func(ctx SpecContext) {
			rng := rand.New(rand.NewPCG(seed, seed))
			id := start(ctx, "hello", "faults/kill.yml")
			track(id)
			var originals []string
			Eventually(ctx, func(g Gomega) {
				originals = nil
				for _, j := range dumpJobs(ctx, g) {
					if j.BuildID == id && j.RetryOf == "" {
						originals = append(originals, j.ID)
					}
				}
				g.Expect(originals).To(HaveLen(10))
			}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())

			By("killing each job's container a random 0 to 12 seconds after the job starts, while it sleeps 20")
			var (
				wg     sync.WaitGroup
				mu     sync.Mutex
				killed = map[string]string{}
			)
			deadline := time.Now().Add(10 * time.Minute)
			for len(killed) < len(originals) {
				Expect(time.Now().Before(deadline)).To(BeTrue(), "seed %d: only %d of the jobs started", seed, len(killed))
				for _, j := range dumpJobs(ctx, Default) {
					mu.Lock()
					_, seen := killed[j.ID]
					mu.Unlock()
					if seen || j.State != "running" || !slices.Contains(originals, j.ID) {
						continue
					}
					container := docker(ctx, "ps", "--quiet", "--filter", "label=thresh.job_id="+j.ID)
					Expect(container).NotTo(BeEmpty(), "running job %s has no container", j.ID)
					after := time.Duration(rng.Int64N(int64(12 * time.Second)))
					mu.Lock()
					killed[j.ID] = "scheduled"
					mu.Unlock()
					wg.Go(func() {
						time.Sleep(after)
						out, err := exec.CommandContext(ctx, "docker", "kill", container).CombinedOutput()
						mu.Lock()
						defer mu.Unlock()
						killed[j.ID] = "killed after " + after.String()
						if err != nil {
							killed[j.ID] = "not killed after " + after.String() + ": " + strings.TrimSpace(string(out))
						}
					})
				}
				time.Sleep(time.Second)
			}
			wg.Wait()
			GinkgoWriter.Printf("seed %d: %v\n", seed, killed)
			Expect(killed).To(HaveEach(HavePrefix("killed after")), "seed %d", seed)
			await(ctx, id, 10*time.Minute)

			By("each killed job ending lost with exit -1, and retried")
			Eventually(ctx, func(g Gomega) {
				jobs := dumpJobs(ctx, g)
				for _, o := range originals {
					i := slices.IndexFunc(jobs, func(j jobItem) bool { return j.ID == o })
					g.Expect(i).NotTo(Equal(-1))
					j := jobs[i]
					g.Expect(j.State).To(Equal("lost"), "job %s, seed %d", o, seed)
					g.Expect(j.Finish).NotTo(BeNil())
					g.Expect(j.Finish.ExitStatus).To(Equal("-1"), "job %s", o)
					g.Expect(slices.ContainsFunc(jobs, func(r jobItem) bool { return r.RetryOf == o })).To(BeTrue(), "lost job %s wasn't retried", o)
				}
			}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
			// expectInvariants, after the spec, waits up to 3 minutes for
			// every environment container to be gone, inside the 5-minute
			// teardown grace (internal/domain/config/deadlines.go).
		}, SpecTimeout(20*time.Minute))
	})

	Describe("reactor batches delivered twice", Label(testsupport.Req(20)), func() {
		// A handler that applied a batch's effect twice would show as a
		// job moved more often, or a counter past the global limit of 2
		// (testdata/config.yaml); how high a counter rose below the limit
		// depends on when the samples fell, so the runs aren't compared on
		// it.
		It("ends a build in the same states, versions and counters as when each batch is delivered once", func(ctx SpecContext) {
			type outcome struct {
				Build string
				// Jobs are each job's state, exit status and version, in
				// the build's order.
				Jobs     []string
				Capacity counts
			}
			observe := func() outcome {
				GinkgoHelper()
				smp := sample(ctx)
				b := run(ctx, "faults/redeliver.yml", 5*time.Minute)
				expectSettled(ctx)
				peak, executing, samples := smp.stop()
				Expect(samples).To(BeNumerically(">", 0))
				Expect(peak).To(BeNumerically("<=", 2), "the global counter")
				Expect(executing).To(BeNumerically("<=", 2), "an executing counter")
				o := outcome{Build: b.State}
				for _, j := range b.Jobs {
					o.Jobs = append(o.Jobs, fmt.Sprintf("%s %s v%d", j.State, j.ExitStatus, j.Version))
				}
				c, err := capacity(ctx, false)
				Expect(err).NotTo(HaveOccurred())
				o.Capacity = c
				return o
			}
			once := observe()

			redeliver(ctx, true)
			before := redeliveries(ctx)
			twice := observe()
			Expect(redeliveries(ctx)).To(BeNumerically(">", before), "the shim delivered no batch twice")
			Expect(twice).To(Equal(once))
		}, SpecTimeout(15*time.Minute))
	})

	Describe("concurrent acquires of one job", Label(testsupport.Req(9), testsupport.Op("job.acquire")), func() {
		// Acquire refuses an environment other than the one reserved for
		// the job before it writes anything
		// (internal/domain/job/run.go), and the isolation suite shows
		// that refusal; the race that could make two owners is the
		// reserved environment's agent acquiring more than once at a time.
		It("answers five concurrent acquires by its agent with the one job, which one environment holds", func(ctx SpecContext) {
			setFaults(ctx, fmt.Sprintf(`seed: %d
rules:
  - {name: fan-out, method: PUT, path: '^/v3/jobs/[^/]+/acquire$', action: duplicate, copies: 4, times: 1}
`, seed))
			b := run(ctx, "faults/one-job.yml", 5*time.Minute)
			j := onlyJob(b)
			Expect(b.State).To(Equal("passed"))
			hits := faultHits(ctx)["fan-out"]
			Expect(hits).To(ConsistOf(And(HaveField("JobID", j.ID), HaveField("Status", 200), HaveField("Copies", HaveExactElements(200, 200, 200, 200)))))
			env := envOf(ctx, j.ID)
			Expect(answered2xx(edgeRequests(ctx), "job.acquire", func(r edgeRequest) bool { return r.EnvID == env })).To(BeNumerically(">=", 5))
			Expect(created(j.ID)).To(Equal(1))
		}, SpecTimeout(10*time.Minute))
	})
})
