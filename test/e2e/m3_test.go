package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// jobExpiry is the stack's job expiry, the suite's
// THRESH_DEADLINE_JOB_EXPIRY_SECONDS.
const jobExpiry = 3 * time.Minute

// The limits testdata/config.yaml seeds, which each Milestone 3 spec
// restores.
const (
	seededGlobal   int32 = 2
	seededQueue    int32 = 2
	seededSpending int64 = 100000000
)

var _ = Describe("Milestone 3: capacity, queueing and fairness", Ordered, Serial, Label(testsupport.Acceptance, testsupport.E2E, "milestone:m3"), func() {
	var op *operator

	BeforeAll(func(ctx SpecContext) {
		op = newOperator(ctx)
	})

	// Every spec ends with the counters matching what their
	// environments and jobs give, and nothing holding capacity.
	// A failed spec skips the rest, so its own failure is reported
	// without waiting for the builds it left running.
	AfterEach(func(ctx SpecContext) {
		if CurrentSpecReport().Failed() {
			return
		}
		expectSettled(ctx)
	})

	It("runs twelve jobs under a global limit of 3, never holding more than 3 environments", Label(testsupport.Req(11), testsupport.Req(12), testsupport.Req(14)), func(ctx SpecContext) {
		op.setLimits(ctx, 3, nil)
		DeferCleanup(op.setLimits, seededGlobal, new(seededQueue))

		smp := sample(ctx)
		b := await(ctx, start(ctx, "hello", "m3-saturate.yml"), 8*time.Minute)
		peak, executing, samples := smp.stop()

		Expect(b.State).To(Equal("passed"))
		Expect(b.Jobs).To(HaveLen(12))
		for _, j := range b.Jobs {
			Expect(j.State).To(Equal("finished"), j.ID)
			Expect(j.ExitStatus).To(Equal("0"), j.ID)
		}
		AddReportEntry("capacity samples", ReportEntryVisibilityAlways, map[string]int{"samples": samples, "peak environments": peak, "peak executing": executing})
		Expect(samples).To(BeNumerically(">=", 20), "the sampler read the counters every 500 ms through the build")
		Expect(peak).To(Equal(3), "the global counter reached the limit and never passed it")
		Expect(executing).To(BeNumerically("<=", 3), "no more jobs executed at once than environments the limit allows")
		for _, j := range b.Jobs {
			Expect(created(j.ID)).To(Equal(1), j.ID)
			Eventually(ctx, func() []string { return environments(ctx, "thresh.job_id", j.ID) }).WithTimeout(2*time.Minute).Should(BeEmpty(), "job %s's environment is destroyed", j.ID)
		}
	}, SpecTimeout(10*time.Minute))

	It("starts a priority-5 job before four priority-0 jobs queued ahead of it at a limit of 1", Label(testsupport.Req(15)), func(ctx SpecContext) {
		op.setLimits(ctx, 1, new(seededQueue))
		DeferCleanup(op.setLimits, seededGlobal, new(seededQueue))

		// The block holds the only slot until every other job is queued
		// behind it, and the spec cancels it to free the slot.
		block := start(ctx, "hello", "m3-block.yml")
		Eventually(ctx, func(g Gomega) {
			g.Expect(states(jobsOf(ctx, g, block))).To(ConsistOf("running"))
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())

		prio := start(ctx, "hello", "m3-priority.yml")
		Eventually(ctx, func(g Gomega) {
			g.Expect(states(jobsOf(ctx, g, prio))).To(HaveExactElements("runnable", "runnable", "runnable", "runnable", "runnable"))
		}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())

		threshDev(ctx, "cancel", "-reason", "m3_test.go: every job is queued", block)
		Expect(await(ctx, block, 3*time.Minute).State).To(Equal("canceled"))
		Expect(await(ctx, prio, 5*time.Minute).State).To(Equal("passed"))
		jobs := jobsOf(ctx, Default, prio)
		var high item
		var low []item
		for _, j := range jobs {
			if j.Priority == 5 {
				high = j
			} else {
				low = append(low, j)
			}
		}
		Expect(low).To(HaveLen(4))
		for _, j := range low {
			Expect(at(j.AcquiredAt)).To(BeTemporally(">", at(high.AcquiredAt)), "a priority-0 job acquired before the priority-5 one")
		}
	}, SpecTimeout(10*time.Minute))

	It("starts another pipeline's job within 2 passes while a pipeline has 30 queued", Label(testsupport.Req(16)), func(ctx SpecContext) {
		flood := start(ctx, "hello", "m3-flood.yml")
		Eventually(ctx, func(g Gomega) {
			st := states(jobsOf(ctx, g, flood))
			g.Expect(st).To(HaveLen(30))
			g.Expect(count(st, "runnable")).To(BeNumerically(">=", 26), "the flood is queued")
			g.Expect(count(st, "running")).To(Equal(int(seededGlobal)), "the flood holds every environment")
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())

		other := start(ctx, "other", "m3-single.yml")
		Expect(await(ctx, other, 3*time.Minute).State).To(Equal("passed"))
		threshDev(ctx, "cancel", "-reason", "m3_test.go: the flood has made its point", flood)
		Expect(await(ctx, flood, 3*time.Minute).State).To(Equal("canceled"))
		jobs := jobsOf(ctx, Default, other)
		Expect(jobs).To(HaveLen(1))
		env := environmentOf(ctx, Default, jobs[0].ID)

		// The passes that reserved environments, from the job's creation:
		// the one that reserved its environment logs after the
		// reservation, and it is the first or second.
		var reserving []pass
		for _, p := range passes(ctx, op.queue) {
			if p.Reserved > 0 && p.Time.After(at(jobs[0].CreatedAt)) {
				reserving = append(reserving, p)
			}
		}
		n := slices.IndexFunc(reserving, func(p pass) bool { return !p.Time.Before(at(env.ReservedAt)) })
		Expect(n).To(BeNumerically(">=", 0), "a pass reserved its environment: %v", reserving)
		Expect(n+1).To(BeNumerically("<=", 2), "passes that reserved before it: %v", reserving[:n])
	}, SpecTimeout(10*time.Minute))

	It("holds a job at the spending limit with no environment requested while a running job finishes, until it expires and fails its build", Label(testsupport.Req(15), testsupport.Req(18)), func(ctx SpecContext) {
		hold := start(ctx, "hello", "m3-hold.yml")
		Eventually(ctx, func(g Gomega) {
			g.Expect(states(jobsOf(ctx, g, hold))).To(ConsistOf("running"))
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())
		op.setSpending(ctx, 0)
		DeferCleanup(op.setSpending, seededSpending)

		id := start(ctx, "hello", "m3-single.yml")
		var job item
		Eventually(ctx, func(g Gomega) {
			jobs := jobsOf(ctx, g, id)
			g.Expect(jobs).To(HaveLen(1))
			job = jobs[0]
			g.Expect(job.State).To(Equal("runnable"))
		}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())
		Eventually(ctx, func() []pass {
			var out []pass
			for _, p := range passes(ctx, op.queue) {
				if p.Limit == "spending" && p.Time.After(at(job.CreatedAt)) {
					out = append(out, p)
				}
			}
			return out
		}).WithTimeout(time.Minute).WithPolling(time.Second).ShouldNot(BeEmpty(), "a pass met the spending limit")
		Consistently(ctx, func(g Gomega) {
			g.Expect(states(jobsOf(ctx, g, id))).To(ConsistOf("runnable"))
			g.Expect(created(job.ID)).To(BeZero())
		}).WithTimeout(15 * time.Second).WithPolling(time.Second).Should(Succeed())

		Expect(states(jobsOf(ctx, Default, hold))).To(ConsistOf("running"), "the job was held while another ran")

		By("the job running when the limit was lowered runs to completion")
		Expect(await(ctx, hold, 3*time.Minute).State).To(Equal("passed"))

		b := await(ctx, id, jobExpiry+2*time.Minute)
		Expect(b.State).To(Equal("failed"))
		jobs := jobsOf(ctx, Default, id)
		Expect(jobs).To(HaveLen(1))
		Expect(jobs[0].State).To(Equal("expired"))
		Expect(at(jobs[0].EndedAt).Sub(at(jobs[0].CreatedAt))).To(BeNumerically(">=", jobExpiry), "it expired no sooner than its expiry after creation")
		Expect(created(job.ID)).To(BeZero(), "no environment was created for it")
		Expect(environments(ctx, "thresh.job_id", job.ID)).To(BeEmpty())
		Expect(slices.ContainsFunc(dump(ctx, Default), func(it item) bool { return it.SK == "ENV" && it.JobID == job.ID })).To(BeFalse(), "no environment was reserved for it")
	}, SpecTimeout(jobExpiry+5*time.Minute))

	It("runs one job of a concurrency group at a time across two pipelines, while another pipeline's step uses the second slot", Label(testsupport.Req(15)), func(ctx SpecContext) {
		// The other pipeline's build is submitted while the first deploy
		// runs, so its deploy waits for the group and its short step
		// takes the slot the first build's short step has freed.
		first := start(ctx, "hello", "m3-deploy.yml")
		byLabel := func(jobs []item) (deploy, other item) {
			for _, j := range jobs {
				if j.ConcurrencyGroup == "deploy" {
					deploy = j
				} else {
					other = j
				}
			}
			return deploy, other
		}
		Eventually(ctx, func(g Gomega) {
			jobs := jobsOf(ctx, g, first)
			g.Expect(jobs).To(HaveLen(2))
			deploy, _ := byLabel(jobs)
			g.Expect(deploy.State).To(Equal("running"))
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())
		second := start(ctx, "other", "m3-deploy.yml")

		Expect(await(ctx, first, 5*time.Minute).State).To(Equal("passed"))
		Expect(await(ctx, second, 5*time.Minute).State).To(Equal("passed"))
		firstDeploy, _ := byLabel(jobsOf(ctx, Default, first))
		secondDeploy, secondOther := byLabel(jobsOf(ctx, Default, second))
		Expect(firstDeploy.ID).NotTo(BeEmpty())
		Expect(secondDeploy.ID).NotTo(BeEmpty())
		Expect(at(secondDeploy.AcquiredAt)).NotTo(BeTemporally("<", at(firstDeploy.EndedAt)), "the second deploy acquired before the first ended")
		Expect(at(secondOther.AcquiredAt)).To(BeTemporally("<", at(firstDeploy.EndedAt)), "the other pipeline's step ran beside the first deploy, while its own deploy waited")
	}, SpecTimeout(8*time.Minute))
})

// operator is a native API client with an operate token, and the ID of
// the default queue.
type operator struct {
	ops    threshv1connect.OperatorServiceClient
	bearer string
	queue  string
}

func newOperator(ctx SpecContext) *operator {
	GinkgoHelper()
	o := &operator{
		bearer: strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "operate", "-description", "m3_test.go")),
		ops:    threshv1connect.NewOperatorServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway))),
	}
	queues, err := o.ops.ListQueues(o.as(ctx), &threshv1.ListQueuesRequest{})
	Expect(err).NotTo(HaveOccurred())
	for _, q := range queues.GetQueues() {
		if q.GetKey() == "default" {
			o.queue = q.GetQueueId()
		}
	}
	Expect(o.queue).NotTo(BeEmpty(), "no default queue among %v", queues.GetQueues())
	return o
}

func (o *operator) as(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+o.bearer)
	return ctx
}

// setLimits sets the global limit and the default queue's, clearing the
// queue's when queue is nil.
func (o *operator) setLimits(ctx context.Context, global int32, queue *int32) {
	GinkgoHelper()
	_, err := o.ops.SetLimits(o.as(ctx), &threshv1.SetLimitsRequest{Limits: []*threshv1.Limit{
		{Scope: threshv1.LimitScope_LIMIT_SCOPE_GLOBAL, MaxEnvironments: &global},
		{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: o.queue, MaxEnvironments: queue},
	}})
	Expect(err).NotTo(HaveOccurred())
}

// setSpending sets the monthly spending limit.
func (o *operator) setSpending(ctx context.Context, micros int64) {
	GinkgoHelper()
	_, err := o.ops.SetSpendingLimit(o.as(ctx), &threshv1.SetSpendingLimitRequest{LimitMicros: &micros})
	Expect(err).NotTo(HaveOccurred())
}

// counts is what threshctl capacity prints.
type counts struct {
	Environments map[string]int `json:"environments"`
	Executing    map[string]int `json:"executing"`
	Drift        []string       `json:"drift"`
	ShareDrift   []string       `json:"share_drift"`
}

// capacity runs threshctl capacity, with -audit when audit is set, and
// returns what it printed. A drifted audit is a result, not an error.
func capacity(ctx context.Context, audit bool) (counts, error) {
	args := []string{"capacity"}
	if audit {
		args = append(args, "-audit")
	}
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "threshctl"), args...)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = s.Root, append(os.Environ(), s.Endpoints.Env()...), &stdout, &stderr
	err := cmd.Run()
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) && exit.ExitCode() == 1 && stdout.Len() > 0 {
		err = nil
	}
	if err != nil {
		return counts{}, errors.Join(err, errors.New(stderr.String()))
	}
	var c counts
	return c, json.Unmarshal(stdout.Bytes(), &c)
}

// expectSettled waits for the capacity counters to match their
// environments and jobs, with no environment held.
func expectSettled(ctx context.Context) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		c, err := capacity(ctx, true)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(c.Drift).To(BeEmpty())
		g.Expect(c.ShareDrift).To(BeEmpty())
		g.Expect(c.Environments).To(BeEmpty())
	}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
}

// sampler reads the capacity counters every 500 ms until stopped.
type sampler struct {
	mu        sync.Mutex
	peak      int
	executing int
	samples   int
	cancel    context.CancelFunc
	done      chan struct{}
}

// sample starts a sampler.
func sample(ctx context.Context) *sampler {
	ctx, cancel := context.WithCancel(ctx)
	smp := &sampler{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer GinkgoRecover()
		defer close(smp.done)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			if c, err := capacity(ctx, false); err == nil {
				smp.mu.Lock()
				smp.samples++
				smp.peak = max(smp.peak, c.Environments["global"])
				for _, n := range c.Executing {
					smp.executing = max(smp.executing, n)
				}
				smp.mu.Unlock()
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return smp
}

// stop stops the sampler, and returns the most environments the global
// counter held, the most jobs any executing counter held, and how many
// samples it read.
func (smp *sampler) stop() (peak, executing, samples int) {
	smp.cancel()
	<-smp.done
	smp.mu.Lock()
	defer smp.mu.Unlock()
	return smp.peak, smp.executing, smp.samples
}

// item is a job or environment item as threshctl dump prints it, with the
// attributes the Milestone 3 specs read.
type item struct {
	SK               string `json:"sk"`
	ID               string `json:"id"`
	BuildID          string `json:"build_id"`
	JobID            string `json:"job_id"`
	State            string `json:"state"`
	Priority         int    `json:"priority"`
	CreatedAt        string `json:"created_at"`
	AcquiredAt       string `json:"acquired_at"`
	EndedAt          string `json:"ended_at"`
	ReservedAt       string `json:"reserved_at"`
	ConcurrencyGroup string `json:"concurrency_group"`
}

// dump reads every item of the stack's table.
func dump(ctx context.Context, g Gomega) []item {
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "threshctl"), "dump")
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = s.Root, append(os.Environ(), s.Endpoints.Env()...), &stdout, &stderr
	g.Expect(cmd.Run()).To(Succeed(), stderr.String())
	var out []item
	for line := range strings.Lines(stdout.String()) {
		var it item
		g.Expect(json.Unmarshal([]byte(line), &it)).To(Succeed(), line)
		out = append(out, it)
	}
	return out
}

// jobsOf returns build's jobs, in no particular order.
func jobsOf(ctx context.Context, g Gomega, build string) []item {
	var out []item
	for _, it := range dump(ctx, g) {
		if it.SK == "JOB" && it.BuildID == build {
			out = append(out, it)
		}
	}
	return out
}

// environmentOf returns the environment reserved for job.
func environmentOf(ctx context.Context, g Gomega, job string) item {
	for _, it := range dump(ctx, g) {
		if it.SK == "ENV" && it.JobID == job {
			return it
		}
	}
	g.Expect(job).To(BeEmpty(), "no environment for the job")
	return item{}
}

// states returns each job's state.
func states(jobs []item) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = j.State
	}
	return out
}

// count counts the elements of vs equal to v.
func count(vs []string, v string) int {
	n := 0
	for _, x := range vs {
		if x == v {
			n++
		}
	}
	return n
}

// at parses a time the store records.
func at(s string) time.Time {
	GinkgoHelper()
	t, err := time.Parse(time.RFC3339Nano, s)
	Expect(err).NotTo(HaveOccurred(), "the time %q", s)
	return t
}

// pass is a scheduling pass the scheduler logged.
type pass struct {
	Time     time.Time `json:"time"`
	Queue    string    `json:"queue"`
	Reserved int       `json:"reserved"`
	Limit    string    `json:"limit"`
}

// passes returns the scheduling passes every scheduler replica logged for
// queue, in time order.
func passes(ctx context.Context, queue string) []pass {
	GinkgoHelper()
	var out []pass
	for _, c := range strings.Fields(docker(ctx, "ps", "--all", "--quiet",
		"--filter", "label=com.docker.compose.project="+s.Endpoints.Project, "--filter", "label=com.docker.compose.service=scheduler")) {
		for line := range strings.Lines(docker(ctx, "logs", c)) {
			i := strings.IndexByte(line, '{')
			if i < 0 || !strings.Contains(line, `"msg":"scheduling pass"`) {
				continue
			}
			var p pass
			Expect(json.Unmarshal([]byte(line[i:]), &p)).To(Succeed(), line)
			if p.Queue == queue {
				out = append(out, p)
			}
		}
	}
	slices.SortFunc(out, func(a, b pass) int { return a.Time.Compare(b.Time) })
	return out
}
