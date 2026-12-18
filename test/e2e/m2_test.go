package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/exec/local"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// timeoutMinute is how long a minute of a job's timeout lasts on the
// suite's stack (THRESH_JOB_TIMEOUT_MINUTE_SECONDS), so a job with
// timeout_in_minutes: 1 times out after it.
const timeoutMinute = 20 * time.Second

// jobItem is a job item as threshctl dump prints it, with the attributes
// the Milestone 2 specs read.
type jobItem struct {
	SK             string `json:"sk"`
	ID             string `json:"id"`
	BuildID        string `json:"build_id"`
	Attempt        int    `json:"attempt"`
	State          string `json:"state"`
	EnvID          string `json:"env_id"`
	RetryOf        string `json:"retry_of"`
	TriggeredBuild string `json:"triggered_build_id"`
	Finish         *struct {
		ExitStatus   string `json:"exit_status"`
		SignalReason string `json:"signal_reason"`
	} `json:"finish"`
}

// dumpJobs reads every job item of the stack's table.
func dumpJobs(ctx context.Context, g Gomega) []jobItem {
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "threshctl"), "dump")
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = s.Root, append(os.Environ(), s.Endpoints.Env()...), &stdout, &stderr
	g.Expect(cmd.Run()).To(Succeed(), stderr.String())
	var out []jobItem
	for line := range strings.Lines(stdout.String()) {
		var it jobItem
		g.Expect(json.Unmarshal([]byte(line), &it)).To(Succeed(), line)
		if it.SK == "JOB" {
			out = append(out, it)
		}
	}
	return out
}

// attempts waits until build has n jobs, all ended, and returns them in
// attempt order.
func attempts(ctx SpecContext, build string, n int) []jobItem {
	GinkgoHelper()
	var out []jobItem
	Eventually(ctx, func(g Gomega) {
		out = nil
		for _, j := range dumpJobs(ctx, g) {
			if j.BuildID == build {
				out = append(out, j)
			}
		}
		g.Expect(out).To(HaveLen(n))
		g.Expect(out).To(HaveEach(HaveField("Finish", Not(BeNil()))))
	}).WithTimeout(5 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	slices.SortFunc(out, func(a, b jobItem) int { return a.Attempt - b.Attempt })
	return out
}

// uploaded wraps the pipeline yaml in a step that uploads it with
// buildkite-agent pipeline upload, which takes the step attributes a
// submission refuses (internal/domain/build/submit.go, supported).
func uploaded(yaml string) string {
	var b strings.Builder
	b.WriteString("steps:\n  - label: upload\n    command: |\n      buildkite-agent pipeline upload --no-interpolation <<'THRESH_M2'\n")
	for line := range strings.Lines(yaml) {
		b.WriteString("      " + line)
	}
	b.WriteString("      THRESH_M2\n")
	return b.String()
}

// m2 submits testdata/m2/file to the hello pipeline on main, through an
// upload step when upload is set, and returns the build's ID, which the
// spec's invariants then cover.
func (u *submitter) m2(ctx SpecContext, file string, upload bool) string {
	GinkgoHelper()
	data, err := os.ReadFile(filepath.Join(s.Root, "test", "e2e", "testdata", "m2", file))
	Expect(err).NotTo(HaveOccurred())
	yaml := string(data)
	if upload {
		yaml = uploaded(yaml)
	}
	got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Branch: "main", Message: "m2_test.go: " + file, PipelineYaml: yaml})
	Expect(err).NotTo(HaveOccurred())
	build := got.GetBuild().GetBuildId()
	track(build)
	return build
}

// graph returns build's jobs, every attempt included, and its edges.
func (u *submitter) graph(ctx SpecContext, build string) ([]*threshv1.Job, []*threshv1.JobEdge) {
	GinkgoHelper()
	got, err := u.builds.GetBuildGraph(u.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
	Expect(err).NotTo(HaveOccurred())
	return got.GetJobs(), got.GetEdges()
}

// labelled returns the jobs labelled label.
func labelled(jobs []*threshv1.Job, label string) []*threshv1.Job {
	var out []*threshv1.Job
	for _, j := range jobs {
		if j.GetLabel() == label {
			out = append(out, j)
		}
	}
	return out
}

// one returns the only job labelled label.
func one(jobs []*threshv1.Job, label string) *threshv1.Job {
	GinkgoHelper()
	js := labelled(jobs, label)
	Expect(js).To(HaveLen(1), "jobs labelled %q", label)
	return js[0]
}

// commands returns the command jobs but the upload step's.
func commands(jobs []*threshv1.Job) []*threshv1.Job {
	var out []*threshv1.Job
	for _, j := range jobs {
		if j.GetType() == threshv1.JobType_JOB_TYPE_COMMAND && j.GetLabel() != "upload" {
			out = append(out, j)
		}
	}
	return out
}

// passedWith expects j finished with exit status 0.
func passedWith(j *threshv1.Job) {
	GinkgoHelper()
	Expect(j.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED), j.GetLabel())
	Expect(j.GetExitStatus()).To(BeZero(), j.GetLabel())
}

// started waits until job's log so far holds "started".
func started(ctx SpecContext, job string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		g.Expect(threshDev(ctx, "logs", job)).To(ContainSubstring("started"))
	}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())
}

// containers lists job's environment containers, running or not.
func containers(ctx context.Context, job string) []string {
	return environments(ctx, local.LabelJobID, job)
}

// removed waits until no environment container of job is left, retrying
// a docker ps that fails.
func removed(ctx SpecContext, job string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega) {
		out, err := exec.CommandContext(ctx, "docker", "ps", "--all", "--quiet", "--filter", "label="+local.LabelJobID+"="+job).CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred(), string(out))
		g.Expect(strings.TrimSpace(string(out))).To(BeEmpty())
	}).WithTimeout(2 * time.Minute).WithPolling(time.Second).Should(Succeed())
}

var _ = Describe("Milestone 2: real Buildkite pipelines end to end", Serial, Label(testsupport.Acceptance, testsupport.E2E, "milestone:m2"), func() {
	var u *submitter

	BeforeEach(func(ctx SpecContext) {
		tracked = nil
		u = newSubmitter(ctx)
	})

	AfterEach(func(ctx SpecContext) {
		expectInvariants(ctx)
	}, NodeTimeout(8*time.Minute))

	It("runs a step after its depends_on, and the step after a continue_on_failure wait once a step before it failed",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			build := u.m2(ctx, "dag.yml", true)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_FAILED)
			jobs, edges := u.graph(ctx, build)
			passedWith(one(jobs, "build"))
			passedWith(one(jobs, "dep"))
			passedWith(one(jobs, "after"))
			broken := one(jobs, "broken")
			Expect(broken.GetState()).To(Equal(threshv1.JobState_JOB_STATE_FINISHED))
			Expect(broken.GetExitStatus()).To(BeEquivalentTo(2))
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", one(jobs, "build").GetJobId()), HaveField("ToJobId", one(jobs, "dep").GetJobId()))), "dep depends on build")
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", broken.GetJobId()), HaveField("ToJobId", one(jobs, "after").GetJobId()))), "after waits for broken, through the wait")
			Expect(string(output(ctx, one(jobs, "after").GetJobId()))).To(ContainSubstring("ran-after-failure"))
		}, SpecTimeout(10*time.Minute))

	It("runs a step of parallelism 3 as three jobs, each with its own index",
		Label(testsupport.Req(1), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			build := u.m2(ctx, "parallel.yml", true)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, _ := u.graph(ctx, build)
			shards := commands(jobs)
			Expect(shards).To(HaveLen(3))
			var indexes []string
			for _, j := range shards {
				passedWith(j)
				log := string(output(ctx, j.GetJobId()))
				Expect(log).To(ContainSubstring("BUILDKITE_PARALLEL_JOB_COUNT=3"))
				for _, i := range []string{"0", "1", "2"} {
					if strings.Contains(log, "BUILDKITE_PARALLEL_JOB="+i+"\n") {
						indexes = append(indexes, i)
					}
				}
			}
			Expect(indexes).To(ConsistOf("0", "1", "2"))
		}, SpecTimeout(10*time.Minute))

	It("runs a 2x2 matrix with one combination skipped as three jobs",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			build := u.m2(ctx, "matrix.yml", true)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, _ := u.graph(ctx, build)
			combinations := commands(jobs)
			Expect(combinations).To(HaveLen(3))
			for _, j := range combinations {
				passedWith(j)
			}
		}, SpecTimeout(10*time.Minute))

	It("inserts the steps a job uploads after it, before the wait that holds the last step",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			build := u.m2(ctx, "dynamic.yml", false)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, edges := u.graph(ctx, build)
			inserted, last := one(jobs, "inserted"), one(jobs, "last")
			passedWith(one(jobs, "generate"))
			passedWith(inserted)
			passedWith(last)
			Expect(edges).To(ContainElement(And(HaveField("FromJobId", inserted.GetJobId()), HaveField("ToJobId", last.GetJobId()))), "the last step waits for the inserted one")
		}, SpecTimeout(10*time.Minute))

	It("holds the steps after a block step until thresh-dev unblocks it",
		Label(testsupport.Req(30)), func(ctx SpecContext) {
			build := u.m2(ctx, "block.yml", false)
			block, _ := u.graphJob(ctx, build, "Approve", threshv1.JobState_JOB_STATE_BLOCKED)
			jobs, _ := u.graph(ctx, build)
			Expect(one(jobs, "released").GetState()).To(BeElementOf(threshv1.JobState_JOB_STATE_PENDING, threshv1.JobState_JOB_STATE_WAITING), "the step after the block waits for it")
			threshDev(ctx, "unblock", block.GetJobId())
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, _ = u.graph(ctx, build)
			passedWith(one(jobs, "released"))
			Expect(one(jobs, "Approve").GetState()).To(Equal(threshv1.JobState_JOB_STATE_UNBLOCKED))
		}, SpecTimeout(10*time.Minute))

	It("passes a build whose only failure is soft",
		Label(testsupport.Req(7)), func(ctx SpecContext) {
			build := u.m2(ctx, "soft-fail.yml", false)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, _ := u.graph(ctx, build)
			Expect(one(jobs, "soft").GetExitStatus()).To(BeEquivalentTo(4))
			passedWith(one(jobs, "hard"))
		}, SpecTimeout(10*time.Minute))

	It("adds no job for a step whose if is false",
		Label(testsupport.Req(7), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
			build := u.m2(ctx, "if.yml", true)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			jobs, _ := u.graph(ctx, build)
			passedWith(one(jobs, "always"))
			Expect(labelled(jobs, "never")).To(BeEmpty())
		}, SpecTimeout(10*time.Minute))

	It("retries an exit 255 once, in a second environment of its own",
		Label(testsupport.Req(1)), func(ctx SpecContext) {
			build := u.m2(ctx, "retry-255.yml", false)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_FAILED)
			js := attempts(ctx, build, 2)
			Expect(js[0].Finish.ExitStatus).To(Equal("255"))
			Expect(js[1].Finish.ExitStatus).To(Equal("255"))
			Expect(js[1].RetryOf).To(Equal(js[0].ID))
			Expect(js[0].EnvID).NotTo(BeEmpty())
			Expect(js[1].EnvID).NotTo(Or(BeEmpty(), Equal(js[0].EnvID)))
			Expect(created(js[0].ID)).To(Equal(1), "one container for the first attempt")
			Expect(created(js[1].ID)).To(Equal(1), "one container for the retry")
		}, SpecTimeout(10*time.Minute))

	It("cancels a running job with thresh-dev cancel, which its agent finishes with signal reason cancel, and removes its container",
		Label(testsupport.Req(22)), func(ctx SpecContext) {
			build := u.m2(ctx, "cancel.yml", false)
			job, _ := u.graphJob(ctx, build, "long", threshv1.JobState_JOB_STATE_RUNNING)
			started(ctx, job.GetJobId())
			Expect(containers(ctx, job.GetJobId())).To(HaveLen(1))
			threshDev(ctx, "cancel", job.GetJobId())
			u.graphJob(ctx, build, "long", threshv1.JobState_JOB_STATE_CANCELED)
			js := attempts(ctx, build, 1)
			Expect(js[0].Finish.SignalReason).To(Equal("cancel"))
			removed(ctx, job.GetJobId())
		}, SpecTimeout(10*time.Minute))

	It("times out a job that outlives timeout_in_minutes",
		Label(testsupport.Req(2), testsupport.Req(23)), func(ctx SpecContext) {
			build := u.m2(ctx, "timeout.yml", false)
			job, _ := u.graphJob(ctx, build, "slow", threshv1.JobState_JOB_STATE_RUNNING)
			began := time.Now()
			u.graphJob(ctx, build, "slow", threshv1.JobState_JOB_STATE_TIMED_OUT)
			Expect(time.Since(began)).To(BeNumerically("<", time.Minute), "a minute of the suite's, timeoutMinute, not a real one")
			removed(ctx, job.GetJobId())
		}, SpecTimeout(10*time.Minute))

	It("loses a job whose container is killed, with exit -1, and retries it once by an exit_status -1 rule",
		Label(testsupport.Req(21)), func(ctx SpecContext) {
			build := u.m2(ctx, "lost.yml", false)
			job, _ := u.graphJob(ctx, build, "doomed", threshv1.JobState_JOB_STATE_RUNNING)
			started(ctx, job.GetJobId())
			ids := containers(ctx, job.GetJobId())
			Expect(ids).To(HaveLen(1))
			docker(ctx, "kill", ids[0])
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			js := attempts(ctx, build, 2)
			Expect(js[0].ID).To(Equal(job.GetJobId()))
			Expect(js[0].State).To(Equal("lost"))
			Expect(js[0].Finish.ExitStatus).To(Equal("-1"))
			Expect(js[1].State).To(Equal("finished"))
			Expect(js[1].Finish.ExitStatus).To(Equal("0"))
			Expect(js[1].RetryOf).To(Equal(js[0].ID))
			Expect(string(output(ctx, js[1].ID))).To(ContainSubstring("retried"))
		}, SpecTimeout(10*time.Minute))

	It("passes a synchronous trigger step when the child build passes, whose jobs name the parent build",
		Label(testsupport.Req(7)), func(ctx SpecContext) {
			build := u.m2(ctx, "trigger.yml", false)
			u.buildState(ctx, build, threshv1.BuildState_BUILD_STATE_PASSED)
			trigger, _ := u.graphJob(ctx, build, "trigger", threshv1.JobState_JOB_STATE_FINISHED)
			Expect(trigger.GetType()).To(Equal(threshv1.JobType_JOB_TYPE_TRIGGER))
			child := trigger.GetTriggeredBuildId()
			Expect(child).NotTo(BeEmpty())
			u.buildState(ctx, child, threshv1.BuildState_BUILD_STATE_PASSED)
			j, _ := u.graphJob(ctx, child, "child", threshv1.JobState_JOB_STATE_FINISHED)
			Expect(string(output(ctx, j.GetJobId()))).To(ContainSubstring("BUILDKITE_TRIGGERED_FROM_BUILD_ID=" + build + "\n"))
		}, SpecTimeout(10*time.Minute))
})
