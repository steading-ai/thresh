package e2e_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// tracked are the builds the running spec submitted, and the builds
// their trigger steps created, which expectInvariants checks.
var tracked []string

// track adds build to the builds the running spec's invariants cover.
func track(build string) {
	if !slices.Contains(tracked, build) {
		tracked = append(tracked, build)
	}
}

// expectInvariants asserts what every scenario leaves behind once its
// builds have ended: no environment container of the stack, no
// environment counted against capacity and no drift between the counters
// and the items, every job of its builds, and of the builds their trigger
// steps created, in a terminal state, and each such job owned by one
// environment (expectOneOwner).
func expectInvariants(ctx context.Context) {
	GinkgoHelper()
	var mine []jobItem
	Eventually(ctx, func(g Gomega) {
		g.Expect(environments(ctx, devstack.RunLabel, s.Endpoints.Project)).To(BeEmpty(), "environment containers left")
	}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	expectSettled(ctx)
	Eventually(ctx, func(g Gomega) {
		jobs := dumpJobs(ctx, g)
		builds := slices.Clone(tracked)
		for _, j := range jobs {
			if j.TriggeredBuild != "" && slices.Contains(builds, j.BuildID) && !slices.Contains(builds, j.TriggeredBuild) {
				builds = append(builds, j.TriggeredBuild)
			}
		}
		mine = nil
		for _, j := range jobs {
			if slices.Contains(builds, j.BuildID) {
				mine = append(mine, j)
				g.Expect(state.Job.Terminal(state.JobState(j.State))).To(BeTrue(), "job %s of build %s is %s", j.ID, j.BuildID, j.State)
			}
		}
		g.Expect(mine).NotTo(BeEmpty(), "no jobs of builds %v", builds)
	}).WithTimeout(time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	expectOneOwner(ctx, mine)
}

// expectOneOwner asserts each of jobs was acted for by one environment
// only, the one its item names: every request the edge answered below 400
// with a token of the job came from that environment (R9). An environment
// holds one job (R1), so its agent's acquire is the job's.
func expectOneOwner(ctx context.Context, jobs []jobItem) {
	GinkgoHelper()
	requests := edgeRequests(ctx)
	for _, j := range jobs {
		var envs []string
		for _, r := range requests {
			if r.JobID == j.ID && r.Status < 400 && !slices.Contains(envs, r.EnvID) {
				envs = append(envs, r.EnvID)
			}
		}
		Expect(len(envs)).To(BeNumerically("<=", 1), "job %s was acted for by environments %v", j.ID, envs)
		if len(envs) == 1 {
			Expect(envs[0]).To(Equal(j.EnvID), "job %s was acted for by an environment that doesn't hold it", j.ID)
		}
	}
}

// expectLogIntact asserts job's stored log holds want, a run of its
// command's output, exactly once once the agent's framing is taken out,
// and that the chunks the edge accepted tile the log: one size for each
// offset however often it was sent, each starting where the one before it
// ended, from 0 to the log's end (R10).
func expectLogIntact(ctx SpecContext, job string, want []byte) {
	GinkgoHelper()
	raw := logOf(ctx, job)
	Expect(bytes.Count(agentFraming.ReplaceAll(raw, nil), want)).To(Equal(1), "the command's output, once and whole")
	sizes := map[uint64]uint64{}
	for _, c := range recorded[chunk](ctx, chunksFile) {
		if c.JobID != job {
			continue
		}
		if size, ok := sizes[c.Offset]; ok {
			Expect(c.Size).To(Equal(size), "two chunks at offset %d", c.Offset)
		}
		sizes[c.Offset] = c.Size
	}
	offsets := slices.Sorted(maps.Keys(sizes))
	var next uint64
	for _, off := range offsets {
		Expect(off).To(Equal(next), "a gap or overlap at offset %d", off)
		next = off + sizes[off]
	}
	Expect(next).To(BeEquivalentTo(len(raw)), "the chunks end where the log does")
}
