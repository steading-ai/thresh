package e2e_test

import (
	"context"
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

// expectInvariants asserts what every Milestone 2 scenario leaves behind
// once its builds have ended: no environment container of the stack, no
// environment counted against capacity and no drift between the counters
// and the items, and every job of its builds, and of the builds their
// trigger steps created, in a terminal state.
func expectInvariants(ctx context.Context) {
	GinkgoHelper()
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
		seen := 0
		for _, j := range jobs {
			if slices.Contains(builds, j.BuildID) {
				seen++
				g.Expect(state.Job.Terminal(state.JobState(j.State))).To(BeTrue(), "job %s of build %s is %s", j.ID, j.BuildID, j.State)
			}
		}
		g.Expect(seen).To(BeNumerically(">", 0), "no jobs of builds %v", builds)
	}).WithTimeout(time.Minute).WithPolling(2 * time.Second).Should(Succeed())
}
