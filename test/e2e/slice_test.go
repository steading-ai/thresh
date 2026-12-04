package e2e_test

import (
	"bytes"
	"fmt"
	"regexp"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// lines is one-step.yml's output.
func lines() []byte {
	var b bytes.Buffer
	for i := 1; i <= 5000; i++ {
		fmt.Fprintf(&b, "line %05d ✓ café \x1b[32mgreen\x1b[0m 日本語\n", i)
	}
	return b.Bytes()
}

// agentFraming matches what the agent adds to a job's output on its way
// to the log: a timestamp escape before each line, and the carriage
// return its pseudo-terminal puts before each newline.
var agentFraming = regexp.MustCompile("\x1b_bk;t=[0-9]+\x07|\r")

// output returns the job's log, as thresh-dev logs prints it, without
// the agent's framing.
func output(ctx SpecContext, job string) []byte {
	GinkgoHelper()
	return agentFraming.ReplaceAll([]byte(threshDev(ctx, "logs", "-follow", job)), nil)
}

// onlyJob returns the build's one job.
func onlyJob(b devroute.BuildResponse) devroute.Job {
	GinkgoHelper()
	Expect(b.Jobs).To(HaveLen(1))
	return b.Jobs[0]
}

var _ = Describe("The vertical slice", Label(testsupport.E2E, testsupport.Req(1), testsupport.Req(2), testsupport.Req(3)), func() {
	It("runs one job in one disposable environment, which is gone when the job has finished", func(ctx SpecContext) {
		start := time.Now()
		b := submit(ctx, "one-step.yml")
		j := onlyJob(b)
		Expect(b.State).To(Equal("passed"))
		Expect(j.State).To(Equal("finished"))
		Expect(j.ExitStatus).To(Equal("0"))
		Expect(created(ctx, j.ID, start)).To(Equal(1))
		Eventually(ctx, func() []string { return environments(ctx, "thresh.job_id", j.ID) }).
			WithTimeout(time.Minute).Should(BeEmpty())

		By("reading the job's log from offset 0", func() {
			want, got := lines(), output(ctx, j.ID)
			at := bytes.Index(got, want[:bytes.IndexByte(want, '\n')+1])
			Expect(at).To(BeNumerically(">=", 0), "the log holds no first line")
			got = got[at:]
			Expect(len(got)).To(BeNumerically(">=", len(want)), "the log ends %d bytes short", len(want)-len(got))
			if !bytes.Equal(got[:len(want)], want) {
				i := 0
				for got[i] == want[i] {
					i++
				}
				Fail(fmt.Sprintf("the log differs at byte %d: got %q, want %q", i, got[i:min(i+80, len(got))], want[i:min(i+80, len(want))]))
			}
			Expect(bytes.Count(got[len(want):], []byte("line "))).To(BeZero(), "the log holds lines past the 5,000th")
		})
	}, Label(testsupport.Req(10), testsupport.Op("job.acquire"), testsupport.Op("logs.chunk.upload"), testsupport.Op("job.finish")), SpecTimeout(10*time.Minute))

	It("records a failing command's exit status, fails the build and removes its environment", func(ctx SpecContext) {
		b := submit(ctx, "fail.yml")
		j := onlyJob(b)
		Expect(b.State).To(Equal("failed"))
		Expect(j.State).To(Equal("finished"))
		Expect(j.ExitStatus).To(Equal("3"))
		Eventually(ctx, func() []string { return environments(ctx, "thresh.job_id", j.ID) }).
			WithTimeout(time.Minute).Should(BeEmpty())
	}, SpecTimeout(10*time.Minute))

	It("gives an environment no route to a public address", func(ctx SpecContext) {
		b := submit(ctx, "outbound.yml")
		j := onlyJob(b)
		Expect(b.State).To(Equal("passed"), "the job's log:\n%s", output(ctx, j.ID))
		Expect(output(ctx, j.ID)).To(ContainSubstring("no route to 1.1.1.1"))
	}, Label(testsupport.Req(34)), SpecTimeout(10*time.Minute))
})
