package e2e_test

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// lines is one-step.yml's output.
func lines() []byte {
	pad := strings.Repeat("1;", 350)
	var b bytes.Buffer
	for i := 1; i <= 5000; i++ {
		fmt.Fprintf(&b, "line %05d ✓ café \x1b[32mgreen\x1b[0m 日本語 \x1b[%s0m\n", i, pad)
	}
	return b.Bytes()
}

// agentFraming matches what the agent adds to a job's output on its way
// to the log: a timestamp escape before each line, and the carriage
// return its pseudo-terminal puts before each newline.
var agentFraming = regexp.MustCompile("\x1b_bk;t=[0-9]+\x07|\r")

// logOf returns the job's log as thresh-dev logs prints it.
func logOf(ctx SpecContext, job string) []byte {
	GinkgoHelper()
	return []byte(threshDev(ctx, "logs", "-follow", job))
}

// output returns the job's log without the agent's framing.
func output(ctx SpecContext, job string) []byte {
	GinkgoHelper()
	return agentFraming.ReplaceAll(logOf(ctx, job), nil)
}

// starts marks each offset of log at which a UTF-8 character or an
// escape sequence (a CSI sequence, or one ended by BEL) begins, so an
// offset not marked is inside one.
func starts(log []byte) []bool {
	at := make([]bool, len(log)+1)
	for i := 0; i < len(log); {
		at[i] = true
		n := 1
		switch {
		case log[i] == 0x1b && i+1 < len(log) && log[i+1] == '[':
			n = 2
			for i+n < len(log) && (log[i+n] < 0x40 || log[i+n] > 0x7e) {
				n++
			}
			n++
		case log[i] == 0x1b && i+1 < len(log) && log[i+1] == '_':
			if end := bytes.IndexByte(log[i:], 0x07); end > 0 {
				n = end + 1
			}
		case log[i] >= utf8.RuneSelf:
			_, n = utf8.DecodeRune(log[i:])
		}
		i += n
	}
	at[len(log)] = true
	return at
}

// onlyJob returns the build's one job.
func onlyJob(b devroute.BuildResponse) devroute.Job {
	GinkgoHelper()
	Expect(b.Jobs).To(HaveLen(1))
	return b.Jobs[0]
}

var _ = Describe("The vertical slice", Label(testsupport.E2E), func() {
	// Serial, so no other spec's environment is running when it lists the
	// run's environments.
	It("runs one job in one disposable environment, which is gone when the job has finished", Serial,
		Label(testsupport.Req(1), testsupport.Req(2), testsupport.Req(3), testsupport.Req(10),
			testsupport.Op("job.acquire"), testsupport.Op("logs.chunk.upload"), testsupport.Op("job.finish")),
		func(ctx SpecContext) {
			b := submit(ctx, "one-step.yml")
			j := onlyJob(b)
			Expect(b.State).To(Equal("passed"))
			Expect(j.State).To(Equal("finished"))
			Expect(j.ExitStatus).To(Equal("0"))
			Expect(created(j.ID)).To(Equal(1))
			Eventually(ctx, func() []string { return environments(ctx, devstack.RunLabel, s.Endpoints.Project) }).
				WithTimeout(10 * time.Second).Should(BeEmpty())

			By("reading the job's log from offset 0", func() {
				raw := logOf(ctx, j.ID)
				want, got := lines(), agentFraming.ReplaceAll(raw, nil)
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

				By("which the agent sent in chunks, some ending inside a sequence")
				begins := starts(raw)
				var ends, split []uint64
				for _, c := range recorded[chunk](ctx, chunksFile) {
					if c.JobID != j.ID {
						continue
					}
					end := c.Offset + c.Size
					Expect(end).To(BeNumerically("<=", len(raw)), "a chunk ends past the log")
					ends = append(ends, end)
					if !begins[end] {
						split = append(split, end)
					}
				}
				GinkgoWriter.Printf("chunk ends %v, inside a sequence at %v, of a %d-byte log\n", ends, split, len(raw))
				Expect(len(ends)).To(BeNumerically(">", 1), "the log came in one chunk")
				Expect(split).NotTo(BeEmpty(), "no chunk boundary of %v splits a sequence", ends)
			})
		}, SpecTimeout(10*time.Minute))

	It("records a failing command's exit status, fails the build and removes its environment",
		Label(testsupport.Req(1), testsupport.Req(2), testsupport.Req(3), testsupport.Op("job.finish")),
		func(ctx SpecContext) {
			b := submit(ctx, "fail.yml")
			j := onlyJob(b)
			Expect(b.State).To(Equal("failed"))
			Expect(j.State).To(Equal("finished"))
			Expect(j.ExitStatus).To(Equal("3"))
			Expect(created(j.ID)).To(Equal(1))
			Eventually(ctx, func() []string { return environments(ctx, "thresh.job_id", j.ID) }).
				WithTimeout(10 * time.Second).Should(BeEmpty())
		}, SpecTimeout(10*time.Minute))

	It("gives an environment the stack's network and no route to a public address", Label(testsupport.Req(34)),
		func(ctx SpecContext) {
			b := submit(ctx, "outbound.yml")
			j := onlyJob(b)
			log := output(ctx, j.ID)
			Expect(b.State).To(Equal("passed"), "the job's log:\n%s", log)
			Expect(string(log)).To(ContainSubstring("no route to 1.1.1.1"))
		}, SpecTimeout(10*time.Minute))
})

// chunk is one line of the recorder's chunk file.
type chunk struct {
	JobID  string `json:"job_id"`
	Offset uint64 `json:"offset"`
	Size   uint64 `json:"size"`
}
