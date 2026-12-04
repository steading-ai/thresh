package e2e_test

import (
	"encoding/json"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// replay is one line the recorder (test/e2e/recorder) writes.
type replay struct {
	Op               string          `json:"op"`
	JobID            string          `json:"job_id"`
	Status           int             `json:"status"`
	Body             json.RawMessage `json:"body"`
	ReplayStatus     int             `json:"replay_status"`
	ReplayBody       json.RawMessage `json:"replay_body"`
	VersionBefore    uint64          `json:"version_before"`
	VersionAfter     uint64          `json:"version_after"`
	VersionReadError string          `json:"version_read_error"`
}

// replays reads what the recorder recorded for job, by operation.
func replays(ctx SpecContext, job string) map[string]replay {
	GinkgoHelper()
	out := map[string]replay{}
	for _, line := range strings.Split(docker(ctx, "exec", s.Recorder, "cat", "/tmp/replays.jsonl"), "\n") {
		var r replay
		Expect(json.Unmarshal([]byte(line), &r)).To(Succeed(), line)
		if r.JobID == job {
			Expect(out).NotTo(HaveKey(r.Op), "the recorder repeated %s twice", r.Op)
			out[r.Op] = r
		}
	}
	return out
}

var _ = Describe("Replaying the agent's own requests", Label(testsupport.E2E, testsupport.Req(8), testsupport.Req(9),
	testsupport.Op("job.acquire"), testsupport.Op("job.start"), testsupport.Op("job.finish")), func() {
	It("answers each again without a second transition or environment", func(ctx SpecContext) {
		start := time.Now()
		b := submit(ctx, "replay.yml")
		j := onlyJob(b)
		Expect(b.State).To(Equal("passed"))
		Expect(j.State).To(Equal("finished"))
		Expect(j.ExitStatus).To(Equal("0"))

		r := replays(ctx, j.ID)
		Expect(r).To(HaveKey("job.acquire"))
		Expect(r).To(HaveKey("job.start"))
		Expect(r).To(HaveKey("job.finish"))

		acquire := r["job.acquire"]
		Expect(acquire.ReplayStatus).To(Equal(200), "%s", acquire.ReplayBody)
		var first, again struct {
			ID string `json:"id"`
		}
		Expect(json.Unmarshal(acquire.Body, &first)).To(Succeed())
		Expect(json.Unmarshal(acquire.ReplayBody, &again)).To(Succeed())
		Expect(again.ID).To(Equal(j.ID))
		Expect(first.ID).To(Equal(j.ID))

		for _, op := range []string{"job.acquire", "job.start", "job.finish"} {
			rec := r[op]
			Expect(rec.ReplayStatus/100).To(Equal(2), "%s again: %d %s", op, rec.ReplayStatus, rec.ReplayBody)
			Expect(rec.VersionReadError).To(BeEmpty(), op)
			Expect(rec.VersionAfter).To(Equal(rec.VersionBefore), "%s again moved the job on", op)
		}

		By("the job's one finished transition and one environment", func() {
			var now devroute.Job
			get(Default, ctx, "jobs/"+j.ID, &now)
			Expect(now.Version).To(Equal(r["job.finish"].VersionAfter), "the job moved after its finish")
			Expect(created(ctx, j.ID, start)).To(Equal(1))
		})
	}, SpecTimeout(10*time.Minute))
})
