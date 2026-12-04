package scheduler_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// cand is a candidate pipeline whose head is job, at priority, scheduled
// at second at of the test's minute, with envs environments and waiting
// since round since.
func cand(pipeline, job string, priority int32, at string, envs int, since uint64) scheduler.Candidate {
	return scheduler.Candidate{
		Share: scheduler.Share{PipelineID: pipeline, Envs: envs, Runnable: 1, Since: since, Eligible: true},
		Head:  scheduler.Head{Job: provision.Job{ID: job, PipelineID: pipeline}, Priority: priority, ScheduledAt: "2026-01-01T00:00:" + at},
	}
}

func pipelines(cs []scheduler.Candidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.PipelineID
	}
	return out
}

var _ = Describe("Order", Label(testsupport.Unit), func() {
	It("serves only the highest priority class among the heads, whatever the environments", Label(testsupport.Req(15)), func() {
		got := scheduler.Order([]scheduler.Candidate{
			cand("low", "l", 0, "00", 0, 0),
			cand("high", "h", 5, "09", 7, 0),
			cand("high2", "h2", 5, "08", 9, 0),
		}, 1, scheduler.DefaultAging)
		Expect(pipelines(got)).To(Equal([]string{"high", "high2"}))
	})

	It("puts the pipeline with the fewest environments in the queue first", Label(testsupport.Req(16)), func() {
		got := scheduler.Order([]scheduler.Candidate{
			cand("a", "a1", 0, "00", 3, 0),
			cand("b", "b1", 0, "05", 0, 0),
			cand("c", "c1", 0, "01", 1, 0),
		}, 1, scheduler.DefaultAging)
		Expect(pipelines(got)).To(Equal([]string{"b", "c", "a"}))
	})

	It("breaks a tie by the head's scheduled_at, then upload order, then job ID", Label(testsupport.Req(15), testsupport.Req(16)), func() {
		later := cand("later", "x", 0, "02", 1, 0)
		upload := cand("upload", "y", 0, "01", 1, 0)
		upload.Head.UploadOrder = 2
		first := cand("first", "z", 0, "01", 1, 0)
		first.Head.UploadOrder = 1
		byID := cand("byid", "a", 0, "01", 1, 0)
		byID.Head.UploadOrder = 2
		got := scheduler.Order([]scheduler.Candidate{later, upload, first, byID}, 1, scheduler.DefaultAging)
		Expect(pipelines(got)).To(Equal([]string{"first", "byid", "upload", "later"}))
	})

	It("promotes a pipeline that has waited more than the aging threshold ahead of one with fewer environments", Label(testsupport.Req(16)), func() {
		cs := []scheduler.Candidate{
			cand("busy", "b", 0, "00", 0, 18),
			cand("waiting", "w", 0, "30", 4, 9),
		}
		Expect(pipelines(scheduler.Order(cs, 19, 10))).To(Equal([]string{"busy", "waiting"}), "19 − 9 = 10 isn't more than 10")
		Expect(pipelines(scheduler.Order(cs, 20, 10))).To(Equal([]string{"waiting", "busy"}), "20 − 9 = 11 is")
	})

	It("serves promoted pipelines least recently served first, then by the head's scheduled_at, then pipeline ID", Label(testsupport.Req(16)), func() {
		got := scheduler.Order([]scheduler.Candidate{
			cand("p3", "x", 0, "01", 0, 5),
			cand("p2", "y", 0, "02", 9, 3),
			cand("p1", "z", 0, "01", 9, 5),
			cand("p0", "w", 0, "01", 9, 5),
			cand("fresh", "f", 0, "00", 0, 30),
		}, 30, 10)
		Expect(pipelines(got)).To(Equal([]string{"p2", "p0", "p1", "p3", "fresh"}))
	})

	It("never promotes a pipeline across priority classes", Label(testsupport.Req(15), testsupport.Req(16)), func() {
		got := scheduler.Order([]scheduler.Candidate{
			cand("old", "o", 0, "00", 0, 0),
			cand("new", "n", 1, "00", 5, 100),
		}, 100, 10)
		Expect(pipelines(got)).To(Equal([]string{"new"}))
	})

	It("returns nothing for no candidates", Label(testsupport.Req(16)), func() {
		Expect(scheduler.Order(nil, 1, scheduler.DefaultAging)).To(BeEmpty())
	})
})
