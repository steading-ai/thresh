package observe_test

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/observe/observetest"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var t0 = time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)

type world struct {
	store     *observetest.Store
	logs      *observetest.Logs
	events    *observetest.Events
	artifacts *observetest.Artifacts
	svc       *observe.Service
	now       time.Time
}

// newWorld holds pipelines web (P1) and api (P2), build B1 of web with
// running job J1, and build B2 of api with running job J2.
func newWorld() *world {
	w := &world{
		store: observetest.NewStore(), logs: observetest.NewLogs(), events: observetest.NewEvents(),
		artifacts: &observetest.Artifacts{}, now: t0,
	}
	w.store.Pipelines["P1"] = observe.Pipeline{ID: "P1", Slug: "web"}
	w.store.Pipelines["P2"] = observe.Pipeline{ID: "P2", Slug: "api"}
	w.store.Builds["B1"] = observe.Build{ID: "B1", PipelineID: "P1", Number: 1, State: state.BuildRunning}
	w.store.Builds["B2"] = observe.Build{ID: "B2", PipelineID: "P2", Number: 1, State: state.BuildRunning}
	w.store.SetJob(observe.Job{ID: "J1", BuildID: "B1", PipelineID: "P1", State: state.JobRunning, StartedAt: t0})
	w.store.SetJob(observe.Job{ID: "J2", BuildID: "B2", PipelineID: "P2", State: state.JobRunning, StartedAt: t0})
	w.svc = &observe.Service{
		Store: w.store, Logs: w.logs, Events: w.events, Artifacts: w.artifacts, Downloads: w.artifacts,
		DownloadExpiry: 10 * time.Minute, Settle: 30 * time.Second, Now: func() time.Time { return w.now },
	}
	return w
}

// finish ends job id as passed, its finish accepted now.
func (w *world) finish(id string) {
	j := w.store.Jobs[id]
	j.State, j.FinishReceivedAt = state.JobFinished, w.now
	w.store.SetJob(j)
}

var all = observe.Viewer{}

var _ = Describe("What a token may read", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var w *world
	BeforeEach(func() { w = newWorld() })

	It("answers a resource of another pipeline as it answers one that doesn't exist", func(ctx SpecContext) {
		web := observe.Viewer{Pipelines: []string{"web"}}
		_, _, err := w.svc.Job(ctx, web, "J1")
		Expect(err).NotTo(HaveOccurred())
		for name, call := range map[string]func(string) error{
			"a log":  func(id string) error { _, err := w.svc.ReadLog(ctx, web, id, 0, "", 10); return err },
			"a tail": func(id string) error { _, err := w.svc.TailLog(ctx, web, id, "", 10); return err },
		} {
			Expect(call("J2")).To(MatchError(observe.ErrNotFound), name+" of another pipeline")
			Expect(call("J9")).To(MatchError(observe.ErrNotFound), name+" that doesn't exist")
		}
		for _, build := range []string{"B2", "B9"} {
			_, err := w.svc.ListArtifacts(ctx, web, build, observe.ArtifactFilter{})
			Expect(err).To(MatchError(observe.ErrNotFound), build)
			_, err = w.svc.DownloadURL(ctx, web, build, "A")
			Expect(err).To(MatchError(observe.ErrNotFound), build)
			_, err = w.svc.Watch(ctx, web, observe.EventFilter{BuildID: build})
			Expect(err).To(MatchError(observe.ErrNotFound), build)
		}
		for _, slug := range []string{"api", "nope"} {
			_, err := w.svc.Watch(ctx, web, observe.EventFilter{PipelineSlug: slug})
			Expect(err).To(MatchError(observe.ErrNotFound), slug)
		}
		_, err = w.svc.Watch(ctx, all, observe.EventFilter{BuildID: "B1", PipelineSlug: "api"})
		Expect(err).To(MatchError(observe.ErrNotFound), "a build named with another pipeline")
		_, err = w.svc.Watch(ctx, all, observe.EventFilter{})
		Expect(err).To(MatchError(observe.ErrInvalid), "a watch of everything")
		_, _, err = w.svc.Job(ctx, observe.Viewer{Nobody: true}, "J1")
		Expect(err).To(MatchError(observe.ErrNotFound), "a call with no token sees nothing")
	})
})

var _ = Describe("Following a job's log", Label(testsupport.Unit, testsupport.Req(33)), func() {
	var w *world
	BeforeEach(func() { w = newWorld() })

	// follow tails J1 from cursor until the tail has nothing to send, and
	// returns what it sent, at which offsets, and where it stopped.
	follow := func(ctx SpecContext, cursor string) (string, []uint64, observe.Tail) {
		GinkgoHelper()
		var b strings.Builder
		var offsets []uint64
		for range 100 {
			t, err := w.svc.TailLog(ctx, all, "J1", cursor, 4)
			Expect(err).NotTo(HaveOccurred())
			for _, p := range t.Pieces {
				if n := len(offsets); n > 0 {
					Expect(p.Offset).To(BeNumerically(">", offsets[n-1]), "pieces go forward")
				}
				b.Write(p.Data)
				offsets = append(offsets, p.Offset)
			}
			cursor = t.Cursor
			if len(t.Pieces) == 0 || t.Complete {
				return b.String(), offsets, t
			}
		}
		Fail("the tail never stopped")
		return "", nil, observe.Tail{}
	}

	It("sends bytes in order, holds at a gap a chunk may fill, and goes on once it is filled", func(ctx SpecContext) {
		w.logs.Write("J1", 0, []byte("hello "))
		w.logs.Write("J1", 10, []byte("world"))
		got, _, t := follow(ctx, "")
		Expect(got).To(Equal("hello "))
		Expect(t.Complete).To(BeFalse())
		w.logs.Write("J1", 6, []byte("big "))
		more, _, t := follow(ctx, t.Cursor)
		Expect(got + more).To(Equal("hello big world"))
		Expect(t.Complete).To(BeFalse(), "the job is running")
		w.finish("J1")
		w.now = w.now.Add(time.Minute)
		_, _, t = follow(ctx, t.Cursor)
		Expect(t.Complete).To(BeTrue())
	})

	It("passes over a gap once the log is final, and only then", func(ctx SpecContext) {
		w.logs.Write("J1", 0, []byte("abc"))
		w.logs.Write("J1", 6, []byte("ghi"))
		w.finish("J1")
		got, _, t := follow(ctx, "")
		Expect(got).To(Equal("abc"), "a chunk accepted before the finish may still land")
		Expect(t.Complete).To(BeFalse())
		w.now = w.now.Add(time.Minute)
		rest, _, t := follow(ctx, t.Cursor)
		Expect(rest).To(Equal("ghi"))
		Expect(t.Complete).To(BeTrue())

		w.logs.Write("J2", 0, []byte("x"))
		w.logs.Write("J2", 3, []byte("y"))
		w.logs.Finalize("J2")
		tl, err := w.svc.TailLog(ctx, all, "J2", "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(tl.Pieces).To(HaveLen(1), "a compacted log is final while its job runs")
		tl, err = w.svc.TailLog(ctx, all, "J2", tl.Cursor, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(tl.Pieces).To(ConsistOf(HaveField("Data", []byte("y"))))
		Expect(tl.Complete).To(BeTrue())
	})

	It("waits out the chunks in flight from when a job ended without a finish, and for a job whose end isn't known yet", func(ctx SpecContext) {
		w.logs.Write("J1", 0, []byte("abc"))
		w.logs.Write("J1", 6, []byte("ghi"))
		j := w.store.Jobs["J1"]
		j.State = state.JobTimedOut
		w.store.SetJob(j)
		got, _, t := follow(ctx, "")
		Expect(got).To(Equal("abc"))
		Expect(t.Complete).To(BeFalse(), "a job whose end time isn't recorded may still have a chunk in flight")

		j.EndedAt = w.now
		w.store.SetJob(j)
		_, _, t = follow(ctx, t.Cursor)
		Expect(t.Complete).To(BeFalse(), "a chunk the edge accepted before the end may still land")
		w.now = w.now.Add(time.Minute)
		rest, _, t := follow(ctx, t.Cursor)
		Expect(rest).To(Equal("ghi"))
		Expect(t.Complete).To(BeTrue())
	})

	It("reports a read complete only when the job has ended and the read reached the end", func(ctx SpecContext) {
		w.logs.Write("J1", 0, []byte("0123456789"))
		p, err := w.svc.ReadLog(ctx, all, "J1", 2, "", 3)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal([]byte("234")))
		Expect(p.From).To(BeNumerically("==", 2))
		Expect(p.Complete).To(BeFalse())
		w.finish("J1")
		w.now = w.now.Add(time.Minute)
		p, err = w.svc.ReadLog(ctx, all, "J1", 0, p.Cursor, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal([]byte("56789")))
		Expect(p.Complete).To(BeTrue())
		_, err = w.svc.ReadLog(ctx, all, "J1", 0, "not a cursor", 100)
		Expect(err).To(MatchError(observe.ErrInvalid))
	})
})

var _ = Describe("Watching events", Label(testsupport.Unit, testsupport.Req(33)), func() {
	var w *world
	BeforeEach(func() { w = newWorld() })

	record := func(ctx SpecContext, e event.Event) {
		GinkgoHelper()
		e.OccurredAt = t0
		Expect(w.events.Record(ctx, e)).To(Succeed())
	}

	It("keeps a build watch to its build, shows each subject as of the event, and resumes from a change's cursor", func(ctx SpecContext) {
		exit := 0
		j := w.store.Jobs["J1"]
		j.State, j.ExitStatus, j.FinishedAt = state.JobFinished, &exit, t0.Add(time.Minute)
		w.store.SetJob(j)
		w.store.Builds["B3"] = observe.Build{ID: "B3", PipelineID: "P1", Number: 2, State: state.BuildScheduled}
		record(ctx, event.Event{PipelineID: "P1", BuildID: "B1", Kind: event.KindJob, SubjectID: "J1", State: string(state.JobRunning), Version: 3})
		record(ctx, event.Event{PipelineID: "P1", BuildID: "B3", Kind: event.KindBuild, SubjectID: "B3", State: string(state.BuildScheduled), Version: 1})
		record(ctx, event.Event{PipelineID: "P1", BuildID: "B1", Kind: event.KindJob, SubjectID: "J1", State: string(state.JobFinished), Version: 4})

		s, err := w.svc.Watch(ctx, all, observe.EventFilter{BuildID: "B1"})
		Expect(err).NotTo(HaveOccurred())
		p, err := w.svc.ReadEvents(ctx, s, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Changes).To(HaveLen(2), "B3's event is another build's")
		running, finished := p.Changes[0].Job, p.Changes[1].Job
		Expect(running.State).To(Equal(state.JobRunning))
		Expect(running.ExitStatus).To(BeNil(), "a running job has no exit status yet")
		Expect(running.FinishedAt).To(BeZero())
		Expect(running.StartedAt).To(Equal(t0))
		Expect(*finished.ExitStatus).To(Equal(0))

		p, err = w.svc.ReadEvents(ctx, s, p.Changes[0].Cursor, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Changes).To(HaveLen(1))
		Expect(p.Changes[0].Event.Sequence).To(BeNumerically("==", 3))

		ps, err := w.svc.Watch(ctx, all, observe.EventFilter{PipelineSlug: "web"})
		Expect(err).NotTo(HaveOccurred())
		p, err = w.svc.ReadEvents(ctx, ps, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Changes).To(HaveLen(3))
		Expect(p.Changes[1].Build.State).To(Equal(state.BuildScheduled))

		By("showing a subject that no longer exists as its event records it")
		delete(w.store.Builds, "B3")
		p, err = w.svc.ReadEvents(ctx, ps, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(*p.Changes[1].Build).To(Equal(observe.Build{ID: "B3", PipelineID: "P1", State: state.BuildScheduled}))

		w.events.Store.Expire("P1", 2)
		_, err = w.svc.ReadEvents(ctx, ps, event.Encode("P1", 1), 100)
		Expect(err).To(MatchError(event.ErrExpired))
		_, err = w.svc.ReadEvents(ctx, ps, event.Encode("P2", 1), 100)
		Expect(err).To(MatchError(observe.ErrInvalid), "a cursor of another pipeline's log")
	})
})

var _ = Describe("Watching a build's times", Label(testsupport.Unit, testsupport.Req(33)), func() {
	It("shows a build started and finished only as of each event, finished at the event that ended it", func(ctx SpecContext) {
		w := newWorld()
		started, ended := t0.Add(time.Minute), t0.Add(5*time.Minute)
		w.store.Builds["B3"] = observe.Build{ID: "B3", PipelineID: "P1", Number: 2, State: state.BuildPassed, StartedAt: started, FinishedAt: ended.Add(time.Second)}
		for _, e := range []event.Event{
			{State: string(state.BuildScheduled), Version: 1, OccurredAt: t0},
			{State: string(state.BuildRunning), Version: 2, OccurredAt: started},
			{State: string(state.BuildPassed), Version: 3, OccurredAt: ended},
		} {
			e.PipelineID, e.BuildID, e.Kind, e.SubjectID = "P1", "B3", event.KindBuild, "B3"
			Expect(w.events.Record(ctx, e)).To(Succeed())
		}
		s, err := w.svc.Watch(ctx, all, observe.EventFilter{BuildID: "B3"})
		Expect(err).NotTo(HaveOccurred())
		p, err := w.svc.ReadEvents(ctx, s, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Changes).To(HaveLen(3))
		scheduled, running, passed := p.Changes[0].Build, p.Changes[1].Build, p.Changes[2].Build
		Expect(scheduled.StartedAt).To(BeZero())
		Expect(scheduled.FinishedAt).To(BeZero())
		Expect(running.StartedAt).To(Equal(started))
		Expect(running.FinishedAt).To(BeZero())
		Expect(passed.StartedAt).To(Equal(started))
		Expect(passed.FinishedAt).To(Equal(ended), "the event's time, as each event shows its subject")
	})
})

var _ = Describe("A build's artifacts", Label(testsupport.Unit, testsupport.Req(32)), func() {
	var w *world
	BeforeEach(func() {
		w = newWorld()
		w.artifacts.As = []artifact.Artifact{
			{ID: "A3", BuildID: "B1", JobID: "J1", Path: "pkg/b.txt", State: artifact.Finished, Key: "k3"},
			{ID: "A1", BuildID: "B1", JobID: "J1", Path: "out/a.log", State: artifact.Finished, Key: "k1"},
			{ID: "A2", BuildID: "B1", JobID: "J9", Path: "out/deep/c.log", State: artifact.New},
			{ID: "A4", BuildID: "B2", JobID: "J2", Path: "out/a.log", State: artifact.Finished, Key: "k4"},
		}
	})

	It("lists them by path, narrowed by job and glob", func(ctx SpecContext) {
		as, err := w.svc.ListArtifacts(ctx, all, "B1", observe.ArtifactFilter{})
		Expect(err).NotTo(HaveOccurred())
		Expect(as).To(HaveExactElements(HaveField("ID", "A1"), HaveField("ID", "A2"), HaveField("ID", "A3")))
		as, err = w.svc.ListArtifacts(ctx, all, "B1", observe.ArtifactFilter{PathGlob: "out/*.log"})
		Expect(err).NotTo(HaveOccurred())
		Expect(as).To(HaveExactElements(HaveField("ID", "A1")))
		as, err = w.svc.ListArtifacts(ctx, all, "B1", observe.ArtifactFilter{PathGlob: "out/**", JobID: "J9"})
		Expect(err).NotTo(HaveOccurred())
		Expect(as).To(HaveExactElements(HaveField("ID", "A2")))
	})

	It("presigns a finished one, and refuses one whose upload didn't finish", func(ctx SpecContext) {
		d, err := w.svc.DownloadURL(ctx, all, "B1", "A1")
		Expect(err).NotTo(HaveOccurred())
		Expect(d.URL).To(HaveSuffix("/k1"))
		Expect(d.ExpiresAt).To(Equal(t0.Add(10 * time.Minute)))
		_, err = w.svc.DownloadURL(ctx, all, "B1", "A2")
		Expect(err).To(MatchError(observe.ErrNotDownloadable))
		_, err = w.svc.DownloadURL(ctx, all, "B1", "A4")
		Expect(err).To(MatchError(observe.ErrNotFound), "an artifact of another build")
	})

	It("lists a finished one past the retention as expired and refuses its download, keeping a newer one", func(ctx SpecContext) {
		w.svc.ArtifactRetention = 7 * 24 * time.Hour
		w.artifacts.As[0].CreatedAt = t0.Add(-7 * 24 * time.Hour)
		w.artifacts.As[1].CreatedAt = t0.Add(-7*24*time.Hour + time.Second)
		as, err := w.svc.ListArtifacts(ctx, all, "B1", observe.ArtifactFilter{})
		Expect(err).NotTo(HaveOccurred())
		Expect(as).To(HaveExactElements(
			And(HaveField("ID", "A1"), HaveField("State", artifact.Finished)),
			HaveField("ID", "A2"),
			And(HaveField("ID", "A3"), HaveField("State", artifact.Expired))))
		_, err = w.svc.DownloadURL(ctx, all, "B1", "A3")
		Expect(err).To(MatchError(observe.ErrExpired))
		Expect(err).To(MatchError(observe.ErrNotDownloadable))
		_, err = w.svc.DownloadURL(ctx, all, "B1", "A1")
		Expect(err).NotTo(HaveOccurred())
	})
})
