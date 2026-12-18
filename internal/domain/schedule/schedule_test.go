package schedule_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var now = time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)

var _ = Describe("a pipeline's schedules", Label(testsupport.Unit, testsupport.Req(30)), func() {
	var (
		st  *store
		tm  *timers
		svc *schedule.Service
		n   int
	)
	daily := schedule.Schedule{PipelineID: "pl", Label: "Nightly", Cronline: "17 9 * * *", Enabled: true}

	BeforeEach(func() {
		st = newStore(newReceipts())
		tm = &timers{put: map[string]string{}, epochs: map[string]int64{}}
		n = 0
		svc = &schedule.Service{
			Store: st, Timers: tm, Now: func() time.Time { return now },
			NewID: func() string { n++; return fmt.Sprintf("sc%02d", n) },
		}
	})

	It("creates a schedule with its Scheduler schedule, and deletes both", func(ctx SpecContext) {
		sc, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(sc.ID).To(Equal("sc01"))
		Expect(sc.Epoch).To(Equal(int64(1)))
		Expect(sc.CreatedAt).To(Equal(now))
		Expect(tm.put).To(HaveKeyWithValue("sc01", "cron(17 9 * * ? *)"))
		got, err := svc.Get(ctx, "pl", "sc01")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(sc))

		Expect(svc.Delete(ctx, "pl", "sc01", nil)).To(Succeed())
		Expect(tm.put).To(BeEmpty())
		_, err = svc.Get(ctx, "pl", "sc01")
		Expect(err).To(MatchError(schedule.ErrNotFound))
		Expect(svc.Delete(ctx, "pl", "sc01", nil)).To(MatchError(schedule.ErrNotFound))
	})

	It("keeps a schedule to its pipeline", func(ctx SpecContext) {
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.Get(ctx, "other", "sc01")
		Expect(err).To(MatchError(schedule.ErrNotFound))
		Expect(svc.Delete(ctx, "other", "sc01", nil)).To(MatchError(schedule.ErrNotFound))
		list, err := svc.List(ctx, "other")
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(BeEmpty())
	})

	It("updates a schedule at the epoch it was read at, moving its Scheduler schedule with it", func(ctx SpecContext) {
		sc, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		sc.Cronline = "0 6 * * MON"
		up, err := svc.Update(ctx, sc, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(up.Epoch).To(Equal(int64(2)))
		Expect(tm.put).To(HaveKeyWithValue("sc01", "cron(0 6 ? * MON *)"))
		_, err = svc.Update(ctx, sc, nil)
		Expect(err).To(MatchError(schedule.ErrStale), "sc was read at epoch 1")
	})

	It("writes the Scheduler schedule before the record, so a failed write never leaves a record that doesn't fire", func(ctx SpecContext) {
		tm.fail = errors.New("throttled")
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).To(MatchError(ContainSubstring("throttled")))
		list, err := svc.List(ctx, "pl")
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(BeEmpty())
	})

	It("deletes the Scheduler schedule of a create whose record wasn't written", func(ctx SpecContext) {
		st.fail = errors.New("throttled")
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).To(MatchError(ContainSubstring("throttled")))
		Expect(tm.put).To(BeEmpty(), "no Scheduler schedule outlives a create that failed")
	})

	It("puts back the record's Scheduler schedule when an update's record isn't written, so its timers keep firing", func(ctx SpecContext) {
		sc, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		moved := sc
		moved.Cronline = "0 6 * * MON"
		_, err = svc.Update(ctx, moved, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.Update(ctx, sc, nil)
		Expect(err).To(MatchError(schedule.ErrStale), "sc was read at epoch 1")
		Expect(tm.put).To(HaveKeyWithValue("sc01", "cron(0 6 ? * MON *)"), "the stale update's Scheduler write is undone")
		Expect(tm.epochs).To(HaveKeyWithValue("sc01", int64(2)), "at the record's epoch, which firing checks")

		Expect(svc.Delete(ctx, "pl", "sc01", nil)).To(Succeed())
		_, err = svc.Update(ctx, moved, nil)
		Expect(err).To(HaveOccurred())
		Expect(tm.put).To(BeEmpty(), "an update racing a delete leaves no Scheduler schedule")
	})

	It("puts back the Scheduler schedule of a delete whose record wasn't deleted", func(ctx SpecContext) {
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		st.failDelete = errors.New("throttled")
		Expect(svc.Delete(ctx, "pl", "sc01", nil)).To(MatchError(ContainSubstring("throttled")))
		Expect(tm.put).To(HaveKeyWithValue("sc01", "cron(17 9 * * ? *)"))
	})

	It("says so when the restore fails too", func(ctx SpecContext) {
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).NotTo(HaveOccurred())
		st.failDelete = errors.New("throttled")
		tm.failPut = true
		err = svc.Delete(ctx, "pl", "sc01", nil)
		Expect(err).To(MatchError(ContainSubstring("throttled")))
		Expect(err).To(MatchError(ContainSubstring("restoring its Scheduler schedule")))
	})

	It("bounds a pipeline's schedules", func(ctx SpecContext) {
		for range schedule.MaxPerPipeline {
			_, err := svc.Create(ctx, daily, nil)
			Expect(err).NotTo(HaveOccurred())
		}
		_, err := svc.Create(ctx, daily, nil)
		Expect(err).To(MatchError(schedule.ErrLimit))
	})

	DescribeTable("refuses a schedule it can't keep",
		func(ctx SpecContext, change func(*schedule.Schedule), why string) {
			sc := daily
			change(&sc)
			_, err := svc.Create(ctx, sc, nil)
			Expect(err).To(MatchError(schedule.ErrInvalid))
			Expect(err).To(MatchError(ContainSubstring(why)))
			Expect(tm.put).To(BeEmpty())
		},
		Entry("no label", func(s *schedule.Schedule) { s.Label = "" }, "label"),
		Entry("a bad cronline", func(s *schedule.Schedule) { s.Cronline = "every day" }, "cronline"),
		Entry("too long a branch", func(s *schedule.Schedule) { s.Branch = strings.Repeat("b", build.MaxRefBytes+1) }, "branch"),
		Entry("too large an environment", func(s *schedule.Schedule) { s.Env = map[string]string{"A": strings.Repeat("v", build.MaxEnvBytes)} }, "environment"),
		Entry("a nameless variable", func(s *schedule.Schedule) { s.Env = map[string]string{"": "v"} }, "name"),
	)
})

var _ = Describe("a schedule's firing", Label(testsupport.Unit, testsupport.Req(20), testsupport.Req(30)), func() {
	var (
		st     *store
		rcpts  *receipts
		sub    *submitter
		firer  *schedule.Firer
		warned []string
	)
	sent := time.Date(2026, 12, 18, 9, 17, 4, 0, time.UTC)
	entity := schedule.Entity("pl", "sc01")

	BeforeEach(func() {
		rcpts = newReceipts()
		st = newStore(rcpts)
		sub = &submitter{receipts: rcpts}
		warned = nil
		firer = &schedule.Firer{
			Store: st, Submitter: sub, Receipts: rcpts,
			Pipelines: pipelines{"pl": {ID: "pl", Slug: "containerfiles", DefaultBranch: "main"}},
			Warn:      func(_ context.Context, msg string, _ ...any) { warned = append(warned, msg) },
		}
		st.schedules["sc01"] = schedule.Schedule{
			ID: "sc01", PipelineID: "pl", Label: "Nightly", Cronline: "17 9 * * *", Enabled: true, Epoch: 3,
			Env: map[string]string{"REBUILD": "1"},
		}
	})

	It("submits the build, from its pipeline's default branch at HEAD, as the schedule's source", func(ctx SpecContext) {
		Expect(firer.Fire(ctx, entity, sent)).To(Succeed())
		Expect(sub.submissions).To(HaveLen(1))
		s := sub.submissions[0]
		Expect(s.PipelineSlug).To(Equal("containerfiles"))
		Expect(s.Branch).To(Equal("main"))
		Expect(s.Commit).To(Equal("HEAD"))
		Expect(s.Message).To(Equal("Nightly"))
		Expect(s.Env).To(Equal(map[string]string{"REBUILD": "1", "BUILDKITE_SOURCE": "schedule", "BUILDKITE_PULL_REQUEST": "false"}))
		Expect(s.Source).To(Equal(schedule.Source))
	})

	It("builds what the schedule names over its pipeline's defaults", func(ctx SpecContext) {
		sc := st.schedules["sc01"]
		sc.Branch, sc.Commit, sc.Message = "release", "abc123", "Weekly release"
		sc.Env = map[string]string{"BUILDKITE_SOURCE": "webhook"}
		st.schedules["sc01"] = sc
		Expect(firer.Fire(ctx, entity, sent)).To(Succeed())
		Expect(sub.submissions[0].Env).To(HaveKeyWithValue("BUILDKITE_SOURCE", "schedule"), "a schedule's environment doesn't change its source")
		Expect(sub.submissions[0].Branch).To(Equal("release"))
		Expect(sub.submissions[0].Commit).To(Equal("abc123"))
		Expect(sub.submissions[0].Message).To(Equal("Weekly release"))
	})

	It("submits one build per firing, however often and however concurrently its timer is delivered (R20)", func(ctx SpecContext) {
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				defer GinkgoRecover()
				// Deliveries of one timer, and Scheduler's retries of it
				// within the minute, share the firing.
				Expect(firer.Fire(ctx, entity, sent.Add(time.Duration(i)*time.Second))).To(Succeed())
			})
		}
		wg.Wait()
		Expect(sub.submissions).To(HaveLen(1))

		Expect(firer.Fire(ctx, entity, sent.Add(24*time.Hour))).To(Succeed())
		Expect(sub.submissions).To(HaveLen(2), "the next day's firing is another")
	})

	It("reads a schedule's epoch, and a gone schedule's as none, so its timers are dropped", func(ctx SpecContext) {
		Expect(firer.Epoch(ctx, entity)).To(Equal(int64(3)))
		Expect(firer.Epoch(ctx, schedule.Entity("pl", "gone"))).To(Equal(int64(0)))
		_, err := firer.Epoch(ctx, "no-slash")
		Expect(err).To(HaveOccurred())
	})

	DescribeTable("builds nothing, and asks for no retry, when nothing will build",
		func(ctx SpecContext, arrange func(), warns bool) {
			arrange()
			Expect(firer.Fire(ctx, entity, sent)).To(Succeed())
			Expect(sub.submissions).To(BeEmpty())
			Expect(warned).To(HaveLen(map[bool]int{true: 1}[warns]))
		},
		Entry("a disabled schedule", func() { sc := st.schedules["sc01"]; sc.Enabled = false; st.schedules["sc01"] = sc }, false),
		Entry("a deleted schedule", func() { delete(st.schedules, "sc01") }, false),
		Entry("a deleted pipeline", func() { firer.Pipelines = pipelines{} }, true),
		Entry("a pipeline that doesn't parse", func() { sub.refuse = pipeline.Errors{&pipeline.Error{Path: "steps", Message: "bad"}} }, true),
		Entry("steps Thresh doesn't run", func() { sub.refuse = &build.Unsupported{Path: "steps[0]", Reason: "matrix"} }, true),
		Entry("a pipeline deleted since it was read", func() { sub.refuse = fmt.Errorf("pipeline: %w", config.ErrNotFound) }, true),
	)

	It("fails the firing, for its timer to be delivered again, when the submission fails otherwise", func(ctx SpecContext) {
		sub.refuse = errors.New("throttled")
		Expect(firer.Fire(ctx, entity, sent)).To(MatchError(ContainSubstring("throttled")))
	})
})
