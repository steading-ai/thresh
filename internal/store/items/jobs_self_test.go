package items_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a job's promise and captured errors", Label(testsupport.Integration, testsupport.Req(25)), func() {
	var jobs items.Jobs

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-jobself")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table := store.New(db, def.Name)
		it, err := items.Encode(items.Job{ID: "j", BuildID: "b", StepID: "s", EnvID: "e", Attempt: 1, State: state.JobRunning, Version: state.First})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		jobs = items.Jobs{Table: table}
	})

	It("stores a promise conditioned on the job's version, and reads it back", Label(testsupport.Op("job.promise_failure")), func(ctx SpecContext) {
		j, err := jobs.Job(ctx, "j")
		Expect(err).NotTo(HaveOccurred())
		Expect(jobs.Promise(ctx, j, job.Promise{ExitStatus: 42, Reason: "tests"})).To(Succeed())
		Expect(jobs.Promise(ctx, j, job.Promise{ExitStatus: 7})).To(MatchError(job.ErrStale), "the first moved its version on")
		got, err := jobs.Job(ctx, "j")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Promise).To(Equal(&job.Promise{ExitStatus: 42, Reason: "tests"}))
		Expect(got.Version).To(Equal(j.Version.Next()))
	})

	It("stores a report once per key, up to the quota, oldest first", Label(testsupport.Op("job.errors.capture")), func(ctx SpecContext) {
		at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
		report := func(key string, n int) job.CapturedError {
			return job.CapturedError{Key: key, Code: "c", Message: "m", Timestamp: at, ReceivedAt: at.Add(time.Duration(n) * time.Second)}
		}
		Expect(jobs.CaptureError(ctx, "j", report("b", 1), 2)).To(Succeed())
		Expect(jobs.CaptureError(ctx, "j", report("b", 2), 2)).To(Succeed(), "a repeat")
		Expect(jobs.CaptureError(ctx, "j", report("a", 3), 2)).To(Succeed())
		Expect(jobs.CaptureError(ctx, "j", report("c", 4), 2)).To(MatchError(job.ErrQuota))
		Expect(jobs.CaptureError(ctx, "j", report("a", 5), 2)).To(Succeed(), "a repeat once the quota is full")
		Expect(jobs.CaptureError(ctx, "gone", report("a", 6), 2)).To(MatchError(job.ErrNotFound))

		got, err := jobs.CapturedErrors(ctx, "j")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(HaveExactElements(
			job.CapturedError{Key: "b", Code: "c", Message: "m", Timestamp: at, ReceivedAt: at.Add(time.Second)},
			job.CapturedError{Key: "a", Code: "c", Message: "m", Timestamp: at, ReceivedAt: at.Add(3 * time.Second)},
		))
		empty, err := jobs.CapturedErrors(ctx, "gone")
		Expect(err).NotTo(HaveOccurred())
		Expect(empty).To(BeEmpty())
	})
})
