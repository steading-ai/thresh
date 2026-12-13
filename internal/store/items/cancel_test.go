package items_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a build plan's cancellation and meta-data", Label(testsupport.Integration, testsupport.Req(22)), func() {
	It("records the first cancellation on the jobs and build it cancels, and sets the plan's meta-data", func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-cancel")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table := store.New(db, def.Name)
		for _, v := range []items.Keyed{
			items.Build{ID: "b", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First},
			items.BuildGraph{BuildID: "b", Version: state.First, Graph: "{}"},
			items.Job{ID: "j", BuildID: "b", StepID: "s", Attempt: 1, State: state.JobPending, Version: state.First},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		Expect(itemstest.CountActivity(ctx, table, "b")).To(Succeed())
		builds := items.Builds{Table: table}
		get := func(key store.Key) store.Item {
			GinkgoHelper()
			it, err := table.Get(ctx, key, true)
			Expect(err).NotTo(HaveOccurred())
			return it
		}

		Expect(builds.Write(ctx, build.Plan{
			BuildID: "b", Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: state.First}, GraphVersion: state.First,
			State:    state.BuildCanceling,
			Jobs:     []build.JobChange{{ID: "j", From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobCanceled}},
			Cancel:   &build.Cancel{Reason: "superseded", Actor: "ivy"},
			MetaData: map[string]string{"release": "v1"},
		})).To(Succeed())
		Expect(builds.Write(ctx, build.Plan{
			BuildID: "b", Build: state.Versioned[state.BuildState]{State: state.BuildCanceling, Version: state.First.Next()}, GraphVersion: state.First,
			State:  state.BuildCanceled,
			Cancel: &build.Cancel{Reason: "later", Actor: "someone else"},
		})).To(Succeed())

		j, err := items.Decode[items.Job](get(items.JobKey("j")))
		Expect(err).NotTo(HaveOccurred())
		Expect(j.Canceled).To(Equal(items.Canceled{CancelReason: "superseded", CanceledBy: "ivy"}))
		b, err := items.Decode[items.Build](get(items.BuildKey("b")))
		Expect(err).NotTo(HaveOccurred())
		Expect(b.State).To(Equal(state.BuildCanceled))
		Expect(b.Canceled).To(Equal(items.Canceled{CancelReason: "superseded", CanceledBy: "ivy"}), "the first cancellation's, not the later one's")
		m, err := items.Decode[items.MetaData](get(items.MetaDataKey("b", "release")))
		Expect(err).NotTo(HaveOccurred())
		Expect(m).To(Equal(items.MetaData{BuildID: "b", Name: "release", Value: "v1"}))
	})
})
