package items_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("superseding a branch's intermediate builds in the table", Label(testsupport.Integration, testsupport.Req(22)), func() {
	It("cancels the branch's earlier unfinished builds once, through the pipeline's settings, and leaves the rest", func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-intermediate")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table := store.New(db, def.Name)

		type fixture struct {
			id, branch string
			n          uint64
			s          state.BuildState
			blocked    string
		}
		fixtures := []fixture{
			{"queued", "feature", 1, state.BuildScheduled, ""},
			{"running", "feature", 2, state.BuildRunning, ""},
			{"blocked", "feature", 3, state.BuildBlocked, "passed"},
			{"passed", "feature", 4, state.BuildPassed, ""},
			{"other", "main", 5, state.BuildRunning, ""},
			{"elsewhere", "feature", 1, state.BuildRunning, ""},
			{"new", "feature", 6, state.BuildScheduled, ""},
		}
		put := func(v items.Keyed) {
			GinkgoHelper()
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		put(items.Pipeline{ID: "p", ClusterID: "c", Slug: "web", Version: state.First, SkipQueuedBranchBuilds: true, CancelRunningBranchBuilds: true})
		for _, f := range fixtures {
			pipeline := "p"
			if f.id == "elsewhere" {
				pipeline = "q"
			}
			put(items.Build{ID: f.id, PipelineID: pipeline, Number: f.n, Branch: f.branch, State: f.s, BlockedState: f.blocked, Version: state.First})
			put(items.BuildGraph{BuildID: f.id, Version: state.First, Graph: "{}"})
			Expect(itemstest.CountActivity(ctx, table, f.id)).To(Succeed())
		}

		builds := items.Builds{Table: table}
		i := &cancel.Intermediate{Cancel: &cancel.Service{Store: builds}, Branches: builds, Pipelines: items.Config{Table: table}}
		newer := build.View{ID: "new", PipelineID: "p", Branch: "feature", Number: 6}
		Eventually(func(g Gomega) {
			earlier, err := builds.Unfinished(ctx, newer, cancel.IntermediateScan)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(earlier).To(Equal([]cancel.Earlier{
				{ID: "blocked", Number: 3, State: state.BuildBlocked, BlockedState: "passed"},
				{ID: "running", Number: 2, State: state.BuildRunning},
				{ID: "queued", Number: 1, State: state.BuildScheduled},
			}), "the branch's unfinished builds below the new one, newest first, from the eventually consistent index")
		}).WithContext(ctx).Should(Succeed())

		read := func(id string) items.Build {
			GinkgoHelper()
			it, err := table.Get(ctx, items.BuildKey(id), true)
			Expect(err).NotTo(HaveOccurred())
			b, err := items.Decode[items.Build](it)
			Expect(err).NotTo(HaveOccurred())
			return b
		}
		Expect(i.Supersede(ctx, newer)).To(Succeed())
		for _, id := range []string{"queued", "running"} {
			b := read(id)
			Expect(b.State).To(Equal(state.BuildCanceling), id)
			Expect(b.Canceled).To(Equal(items.Canceled{CancelReason: "build #6 of branch feature superseded it"}), id)
		}
		versions := map[string]state.Version{}
		for _, f := range fixtures {
			versions[f.id] = read(f.id).Version
		}
		for _, id := range []string{"blocked", "passed", "other", "elsewhere", "new"} {
			Expect(versions[id]).To(Equal(state.First), id+" is untouched")
		}

		Eventually(func(g Gomega) {
			earlier, err := builds.Unfinished(ctx, newer, cancel.IntermediateScan)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(earlier).To(HaveLen(1), "only the blocked build is unfinished and not canceling")
		}).WithContext(ctx).Should(Succeed())
		Expect(i.Supersede(ctx, newer)).To(Succeed(), "a redelivered creation")
		for _, f := range fixtures {
			Expect(read(f.id).Version).To(Equal(versions[f.id]), f.id+" is written no more")
		}
	})
})

var _ = Describe("finding a newer build of a commit in the table", Label(testsupport.Integration, testsupport.Req(20)), func() {
	It("finds a later webhook build of the pipeline at the same commit, and nothing else", func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-successors")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table := store.New(db, def.Name)
		put := func(b items.Build) {
			GinkgoHelper()
			b.Version = state.First
			it, err := items.Encode(b)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		put(items.Build{ID: "older", PipelineID: "p", Number: 1, Commit: "aaa", Source: build.SourceWebhook, State: state.BuildScheduled})
		put(items.Build{ID: "push", PipelineID: "p", Number: 2, Commit: "bbb", Source: build.SourceWebhook, State: state.BuildRunning})
		put(items.Build{ID: "api", PipelineID: "p", Number: 3, Commit: "aaa", State: state.BuildScheduled})
		put(items.Build{ID: "pull", PipelineID: "p", Number: 4, Commit: "bbb", Source: build.SourceWebhook, State: state.BuildScheduled})
		put(items.Build{ID: "elsewhere", PipelineID: "q", Number: 5, Commit: "aaa", Source: build.SourceWebhook, State: state.BuildScheduled})

		builds := items.Builds{Table: table}
		newer := func(id string, n uint64, commit string) func(Gomega) bool {
			return func(g Gomega) bool {
				found, err := builds.NewerOfCommit(ctx, build.View{ID: id, PipelineID: "p", Number: n, Commit: commit}, status.SuccessorScan)
				g.Expect(err).NotTo(HaveOccurred())
				return found
			}
		}
		Eventually(newer("push", 2, "bbb")).WithContext(ctx).Should(BeTrue(), "the pull request's build is newer, from the eventually consistent index")
		Expect(newer("pull", 4, "bbb")(Default)).To(BeFalse(), "nothing newer builds it")
		Expect(newer("older", 1, "aaa")(Default)).To(BeFalse(), "neither a build from the API nor another pipeline's counts")
	})
})
