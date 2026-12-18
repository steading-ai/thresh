package items_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("a job's steps against the table", Label(testsupport.Integration, testsupport.Req(25)), func() {
	var (
		db        store.API
		table     *store.Table
		submitter *build.Submitter
		evaluator *build.Evaluator
		steps     *step.Service
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		client := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		db = client
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-steps")
		_, err := provision.EnsureTable(ctx, client, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, client, def.Name)).To(Succeed()) })
		table = store.New(client, def.Name)

		svc := &config.Service{Store: items.Config{Table: table}}
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "default", Default: true, Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "app", Repository: "r", DefaultBranch: "main", Steps: "steps: []\n"}, nil)
		Expect(err).NotTo(HaveOccurred())

		submitter = &build.Submitter{Store: items.Submissions{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		evaluator = &build.Evaluator{Store: items.Builds{Table: table}}
		steps = &step.Service{Store: items.Steps{Table: table}, Receipts: store.Receipts{Table: table}}
	})

	jobOf := func(ctx context.Context, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}
	start := func(ctx context.Context, yaml string) build.Submitted {
		GinkgoHelper()
		out, err := submitter.Submit(ctx, build.Submission{PipelineSlug: "app", Message: "m", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Evaluate(ctx, out.BuildID)).To(Succeed())
		return out
	}

	It("updates a label by key once per idempotency_uuid and reads it back", Label(testsupport.Op("step.update"), testsupport.Op("step.export")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: build-step\n    label: Build\n    command: make\n")
		me := step.Caller{JobID: b.JobIDs[0]}
		ref := step.Ref{IDOrKey: "build-step"}
		Expect(steps.Update(ctx, me, ref, step.Update{Attribute: "label", Value: "new"})).To(Succeed())
		Expect(steps.Export(ctx, me, ref, "label", "")).To(Equal("new"))
		u := step.Update{Attribute: "label", Value: "!", Append: true, UUID: "u1"}
		Expect(steps.Update(ctx, me, ref, u)).To(Succeed())
		Expect(steps.Update(ctx, me, ref, u)).To(Succeed())
		Expect(steps.Export(ctx, me, ref, "label", "")).To(Equal("new!"))
		Expect(steps.Update(ctx, me, ref, step.Update{Attribute: "label", Value: "?", UUID: "u1"})).To(MatchError(step.ErrReused))
		Expect(steps.Export(ctx, me, step.Ref{IDOrKey: jobOf(ctx, b.JobIDs[0]).StepID}, "state", "")).To(Equal("waiting"))
	})

	Describe("reading a step's jobs", Label(testsupport.Op("step.export")), func() {
		const width = 30
		// wide starts a build of width steps, one job each, the last keyed
		// target, and returns the target's step ID.
		wide := func(ctx context.Context) (build.Submitted, string) {
			GinkgoHelper()
			yaml := "steps:\n"
			for i := range width - 1 {
				yaml += fmt.Sprintf("  - command: echo %d\n", i)
			}
			yaml += "  - key: target\n    command: make\n"
			b := start(ctx, yaml)
			return b, jobOf(ctx, b.JobIDs[width-1]).StepID
		}

		It("reads the graph item and the step's own jobs, not the build's", func(ctx SpecContext) {
			b, id := wide(ctx)
			reads := &jobKeys{API: db}
			counted := items.Steps{Table: store.New(reads, table.Name())}
			for _, ref := range []string{"target", id} {
				reads.keys.Store(0)
				got, err := counted.Steps(ctx, b.BuildID, ref)
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(HaveLen(1))
				Expect(got[0].Jobs).To(HaveLen(1))
				Expect(got[0].Jobs[0].ID).To(Equal(b.JobIDs[width-1]))
				Expect(reads.keys.Load()).To(Equal(int32(1)), "%s: the step's one job of the build's %d", ref, width)
			}
		})

		It("answers for a step an upload wrote before the graph naming its node commits, with no jobs", func(ctx SpecContext) {
			b, id := wide(ctx)
			sibling, err := table.Get(ctx, items.StepKey(b.BuildID, id), true)
			Expect(err).NotTo(HaveOccurred())
			st, err := items.Decode[items.Step](sibling)
			Expect(err).NotTo(HaveOccurred())
			ahead := width + 5
			it, err := items.Encode(items.Step{ID: "staged", BuildID: b.BuildID, Definition: st.Definition, Node: &ahead})
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
			got, err := items.Steps{Table: table}.Steps(ctx, b.BuildID, "staged")
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(HaveLen(1))
			Expect(got[0].Jobs).To(BeEmpty())
		})

		It("reads the build's snapshot for a step written without its node, with the same answer", func(ctx SpecContext) {
			b, id := wide(ctx)
			var tx store.Tx
			tx.Update(items.StepKey(b.BuildID, id), expression.Remove(expression.Name("node")), expression.AttributeExists(expression.Name("node")))
			Expect(table.Write(ctx, &tx)).To(Succeed())
			reads := &jobKeys{API: db}
			got, err := items.Steps{Table: store.New(reads, table.Name())}.Steps(ctx, b.BuildID, "target")
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(HaveLen(1))
			Expect(got[0].Jobs).To(HaveLen(1))
			Expect(got[0].Jobs[0].ID).To(Equal(b.JobIDs[width-1]))
			Expect(reads.keys.Load()).To(Equal(int32(width)), "every job of the build")
		})
	})

	It("moves a runnable job's place in the runnable index with its step's priority", Label(testsupport.Op("step.update")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: k\n    command: a\n  - command: other\n")
		var mine []items.Job
		for _, id := range b.JobIDs {
			if j := jobOf(ctx, id); j.State == state.JobRunnable && j.StepID == jobOf(ctx, b.JobIDs[0]).StepID {
				mine = append(mine, j)
			}
		}
		Expect(mine).To(HaveLen(1))
		before := mine[0].RunnableSK
		Expect(steps.Update(ctx, step.Caller{JobID: mine[0].ID}, step.Ref{IDOrKey: "k"}, step.Update{Attribute: "priority", Value: "7"})).To(Succeed())
		for _, j := range mine {
			after := jobOf(ctx, j.ID)
			Expect(after.Priority).To(BeEquivalentTo(7))
			Expect(after.Version).To(Equal(j.Version.Next()), "a write that read the job before reads it again")
			Expect(after.RunnableSK < j.RunnableSK).To(BeTrue(), "a higher priority sorts first: %s, was %s", after.RunnableSK, j.RunnableSK)
		}
		Expect(jobOf(ctx, mine[0].ID).RunnableSK).NotTo(Equal(before))
		Expect(steps.Export(ctx, step.Caller{JobID: mine[0].ID}, step.Ref{IDOrKey: "k"}, "priority", "")).To(Equal("7"))
	})

	// setState moves job id to to behind the use cases' backs, as the
	// scheduler or the agent would.
	setState := func(ctx context.Context, id string, to state.JobState) {
		GinkgoHelper()
		Expect(table.Write(ctx, new(store.Tx).Update(items.JobKey(id),
			expression.Set(expression.Name("state"), expression.Value(to)), expression.AttributeExists(expression.Name("id"))))).To(Succeed())
	}

	It("sets a running job's priority for its retries without moving its version or place", Label(testsupport.Op("step.update")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: k\n    command: a\n")
		id := b.JobIDs[0]
		setState(ctx, id, state.JobRunning)
		before := jobOf(ctx, id)
		Expect(steps.Update(ctx, step.Caller{JobID: id}, step.Ref{IDOrKey: "k"}, step.Update{Attribute: "priority", Value: "9"})).To(Succeed())
		after := jobOf(ctx, id)
		Expect(after.Priority).To(BeEquivalentTo(9))
		Expect(after.Version).To(Equal(before.Version))
		Expect(after.RunnableSK).To(Equal(before.RunnableSK))
	})

	It("writes no receipt when the change's transaction fails, and one when it commits", Label(testsupport.Op("step.update")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: k\n    label: Build\n    command: a\n")
		id := b.JobIDs[0]
		st, err := steps.Resolve(ctx, step.Caller{JobID: id}, step.Ref{IDOrKey: "k"})
		Expect(err).NotTo(HaveOccurred())
		receipts := store.Receipts{Table: table}
		key := func(uuid string) idempotency.Key {
			return idempotency.Key{Principal: "job:" + id, Procedure: "step.update", RequestID: uuid}
		}
		change := func(uuid, label string) step.Change {
			GinkgoHelper()
			w, err := receipts.ReceiptWrite(key(uuid), [32]byte{1}, []byte("{}"), time.Now().Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			def := st.Def
			def.Label = label
			return step.Change{Step: st, Def: def, Receipt: w}
		}
		Expect(items.Steps{Table: table}.Update(ctx, change("u1", "first"))).To(Succeed())
		_, found, err := receipts.Lookup(ctx, key("u1"))
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())

		// st's definition is now stale, so the step's condition fails inside
		// the transaction that holds the receipt.
		Expect(items.Steps{Table: table}.Update(ctx, change("u2", "second"))).To(MatchError(step.ErrStale))
		_, found, err = receipts.Lookup(ctx, key("u2"))
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeFalse())
		Expect(steps.Export(ctx, step.Caller{JobID: id}, step.Ref{IDOrKey: "k"}, "label", "")).To(Equal("first"))
	})

	It("applies an idempotency_uuid once when two retries of it race", Label(testsupport.Op("step.update")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - key: k\n    label: Build\n    command: a\n")
		me := step.Caller{JobID: b.JobIDs[0]}
		u := step.Update{Attribute: "label", Value: "!", Append: true, UUID: "u1"}
		var wg sync.WaitGroup
		errs := make([]error, 4)
		for i := range errs {
			wg.Go(func() { errs[i] = steps.Update(ctx, me, step.Ref{IDOrKey: "k"}, u) })
		}
		wg.Wait()
		for _, err := range errs {
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(steps.Export(ctx, me, step.Ref{IDOrKey: "k"}, "label", "")).To(Equal("Build!"))
	})

	It("cancels the caller's build, which every sibling then sees (R22)", Label(testsupport.Req(22), testsupport.Op("build.cancel")), func(ctx SpecContext) {
		b := start(ctx, "steps:\n  - command: a\n  - command: b\n")
		me := step.Caller{JobID: b.JobIDs[0]}
		Expect(steps.Reach(ctx, me, b.BuildID)).To(Succeed())
		canceler := &cancel.Service{Store: items.Builds{Table: table}}
		Expect(canceler.CancelBuild(ctx, b.BuildID, build.Cancel{Reason: "canceled by build cancel", Actor: "job " + me.JobID}, nil)).To(Succeed())
		it, err := table.Get(ctx, items.BuildKey(b.BuildID), true)
		Expect(err).NotTo(HaveOccurred())
		got, err := items.Decode[items.Build](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(state.BuildCanceling), "the reactor then cancels its jobs")
		Expect(got.Canceled.CanceledBy).To(Equal("job " + me.JobID))
	})
})

// jobKeys is a DynamoDB client that counts the job items its reads
// request, one at a time or in batches.
type jobKeys struct {
	store.API
	keys atomic.Int32
}

func (r *jobKeys) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if pk, ok := in.Key["pk"].(*types.AttributeValueMemberS); ok && strings.HasPrefix(pk.Value, "JOB#") {
		r.keys.Add(1)
	}
	return r.API.GetItem(ctx, in, opts...)
}

func (r *jobKeys) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	for _, ka := range in.RequestItems {
		for _, k := range ka.Keys {
			if pk, ok := k["pk"].(*types.AttributeValueMemberS); ok && strings.HasPrefix(pk.Value, "JOB#") {
				r.keys.Add(1)
			}
		}
	}
	return r.API.BatchGetItem(ctx, in, opts...)
}
