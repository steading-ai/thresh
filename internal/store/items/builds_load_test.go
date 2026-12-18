package items_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Loading a large build for evaluation", Label(testsupport.Integration, testsupport.Req(17), testsupport.Req(34), testsupport.Op("pipeline.upload")), func() {
	const n = 250
	var (
		db     *dynamodb.Client
		table  *store.Table
		bucket blobs.Bucket
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		c := provision.NewClients(e.Provision(), devstack.Credentials())
		db = c.DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-buildload")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)
		bucket = blobs.Bucket{API: c.S3, Name: defs.Store.Name}
	})

	// write writes build id of n command steps, each with one pending job
	// on queue q of pipeline p, its graph set as the writers set it, and
	// returns the graph item. pad lengthens each step's path, to grow the
	// graph.
	write := func(ctx context.Context, id string, pad int, b items.Blobs) items.BuildGraph {
		GinkgoHelper()
		put := func(v items.Keyed) {
			GinkgoHelper()
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		steps := make([]dag.Step, n)
		for i := range steps {
			steps[i] = dag.Step{Kind: dag.Command, Path: fmt.Sprintf("steps[%d]%s", i, strings.Repeat(".", pad))}
		}
		g, err := dag.New(steps, nil)
		Expect(err).NotTo(HaveOccurred())
		raw, err := json.Marshal(g)
		Expect(err).NotTo(HaveOccurred())
		created0, _ := state.Build.Create()
		bs, _, err := state.Build.Apply(created0, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		put(items.Build{ID: id, PipelineID: "p", Number: 1, State: bs.State, Version: bs.Version})
		gi := items.BuildGraph{BuildID: id, Version: state.First, Nodes: make([]items.GraphNode, n)}
		js, _ := state.Job.Create()
		created := items.Time(time.Now())
		for i := range n {
			jid := fmt.Sprintf("%s-%03d", id, i)
			gi.Nodes[i].Jobs = []items.GraphJob{{ID: jid}}
			put(items.Job{
				ID: jid, BuildID: id, StepID: jid, Attempt: 1, State: js.State, Version: js.Version,
				QueueID: "q", PipelineID: "p", ScheduledAt: created, CreatedAt: created, UploadOrder: uint64(i + 1),
			})
		}
		records, err := json.Marshal(gi.Nodes)
		Expect(err).NotTo(HaveOccurred())
		Expect(gi.SetGraph(ctx, b, raw, len(records))).To(Succeed())
		put(gi)
		return gi
	}
	runnable := func(ctx context.Context, id string) {
		GinkgoHelper()
		for i := range n {
			it, err := table.Get(ctx, items.JobKey(fmt.Sprintf("%s-%03d", id, i)), true)
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](it)
			Expect(err).NotTo(HaveOccurred())
			Expect(j.State).To(Equal(state.JobRunnable))
			Expect(j.RunnablePK).To(Equal(items.RunnablePartition("q")))
			Expect(j.RunnableSK).To(HaveSuffix("#"+j.ScheduledAt+"#"+items.N10(j.UploadOrder)+"#"+j.ID), "placed from the snapshot's read")
		}
	}

	It("reads the build's jobs in strongly consistent batches, and places each from that read", func(ctx SpecContext) {
		write(ctx, "big", 0, nil)
		reads := &jobReads{API: db}
		Expect((&build.Evaluator{Store: items.Builds{Table: store.New(reads, table.Name())}}).Evaluate(ctx, "big")).To(Succeed())
		Expect(reads.gets.Load()).To(BeZero(), "no job read one at a time")
		Expect(reads.batches.Load()).To(BeNumerically("<=", 3), "%d jobs in batches of 100", n)
		Expect(reads.inconsistent.Load()).To(BeFalse(), "every batch strongly consistent")
		runnable(ctx, "big")
	})

	It("keeps a graph past the item's limit in the bucket, and evaluates the build from it", func(ctx SpecContext) {
		gi := write(ctx, "spilled", items.GraphInline/n, bucket)
		Expect(gi.Graph).To(BeEmpty())
		Expect(gi.GraphKey).To(HavePrefix("graphs/spilled/"))
		obj, err := bucket.Get(ctx, gi.GraphKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(len(obj)).To(BeNumerically(">", items.GraphInline))

		Expect((&build.Evaluator{Store: items.Builds{Table: table, Blobs: bucket}}).Evaluate(ctx, "spilled")).To(Succeed())
		runnable(ctx, "spilled")
		g, err := items.Observe{Table: table, Blobs: bucket}.Graph(ctx, "spilled")
		Expect(err).NotTo(HaveOccurred())
		Expect(g.Graph.Nodes).To(HaveLen(n))

		_, err = items.Builds{Table: table}.Snapshot(ctx, "spilled")
		Expect(err).To(MatchError(items.ErrNoBlobs), "a store with no bucket says why it can't read the graph")
		var small items.BuildGraph
		Expect(small.SetGraph(ctx, nil, make([]byte, items.GraphInline-100), 100)).To(Succeed(), "a graph and records at the limit stay in the item")
		Expect(small.GraphKey).To(BeEmpty())
		Expect(small.SetGraph(ctx, nil, make([]byte, items.GraphInline-100), 101)).To(MatchError(items.ErrNoBlobs), "the records count toward the limit")
		Expect(small.SetGraph(ctx, bucket, []byte("{}"), items.MaxGraphRecords+1)).To(MatchError(items.ErrGraphTooLarge), "records the item can't hold even without its graph")
		// Each refusal is also one a submitter can correct, naming the
		// limit, which the native API answers as pipeline_unsupported.
		for _, r := range []struct {
			err   error
			limit int
		}{
			{small.SetGraph(ctx, bucket, []byte("{}"), items.MaxGraphRecords+1), items.MaxGraphRecords},
			{small.SetGraph(ctx, nil, make([]byte, items.GraphInline-100), 101), items.GraphInline},
		} {
			err, limit := r.err, r.limit
			var un *build.Unsupported
			Expect(errors.As(err, &un)).To(BeTrue(), err.Error())
			Expect(un.Path).To(Equal("steps"))
			Expect(un.Reason).To(ContainSubstring(fmt.Sprintf("at most %d", limit)))
		}
	})
})

// jobReads is a DynamoDB client that counts the reads of job items: those
// made one at a time, the batches, and whether any batch was eventually
// consistent.
type jobReads struct {
	store.API
	gets, batches atomic.Int32
	inconsistent  atomic.Bool
}

func (r *jobReads) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if pk, ok := in.Key["pk"].(*types.AttributeValueMemberS); ok && strings.HasPrefix(pk.Value, "JOB#") {
		r.gets.Add(1)
	}
	return r.API.GetItem(ctx, in, opts...)
}

func (r *jobReads) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	r.batches.Add(1)
	for _, ka := range in.RequestItems {
		if ka.ConsistentRead == nil || !*ka.ConsistentRead {
			r.inconsistent.Store(true)
		}
	}
	return r.API.BatchGetItem(ctx, in, opts...)
}
