package items_test

import (
	"context"
	"encoding/json"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// holding is a DynamoDB whose reads find the items it holds, by sort key.
type holding struct {
	store.API
	items map[string]store.Item
}

func sortKey(k map[string]types.AttributeValue) string {
	return k["sk"].(*types.AttributeValueMemberS).Value
}

func (h holding) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: h.items[sortKey(in.Key)]}, nil
}

func (h holding) BatchGetItem(_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{}}
	for table, ka := range in.RequestItems {
		for _, k := range ka.Keys {
			if it, ok := h.items[sortKey(k)]; ok {
				out.Responses[table] = append(out.Responses[table], it)
			}
		}
	}
	return out, nil
}

var _ = Describe("reading a job's creation time", Label(testsupport.Unit, testsupport.Req(15)), func() {
	const malformed = "yesterday"
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)

	job := func(createdAt string) items.Job {
		return items.Job{ID: "j1", BuildID: "b1", State: state.JobRunnable, Version: state.First, CreatedAt: createdAt}
	}
	// builds is Builds over a table holding build b1, whose one step has
	// job j.
	builds := func(j items.Job) items.Builds {
		GinkgoHelper()
		raw, err := json.Marshal(dag.Graph{Nodes: make([]dag.Node, 1)})
		Expect(err).NotTo(HaveOccurred())
		held := map[string]store.Item{}
		for _, v := range []items.Keyed{
			j,
			items.Build{ID: "b1", PipelineID: "p", Number: 1, State: state.BuildRunning, Version: state.First},
			items.BuildGraph{BuildID: "b1", Version: state.First, Graph: string(raw), Nodes: []items.GraphNode{{Jobs: []items.GraphJob{{ID: "j1"}}}}},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			held[v.Key().SK] = it
		}
		return items.Builds{Table: store.New(holding{items: held}, "t")}
	}
	// reads are the reads of a job for evaluation, each returning the
	// job's CreatedAt.
	reads := map[string]func(context.Context, items.Builds) (time.Time, error){
		"Job": func(ctx context.Context, b items.Builds) (time.Time, error) {
			j, err := b.Job(ctx, "j1")
			return j.CreatedAt, err
		},
		"Snapshot": func(ctx context.Context, b items.Builds) (time.Time, error) {
			s, err := b.Snapshot(ctx, "b1")
			if err != nil {
				return time.Time{}, err
			}
			return s.Jobs[0][0].CreatedAt, nil
		},
	}

	for name, read := range reads {
		It("reports a malformed created_at from "+name+", naming the job, rather than reading the zero time", func(ctx SpecContext) {
			_, err := read(ctx, builds(job(malformed)))
			Expect(err).To(MatchError(And(ContainSubstring("job j1: created_at"), ContainSubstring(`"yesterday"`))))
		})

		It("reads a job's created_at from "+name+", or the zero time for none", func(ctx SpecContext) {
			Expect(read(ctx, builds(job(items.Time(at))))).To(Equal(at))
			Expect(read(ctx, builds(job("")))).To(BeZero())
		})
	}

	It("refuses to count a deadline from a malformed created_at, naming the job, rather than counting none", func() {
		_, err := job(malformed).Created()
		Expect(err).To(MatchError(And(ContainSubstring("job j1: created_at"), ContainSubstring(`"yesterday"`))))
		Expect(job(items.Time(at)).Created()).To(Equal(map[state.TimerKind]time.Time{state.JobExpiryTimer: at}))
		Expect(job("").Created()).To(BeNil())
	})
})
