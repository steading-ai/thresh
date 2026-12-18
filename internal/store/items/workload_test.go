package items_test

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// held answers reads from items, by partition key.
type held struct {
	store.API
	items map[string]store.Item
}

func (h held) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: h.items[in.Key["pk"].(*types.AttributeValueMemberS).Value]}, nil
}

func (h held) BatchGetItem(_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out := map[string][]map[string]types.AttributeValue{}
	for table, ka := range in.RequestItems {
		for _, k := range ka.Keys {
			if it, ok := h.items[k["pk"].(*types.AttributeValueMemberS).Value]; ok {
				out[table] = append(out[table], it)
			}
		}
	}
	return &dynamodb.BatchGetItemOutput{Responses: out}, nil
}

var _ = Describe("A workload job's build", Label(testsupport.Unit, testsupport.Req(28)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	read := func(ctx SpecContext, b items.Build) workload.Job {
		GinkgoHelper()
		it := map[string]store.Item{}
		for _, v := range []items.Keyed{
			items.Job{ID: "J", BuildID: "B", PipelineID: "P", QueueID: "Q", State: state.JobRunning},
			items.Pipeline{ID: "P", Slug: "hello"},
			items.Queue{ID: "Q", QueueKey: "default"},
			b,
		} {
			e, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			it[v.Key().PK] = e
		}
		got, _, err := items.WorkloadJobs{Table: store.New(held{items: it}, "thresh")}.WorkloadJob(ctx, "J")
		Expect(err).NotTo(HaveOccurred())
		return got
	}

	It("gives its branch, and no pull request for a push", func(ctx SpecContext) {
		j := read(ctx, items.Build{ID: "B", PipelineID: "P", Branch: "main", Env: map[string]string{"BUILDKITE_PULL_REQUEST": "false"}})
		Expect([]any{j.Branch, j.PullRequest}).To(Equal([]any{"main", false}))
		j = read(ctx, items.Build{ID: "B", PipelineID: "P", Branch: "main"})
		Expect([]any{j.Branch, j.PullRequest}).To(Equal([]any{"main", false}), "a build submitted without the variable")
	})

	It("gives a pull request's branch, and that a pull request started it", func(ctx SpecContext) {
		j := read(ctx, items.Build{ID: "B", PipelineID: "P", Branch: "renovate/x", Env: map[string]string{"BUILDKITE_PULL_REQUEST": "42"}})
		Expect([]any{j.Branch, j.PullRequest}).To(Equal([]any{"renovate/x", true}))
	})
})

var _ = Describe("A workload job's timeout", Label(testsupport.Unit, testsupport.Req(28)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	started := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

	read := func(ctx SpecContext, j items.Job, due string) time.Time {
		GinkgoHelper()
		it := map[string]store.Item{}
		for _, v := range []items.Keyed{j, items.Pipeline{ID: "P", Slug: "hello"}, items.Queue{ID: "Q", QueueKey: "default"}} {
			e, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			it[v.Key().PK] = e
		}
		if due != "" {
			it[j.Key().PK][state.JobTimeoutTimer.DueAttribute()] = &types.AttributeValueMemberS{Value: due}
		}
		got, _, err := items.WorkloadJobs{Table: store.New(held{items: it}, "thresh")}.WorkloadJob(ctx, j.ID)
		Expect(err).NotTo(HaveOccurred())
		return got.TimeoutDue
	}
	job := items.Job{ID: "J", PipelineID: "P", QueueID: "Q", State: state.JobRunning, TimeoutMinutes: 1, StartReceivedAt: store.Due(started)}

	It("is its armed timeout deadline's due time, whatever a minute lasts", func(ctx SpecContext) {
		Expect(read(ctx, job, store.Due(started.Add(20*time.Second)))).To(Equal(started.Add(20 * time.Second)))
	})

	It("has passed for a started job with a timeout and no armed deadline", func(ctx SpecContext) {
		Expect(read(ctx, job, "")).To(Equal(started))
	})

	It("is none for a job without a timeout", func(ctx SpecContext) {
		j := job
		j.TimeoutMinutes = 0
		Expect(read(ctx, j, "")).To(BeZero())
	})
})
