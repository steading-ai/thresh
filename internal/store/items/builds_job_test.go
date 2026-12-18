package items_test

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// holding is a DynamoDB whose every read finds item.
type holding struct {
	store.API
	item store.Item
}

func (h holding) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: h.item}, nil
}

var _ = Describe("reading a job for evaluation", Label(testsupport.Unit, testsupport.Req(17)), func() {
	read := func(ctx context.Context, createdAt string) error {
		GinkgoHelper()
		it, err := items.Encode(items.Job{ID: "j1", BuildID: "b1", State: state.JobRunnable, Version: state.First, CreatedAt: createdAt})
		Expect(err).NotTo(HaveOccurred())
		_, err = items.Builds{Table: store.New(holding{item: it}, "t")}.Job(ctx, "j1")
		return err
	}

	It("reports a malformed created_at, naming the job, rather than reading it as the zero time", func(ctx SpecContext) {
		Expect(read(ctx, "yesterday")).To(MatchError(And(ContainSubstring("job j1"), ContainSubstring(`created_at: items: time "yesterday"`))))
	})

	It("reads a job with no created_at, or a well-formed one", func(ctx SpecContext) {
		Expect(read(ctx, "")).To(Succeed())
		Expect(read(ctx, "2026-12-18T08:00:00.000Z")).To(Succeed())
	})
})
