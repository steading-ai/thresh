package items_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// hotCounter is a DynamoDB holding at most the global capacity counter,
// whose every put and update a transaction in flight refuses until
// conflicts runs out, as reservations and releases holding the counter
// do.
type hotCounter struct {
	store.API
	counter   store.Item
	conflicts int
	puts      []*dynamodb.PutItemInput
	updates   []*dynamodb.UpdateItemInput
}

func (h *hotCounter) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: h.counter}, nil
}

func (h *hotCounter) conflict() error {
	if h.conflicts == 0 {
		return nil
	}
	h.conflicts--
	return &types.TransactionConflictException{Message: aws.String("Transaction is ongoing for the item")}
}

func (h *hotCounter) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	h.puts = append(h.puts, in)
	if err := h.conflict(); err != nil {
		return nil, err
	}
	h.counter = in.Item
	return &dynamodb.PutItemOutput{}, nil
}

func (h *hotCounter) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	h.updates = append(h.updates, in)
	if err := h.conflict(); err != nil {
		return nil, err
	}
	return &dynamodb.UpdateItemOutput{}, nil
}

// globalCounter is the global capacity counter with limit, set by the
// operator when operator is.
func globalCounter(limit string, operator bool) store.Item {
	it := store.Item{
		"pk":     &types.AttributeValueMemberS{Value: items.GlobalCapacityKey.PK},
		"sk":     &types.AttributeValueMemberS{Value: items.GlobalCapacityKey.SK},
		"in_use": &types.AttributeValueMemberN{Value: "3"},
		"limit":  &types.AttributeValueMemberN{Value: limit},
	}
	if operator {
		it["operator_set"] = &types.AttributeValueMemberBOOL{Value: true}
	}
	return it
}

var _ = Describe("Ensuring the global capacity counter", Label(testsupport.Unit, testsupport.Req(12), testsupport.Req(13)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("writes nothing to a counter that already has the limit", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("10", false), conflicts: 1 << 10}
		Expect(items.EnsureGlobalCapacity(ctx, store.New(db, "thresh"), 10)).To(Succeed())
		Expect(db.puts).To(BeEmpty())
		Expect(db.updates).To(BeEmpty())
	})

	It("writes nothing to a counter whose limit the operator set", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("4", true), conflicts: 1 << 10}
		Expect(items.EnsureGlobalCapacity(ctx, store.New(db, "thresh"), 10)).To(Succeed())
		Expect(db.puts).To(BeEmpty())
		Expect(db.updates).To(BeEmpty())
	})

	It("sets a changed limit, trying again while transactions on the counter conflict", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("4", false), conflicts: 3}
		Expect(items.EnsureGlobalCapacity(ctx, store.New(db, "thresh"), 10)).To(Succeed())
		Expect(db.puts).To(BeEmpty())
		Expect(db.updates).To(HaveLen(4))
		Expect(*db.updates[3].ConditionExpression).To(ContainSubstring("attribute_not_exists"))
	})

	It("creates a missing counter with the limit, trying again while a write conflicts", func(ctx SpecContext) {
		db := &hotCounter{conflicts: 2}
		Expect(items.EnsureGlobalCapacity(ctx, store.New(db, "thresh"), 10)).To(Succeed())
		Expect(db.puts).To(HaveLen(3))
		Expect(db.updates).To(BeEmpty())
		Expect(db.counter).To(HaveKeyWithValue("limit", &types.AttributeValueMemberN{Value: "10"}))
		Expect(db.counter).To(HaveKeyWithValue("in_use", &types.AttributeValueMemberN{Value: "0"}))
	})

	It("gives up with the conflict once its retries run out", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("4", false), conflicts: 1 << 10}
		err := items.EnsureGlobalCapacity(ctx, store.New(db, "thresh"), 10)
		var conflict *types.TransactionConflictException
		Expect(errors.As(err, &conflict)).To(BeTrue(), "%v", err)
		Expect(db.updates).To(HaveLen(items.CapacityRetries + 1))
	})
})

var _ = Describe("Marking a queue waiting on the global capacity counter", Label(testsupport.Unit, testsupport.Req(12)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("adds and removes the queue, trying again while transactions on the counter conflict", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("4", false), conflicts: 2}
		p := items.Provisioning{Table: store.New(db, "thresh")}
		Expect(p.Wait(ctx, "q")).To(Succeed())
		Expect(db.updates).To(HaveLen(3))
		db.conflicts = 2
		Expect(p.Settle(ctx, "q")).To(Succeed())
		Expect(db.updates).To(HaveLen(6))
	})

	It("gives up with the conflict once its retries run out", func(ctx SpecContext) {
		db := &hotCounter{counter: globalCounter("4", false), conflicts: 1 << 10}
		err := items.Provisioning{Table: store.New(db, "thresh")}.Settle(ctx, "q")
		var conflict *types.TransactionConflictException
		Expect(errors.As(err, &conflict)).To(BeTrue(), "%v", err)
		Expect(db.updates).To(HaveLen(items.CapacityRetries + 1))
	})
})
