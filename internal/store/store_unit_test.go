package store_test

import (
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func jobKey(i int) store.Key { return store.Key{PK: fmt.Sprintf("JOB#%d", i), SK: "JOB"} }

func setState(s string) expression.UpdateBuilder {
	return expression.Set(expression.Name("state"), expression.Value(s))
}

func versionItem(v state.Version) store.Item {
	return store.Item{"version": &types.AttributeValueMemberN{Value: fmt.Sprint(v)}}
}

var _ = Describe("A transaction", Label(testsupport.Unit, testsupport.Req(12)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("is refused before any call when it has more than 100 actions", func(ctx SpecContext) {
		api := &fakeAPI{}
		tx := &store.Tx{}
		for i := range 101 {
			tx.Update(jobKey(i), setState("x"), expression.ConditionBuilder{})
		}
		Expect(store.New(api, "t").Write(ctx, tx)).To(MatchError(store.ErrTooManyActions))
		Expect(api.calls).To(BeZero())
	})

	It("is refused before any call when two actions share a key", func(ctx SpecContext) {
		api := &fakeAPI{}
		tx := (&store.Tx{}).
			Update(jobKey(1), setState("x"), expression.ConditionBuilder{}).
			ConditionCheck(jobKey(2), expression.AttributeExists(expression.Name("pk"))).
			Delete(jobKey(1), expression.ConditionBuilder{})
		err := store.New(api, "t").Write(ctx, tx)
		Expect(err).To(MatchError(store.ErrDuplicateKey))
		Expect(err).To(MatchError(ContainSubstring("actions 0 and 2 both act on JOB#1 / JOB")))
		Expect(api.calls).To(BeZero())
		Expect(store.New(api, "t").Write(ctx, &store.Tx{})).To(MatchError(store.ErrEmptyTx))
	})

	It("names the action whose condition cancelled it, by index and key", func(ctx SpecContext) {
		api := &fakeAPI{transact: func(in *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			Expect(in.TransactItems).To(HaveLen(3))
			return nil, &types.TransactionCanceledException{
				Message: aws.String("Transaction cancelled"),
				CancellationReasons: []types.CancellationReason{
					{Code: aws.String("None")},
					{Code: aws.String("ConditionalCheckFailed"), Message: aws.String("The conditional request failed"), Item: versionItem(4)},
					{Code: aws.String("None")},
				},
			}
		}}
		tx := (&store.Tx{}).
			Update(jobKey(1), setState("x"), expression.ConditionBuilder{}).
			Update(jobKey(2), setState("y"), expression.Name("version").Equal(expression.Value(3))).
			Put(store.Item{"pk": &types.AttributeValueMemberS{Value: "ENV#e"}, "sk": &types.AttributeValueMemberS{Value: "ENV"}}, expression.ConditionBuilder{})
		err := store.New(api, "t").Write(ctx, tx)
		var txErr *store.TxError
		Expect(err).To(BeAssignableToTypeOf(txErr))
		txErr = err.(*store.TxError)
		Expect(txErr.Index).To(Equal(1))
		Expect(txErr.Key).To(Equal(jobKey(2)))
		Expect(txErr.Action).To(Equal(store.ActionUpdate))
		Expect(txErr.Code).To(Equal("ConditionalCheckFailed"))
		Expect(txErr.Current).To(Equal(versionItem(4)))
		Expect(err).To(MatchError("store: transaction cancelled by action 1 (Update on JOB#2 / JOB): ConditionalCheckFailed"))
		Expect(txErr.Retryable()).To(BeFalse())
		var cancelled *types.TransactionCanceledException
		Expect(errors.As(err, &cancelled)).To(BeTrue())
	})

	It("marks a conflict with another write as retryable", func(ctx SpecContext) {
		api := &fakeAPI{transact: func(*dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			return nil, &types.TransactionCanceledException{CancellationReasons: []types.CancellationReason{
				{Code: aws.String(store.CodeTransactionConflict)},
			}}
		}}
		err := store.New(api, "t").Write(ctx, (&store.Tx{}).Update(jobKey(1), setState("x"), expression.ConditionBuilder{}))
		var txErr *store.TxError
		Expect(errors.As(err, &txErr)).To(BeTrue())
		Expect(txErr.Retryable()).To(BeTrue())
	})

	It("refuses a put without a key, and a condition check without a condition", func(ctx SpecContext) {
		api := &fakeAPI{}
		Expect(store.New(api, "t").Write(ctx, (&store.Tx{}).Put(store.Item{}, expression.ConditionBuilder{}))).To(MatchError(store.ErrNoKey))
		Expect(store.New(api, "t").Write(ctx, (&store.Tx{}).ConditionCheck(jobKey(1), expression.ConditionBuilder{}))).
			To(MatchError(ContainSubstring("a condition check needs a condition")))
		Expect(api.calls).To(BeZero())
	})
})

var _ = Describe("A refused transition", Label(testsupport.Unit, testsupport.Req(9)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	refuse := func(current store.Item) *fakeAPI {
		return &fakeAPI{
			update: func(in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				Expect(*in.ConditionExpression).To(ContainSubstring("="))
				Expect(in.ReturnValuesOnConditionCheckFailure).To(Equal(types.ReturnValuesOnConditionCheckFailureAllOld))
				return nil, &types.ConditionalCheckFailedException{Message: aws.String("failed"), Item: current}
			},
			get: func(*dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) { return &dynamodb.GetItemOutput{}, nil },
		}
	}

	It("is stale when the item is at another version", func(ctx SpecContext) {
		_, err := store.New(refuse(versionItem(3)), "t").Transition(ctx, jobKey(1), 2, nil)
		Expect(err).To(Equal(store.ErrStale{Current: 3}))
	})

	It("is a condition error when only the caller's condition failed", func(ctx SpecContext) {
		_, err := store.New(refuse(versionItem(2)), "t").Transition(ctx, jobKey(1), 2, func(m *store.Mutation) {
			m.Condition = expression.Name("state").Equal(expression.Value("runnable"))
		})
		var cond *store.ConditionError
		Expect(err).To(BeAssignableToTypeOf(cond))
	})

	It("is not found when there is no item", func(ctx SpecContext) {
		_, err := store.New(refuse(nil), "t").Transition(ctx, jobKey(1), 2, nil)
		Expect(err).To(MatchError(store.ErrNotFound))
	})
})

var _ = Describe("A batched read", Label(testsupport.Unit, testsupport.Req(15)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("reads in batches of 100, strongly consistent, sending again the keys a batch left unprocessed", func(ctx SpecContext) {
		var sizes []int
		api := &fakeAPI{batchGet: func(in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
			ka := in.RequestItems["t"]
			Expect(aws.ToBool(ka.ConsistentRead)).To(BeTrue())
			sizes = append(sizes, len(ka.Keys))
			out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{"t": ka.Keys[:len(ka.Keys)-1]}}
			if len(ka.Keys) > 1 {
				out.UnprocessedKeys = map[string]types.KeysAndAttributes{"t": {Keys: ka.Keys[len(ka.Keys)-1:], ConsistentRead: aws.Bool(true)}}
			} else {
				out.Responses["t"] = ka.Keys
			}
			return out, nil
		}}
		keys := make([]store.Key, 150)
		for i := range keys {
			keys[i] = jobKey(i)
		}
		its, err := store.New(api, "t").GetMany(ctx, keys, true)
		Expect(err).NotTo(HaveOccurred())
		Expect(its).To(HaveLen(150))
		Expect(sizes).To(Equal([]int{100, 1, 50, 1}))
	})
})
