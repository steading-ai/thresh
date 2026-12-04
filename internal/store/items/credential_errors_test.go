package items_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// failing is a DynamoDB whose every read fails, and whose every
// transaction is cancelled by a conflict on its second action.
type failing struct {
	store.API
	sends *int
}

func (failing) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return nil, errors.New("ProvisionedThroughputExceededException: rate exceeded")
}

func (f failing) TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	*f.sends++
	code := store.CodeTransactionConflict
	return nil, &types.TransactionCanceledException{
		Message:             aws.String("Transaction cancelled"),
		CancellationReasons: []types.CancellationReason{{Code: aws.String("None")}, {Code: &code}},
	}
}

var _ = Describe("A credential read that fails", Label(testsupport.Unit, testsupport.Req(27)), func() {
	It("reports the failure without the credential's key, which holds its token's hash", func(ctx SpecContext) {
		table := store.New(failing{sends: new(int)}, "thresh")
		hash := creds.Hash("thr_" + "A0123456789abcdefghijklmnopqrstuvwxyzABCDEF")
		_, err := items.APITokens{Table: table}.ByHash(ctx, hash)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))
		Expect(err.Error()).NotTo(ContainSubstring(hash))
		_, err = items.Credentials{Table: table}.Get(ctx, hash)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))
		Expect(err.Error()).NotTo(ContainSubstring(hash))
	})

	It("retries a token's write that conflicts, then reports it without the credential's key", func(ctx SpecContext) {
		sends := 0
		table := store.New(failing{sends: &sends}, "thresh")
		hash := creds.Hash("thr_" + "A0123456789abcdefghijklmnopqrstuvwxyzABCDEF")
		err := items.APITokens{Table: table}.Create(ctx, apitoken.Token{ID: "t", Description: "d", Scope: apitoken.Read}, hash, nil)
		var txErr *store.TxError
		Expect(errors.As(err, &txErr)).To(BeTrue())
		Expect(txErr.Code).To(Equal(store.CodeTransactionConflict))
		Expect(sends).To(Equal(3))
		Expect(err.Error()).NotTo(ContainSubstring(hash))
	})
})
