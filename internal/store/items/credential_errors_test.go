package items_test

import (
	"context"
	"errors"
	"time"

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

// failing is a DynamoDB whose every read, put and update fails, and whose
// every transaction is cancelled by a conflict on its second action.
type failing struct {
	store.API
	sends *int
}

func (failing) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return nil, errors.New("ProvisionedThroughputExceededException: rate exceeded")
}

func (failing) PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return nil, errors.New("ProvisionedThroughputExceededException: rate exceeded")
}

func (failing) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return nil, errors.New("ProvisionedThroughputExceededException: rate exceeded")
}

// refusing is a DynamoDB that cancels every transaction with code on its
// first action.
type refusing struct {
	store.API
	code string
}

func (r refusing) TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	code := r.code
	return nil, &types.TransactionCanceledException{
		Message:             aws.String("Transaction cancelled"),
		CancellationReasons: []types.CancellationReason{{Code: &code}},
	}
}

func (f failing) TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	*f.sends++
	code := store.CodeTransactionConflict
	return nil, &types.TransactionCanceledException{
		Message:             aws.String("Transaction cancelled"),
		CancellationReasons: []types.CancellationReason{{Code: aws.String("None")}, {Code: &code}},
	}
}

var _ = Describe("A credential write that fails", Label(testsupport.Unit, testsupport.Req(27)), func() {
	hash := creds.Hash("bka_" + "A0123456789abcdefghijklmnopqrstuvwxyzABCDEF")
	previous := creds.Hash("bka_" + "Z0123456789abcdefghijklmnopqrstuvwxyzABCDEF")
	at := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)

	// keyless asserts err names neither token's hash, and so no credential
	// key.
	keyless := func(err error) {
		GinkgoHelper()
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).NotTo(ContainSubstring(hash))
		Expect(err.Error()).NotTo(ContainSubstring(previous))
	}

	It("reports every credential kind's creation without the credential's key", func(ctx SpecContext) {
		sends := 0
		c := items.Credentials{Table: store.New(failing{sends: &sends}, "thresh")}
		for _, kind := range []creds.Kind{creds.KindAgent, creds.KindAcquisition, creds.KindJob} {
			err := c.Create(ctx, creds.Record{Hash: hash, Kind: kind, EnvID: "env-1", JobID: "job-1"})
			keyless(err)
			var txErr *store.TxError
			Expect(errors.As(err, &txErr)).To(BeTrue(), "callers still find the cancellation")
			Expect(txErr.Code).To(Equal(store.CodeTransactionConflict))
		}
		Expect(sends).To(Equal(9), "each retried as a token's write is")

		err := c.Create(ctx, creds.Record{Hash: hash, Kind: creds.KindJob, JobID: "job-1"})
		keyless(err)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))
	})

	It("reports a revocation and an agent token's replacement without the credentials' keys", func(ctx SpecContext) {
		c := items.Credentials{Table: store.New(failing{sends: new(int)}, "thresh")}
		err := c.Revoke(ctx, hash, creds.Terminated, at)
		keyless(err)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))

		err = c.ReplaceAgent(ctx, creds.Record{Hash: hash, EnvID: "env-1"}, previous, at)
		keyless(err)
		Expect(err).To(MatchError(creds.ErrConflict))

		for _, code := range []string{store.CodeConditionalCheckFailed, "ValidationError"} {
			c = items.Credentials{Table: store.New(refusing{code: code}, "thresh")}
			err = c.ReplaceAgent(ctx, creds.Record{Hash: hash, EnvID: "env-1"}, previous, at)
			keyless(err)
			var txErr *store.TxError
			Expect(errors.As(err, &txErr)).To(BeTrue())
			Expect(txErr.Code).To(Equal(code))
			Expect(err).To(MatchError(ContainSubstring("transaction cancelled by action 0")))
		}
	})

	It("keeps DynamoDB's own description of a failure", func(ctx SpecContext) {
		c := items.Credentials{Table: store.New(failing{sends: new(int)}, "thresh")}
		err := c.Create(ctx, creds.Record{Hash: hash, Kind: creds.KindJob, JobID: "job-1"})
		Expect(err).To(MatchError("items: creating a credential: ProvisionedThroughputExceededException: rate exceeded"))
	})
})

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
