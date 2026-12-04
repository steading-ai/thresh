package items_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// failing is a DynamoDB whose every read fails.
type failing struct{ store.API }

func (failing) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return nil, errors.New("ProvisionedThroughputExceededException: rate exceeded")
}

var _ = Describe("A credential read that fails", Label(testsupport.Unit, testsupport.Req(27)), func() {
	It("reports the failure without the credential's key, which holds its token's hash", func(ctx SpecContext) {
		table := store.New(failing{}, "thresh")
		hash := creds.Hash("thr_" + "A0123456789abcdefghijklmnopqrstuvwxyzABCDEF")
		_, err := items.APITokens{Table: table}.ByHash(ctx, hash)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))
		Expect(err.Error()).NotTo(ContainSubstring(hash))
		_, err = items.Credentials{Table: table}.Get(ctx, hash)
		Expect(err).To(MatchError(ContainSubstring("rate exceeded")))
		Expect(err.Error()).NotTo(ContainSubstring(hash))
	})
})
