package store_test

import (
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Refused", Label(testsupport.Unit, testsupport.Req(20)), func() {
	DescribeTable("tells a write its condition refused from any other failure",
		func(err error, refused bool) {
			Expect(store.Refused(err)).To(Equal(refused))
		},
		Entry("a stale version", fmt.Errorf("wrapped: %w", store.ErrStale{Current: 4}), true),
		Entry("a failed condition", &store.ConditionError{}, true),
		Entry("a create of an existing item", fmt.Errorf("wrapped: %w", store.ErrExists), true),
		Entry("a transaction cancelled by a condition", &store.TxError{Code: store.CodeConditionalCheckFailed}, true),
		Entry("a transaction conflict", &store.TxError{Code: store.CodeTransactionConflict}, false),
		Entry("a missing item", store.ErrNotFound, false),
		Entry("any other error", errors.New("throttled"), false),
		Entry("no error", nil, false),
	)
})
