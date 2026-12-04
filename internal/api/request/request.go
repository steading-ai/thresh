// Package request reads what the native API's requests share, page sizes
// and page tokens, and builds what their handlers answer alike: the
// idempotency receipt and an invalid-argument refusal.
package request

import (
	"context"
	"encoding/base64"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
)

// DefaultPageSize is a List request's page size when it names none, and
// MaxPageSize the largest, the max_page_size the protos declare; a larger
// page_size is clamped to it.
const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// Size reads a List request's page_size.
func Size(size int32) (int, error) {
	switch {
	case size < 0:
		return 0, Invalid("page_size", "page_size is negative")
	case size == 0:
		return DefaultPageSize, nil
	}
	return min(int(size), MaxPageSize), nil
}

// Paging reads a List request's page_size and the cursor its page_token
// carries, empty for the first page.
func Paging(size int32, pageToken string) (int, string, error) {
	n, err := Size(size)
	if err != nil || pageToken == "" {
		return n, "", err
	}
	c, err := base64.RawURLEncoding.DecodeString(pageToken)
	if err != nil || len(c) == 0 {
		return 0, "", Invalid("page_token", "page_token is not one this procedure returned")
	}
	return n, string(c), nil
}

// Token is the page_token that carries cursor, empty for none.
func Token(cursor string) string {
	if cursor == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(cursor))
}

// Receipt returns the idempotency receipt to commit with the call's work,
// answering response, or nil when the call needs none.
func Receipt(ctx context.Context, response proto.Message) (idempotency.Write, error) {
	w, ok, err := idempotency.ReceiptFor(ctx, response)
	if !ok {
		return nil, err
	}
	return w, err
}

// Invalid refuses a request whose field is invalid, for the reason msg.
func Invalid(field, msg string) error {
	return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, msg, rpcerror.WithMetadata("field", field))
}
