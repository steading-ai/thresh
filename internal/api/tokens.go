package api

import (
	"context"
	"errors"
	"strings"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
)

// DefaultPageSize and MaxPageSize bound a page of ListTokens.
const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// Operator serves OperatorService: the token procedures, and
// unimplemented for the rest.
type Operator struct {
	threshv1connect.UnimplementedOperatorServiceHandler
	Tokens *apitoken.Service
}

// CreateToken issues a token. Its idempotency receipt holds the response
// without the bearer, which is never stored: a repeat of the request
// answers with the token's description and no bearer.
func (o *Operator) CreateToken(ctx context.Context, req *threshv1.CreateTokenRequest) (*threshv1.CreateTokenResponse, error) {
	spec := req.GetToken()
	t := apitoken.Token{
		Description: spec.GetDescription(), Scope: apitoken.Scope(spec.GetScope()), Pipelines: spec.GetPipelineSlugs(),
	}
	if spec.GetExpiresAt() != nil {
		t.ExpiresAt = spec.GetExpiresAt().AsTime()
	}
	issued, bearer, err := o.Tokens.Issue(ctx, t, func(t apitoken.Token) (idempotency.Write, error) {
		return receipt(ctx, &threshv1.CreateTokenResponse{Token: message(t)})
	})
	if err != nil {
		return nil, tokenError(err)
	}
	return &threshv1.CreateTokenResponse{Token: message(issued), Bearer: bearer}, nil
}

// ListTokens lists tokens' descriptions, newest first.
func (o *Operator) ListTokens(ctx context.Context, req *threshv1.ListTokensRequest) (*threshv1.ListTokensResponse, error) {
	size := int(req.GetPageSize())
	switch {
	case size < 0:
		return nil, rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, "page_size is negative",
			rpcerror.WithMetadata("field", "page_size"))
	case size == 0:
		size = DefaultPageSize
	case size > MaxPageSize:
		size = MaxPageSize
	}
	after, ok := strings.CutPrefix(req.GetPageToken(), pageTokenPrefix)
	if req.GetPageToken() != "" && (!ok || !ulid(after)) {
		return nil, rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, "page_token is not one ListTokens returned",
			rpcerror.WithMetadata("field", "page_token"))
	}
	tokens, next, err := o.Tokens.List(ctx, req.GetIncludeRevoked(), after, size)
	if err != nil {
		return nil, rpcerror.From(err)
	}
	res := &threshv1.ListTokensResponse{}
	for _, t := range tokens {
		res.Tokens = append(res.Tokens, message(t))
	}
	if next != "" {
		res.NextPageToken = pageTokenPrefix + next
	}
	return res, nil
}

// pageTokenPrefix marks a ListTokens page token, which names the last
// token of the page before.
const pageTokenPrefix = "after:"

// RevokeToken revokes a token; the next request presenting it fails.
func (o *Operator) RevokeToken(ctx context.Context, req *threshv1.RevokeTokenRequest) (*threshv1.RevokeTokenResponse, error) {
	if req.GetTokenId() == "" {
		return nil, rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, "token_id is required",
			rpcerror.WithMetadata("field", "token_id"))
	}
	t, err := o.Tokens.Revoke(ctx, req.GetTokenId(), func(t apitoken.Token) (idempotency.Write, error) {
		return receipt(ctx, &threshv1.RevokeTokenResponse{Token: message(t)})
	})
	if err != nil {
		return nil, tokenError(err)
	}
	return &threshv1.RevokeTokenResponse{Token: message(t)}, nil
}

// receipt returns the receipt to commit with the call's work, or nil when
// the call needs none.
func receipt(ctx context.Context, response proto.Message) (idempotency.Write, error) {
	w, ok, err := idempotency.ReceiptFor(ctx, response)
	if !ok {
		return nil, err
	}
	return w, err
}

func message(t apitoken.Token) *threshv1.Token {
	m := &threshv1.Token{
		TokenId: t.ID, Description: t.Description, Scope: threshv1.Scope(t.Scope), PipelineSlugs: t.Pipelines,
		CreatedAt: timestamppb.New(t.CreatedAt),
	}
	if !t.ExpiresAt.IsZero() {
		m.ExpiresAt = timestamppb.New(t.ExpiresAt)
	}
	if !t.RevokedAt.IsZero() {
		m.RevokedAt = timestamppb.New(t.RevokedAt)
	}
	return m
}

func tokenError(err error) error {
	switch {
	case errors.Is(err, apitoken.ErrInvalid):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, strings.TrimPrefix(err.Error(), "apitoken: invalid token: "),
			rpcerror.WithMetadata("field", "token"))
	case errors.Is(err, apitoken.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, "no token has that token_id",
			rpcerror.WithMetadata("field", "token_id"))
	}
	return rpcerror.From(err)
}

// ulid reports whether s is a ULID as token IDs are: 26 characters of
// Crockford's base32.
func ulid(s string) bool {
	if len(s) != 26 {
		return false
	}
	for _, c := range s {
		if !strings.ContainsRune("0123456789ABCDEFGHJKMNPQRSTVWXYZ", c) {
			return false
		}
	}
	return true
}
