// Package api serves the native Connect API (docs/api.md,
// docs/adr/0006-ingress-and-native-api.md): its authentication, and the
// handlers of the procedures that exist.
package api

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect/v2"
	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/log/rpclog"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
)

// Verifier verifies a native API token: apitoken.Service.
type Verifier interface {
	Verify(ctx context.Context, bearer string) (apitoken.Token, error)
}

type principalKey struct{}

// PrincipalOf returns the token a call was authenticated with.
func PrincipalOf(ctx context.Context) (apitoken.Token, bool) {
	t, ok := ctx.Value(principalKey{}).(apitoken.Token)
	return t, ok
}

// Principal names the caller of ctx's call, for logs and for scoping
// idempotency keys, or "" when the call was not authenticated.
func Principal(ctx context.Context) string {
	t, ok := PrincipalOf(ctx)
	if !ok {
		return ""
	}
	return "token:" + t.ID
}

// RequiredScope returns the scope method declares through
// thresh.v1.required_scope, or false when it declares none.
func RequiredScope(method protoreflect.MethodDescriptor) (apitoken.Scope, bool) {
	s, _ := proto.GetExtension(method.Options(), threshv1.E_RequiredScope).(threshv1.Scope)
	scope := apitoken.Scope(s)
	return scope, scope.Valid()
}

// Authenticate admits a call whose `Authorization: Bearer <token>` is a
// native API token whose scope includes the scope the procedure declares,
// before the handler reads any state, and puts the token on the call's
// context. A call with no token, or one that isn't accepted, fails
// unauthenticated; a token whose scope is too narrow fails
// permission_denied, naming the scope needed. A procedure that declares
// no scope is refused to everyone.
func Authenticate(v Verifier) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			method, ok := spec.Schema.(protoreflect.MethodDescriptor)
			if !ok {
				return rpcerror.From(fmt.Errorf("api: %s has no protobuf schema", spec.Procedure))
			}
			need, ok := RequiredScope(method)
			if !ok {
				return rpcerror.From(fmt.Errorf("api: %s declares no scope", spec.Procedure))
			}
			bearer, ok := bearerOf(ctx)
			if !ok {
				return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_UNAUTHENTICATED,
					"a native API token is required, as Authorization: Bearer <token>")
			}
			t, err := v.Verify(ctx, bearer)
			switch {
			case errors.Is(err, apitoken.ErrMalformed), errors.Is(err, apitoken.ErrUnknown),
				errors.Is(err, apitoken.ErrExpired), errors.Is(err, apitoken.ErrRevoked):
				return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_UNAUTHENTICATED,
					"the token is not a native API token, or is unknown, expired or revoked", rpcerror.WithCause(err))
			case err != nil:
				return rpcerror.From(err)
			}
			ctx = context.WithValue(ctx, principalKey{}, t)
			rpclog.SetPrincipal(ctx, Principal(ctx))
			if !t.Allows(need) {
				return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_PERMISSION_DENIED,
					fmt.Sprintf("%s needs scope %q; the token has scope %q", method.FullName(), need, t.Scope),
					rpcerror.WithMetadata("required_scope", need.String()))
			}
			return next(ctx, spec, stream)
		}
	}
}

// bearerOf returns the credential of the call's `Authorization: Bearer`
// header.
func bearerOf(ctx context.Context) (string, bool) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return "", false
	}
	scheme, credential, ok := strings.Cut(info.RequestHeader().Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || credential == "" || strings.ContainsAny(credential, " \t") {
		return "", false
	}
	return credential, true
}
