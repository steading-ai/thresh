package api_test

import (
	"context"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// procedures returns every method thresh.v1 declares, by procedure name.
func procedures() map[string]protoreflect.MethodDescriptor {
	out := map[string]protoreflect.MethodDescriptor{}
	protoregistry.GlobalFiles.RangeFilesByPackage("thresh.v1", func(f protoreflect.FileDescriptor) bool {
		for i := range f.Services().Len() {
			s := f.Services().Get(i)
			for j := range s.Methods().Len() {
				m := s.Methods().Get(j)
				out["/"+string(s.FullName())+"/"+string(m.Name())] = m
			}
		}
		return true
	})
	return out
}

// tokenProcedures have handlers; every other procedure answers
// unimplemented once a call is admitted.
var tokenProcedures = []string{
	threshv1connect.OperatorServiceCreateTokenProcedure,
	threshv1connect.OperatorServiceListTokensProcedure,
	threshv1connect.OperatorServiceRevokeTokenProcedure,
}

var _ = Describe("Native API authentication", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var w *world

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		w = newWorld()
	})

	It("serves every procedure the descriptors declare", func() {
		var served []string
		for spec := range w.server.Specs() {
			served = append(served, spec.Procedure)
		}
		want := procedures()
		Expect(want).To(HaveLen(48))
		Expect(served).To(ConsistOf(slices.Collect(func(yield func(string) bool) {
			for p := range want {
				if !yield(p) {
					return
				}
			}
		})))
	})

	It("admits each credential to exactly the procedures its scope reaches, on every procedure", Label(testsupport.Req(24), testsupport.Req(27)), func(ctx SpecContext) {
		_, read := w.issue(ctx, apitoken.Token{Scope: apitoken.Read})
		_, submit := w.issue(ctx, apitoken.Token{Scope: apitoken.Submit})
		_, operate := w.issue(ctx, apitoken.Token{Scope: apitoken.Operate})
		revokedID, revoked := w.issue(ctx, apitoken.Token{Scope: apitoken.Operate})
		_, expired := w.issue(ctx, apitoken.Token{Scope: apitoken.Operate, ExpiresAt: w.now.Add(time.Minute)})
		_, err := w.tokens.Revoke(ctx, revokedID, nil)
		Expect(err).NotTo(HaveOccurred())
		job, err := creds.Opaque(creds.PrefixJob)
		Expect(err).NotTo(HaveOccurred())
		w.now = w.now.Add(time.Hour)

		type credential struct {
			name   string
			header string
			scope  apitoken.Scope
		}
		credentials := []credential{
			{"no token", "", 0},
			{"a read token", "Bearer " + read, apitoken.Read},
			{"a submit token", "Bearer " + submit, apitoken.Submit},
			{"an operate token", "Bearer " + operate, apitoken.Operate},
			{"a revoked token", "Bearer " + revoked, 0},
			{"an expired token", "Bearer " + expired, 0},
			{"a job token", "Bearer " + job, 0},
			{"an operate token in another scheme", "Token " + operate, 0},
		}
		checked := 0
		for procedure, method := range procedures() {
			need, ok := api.RequiredScope(method)
			Expect(ok).To(BeTrue(), procedure)
			for _, c := range credentials {
				_, err := w.call(ctx, procedure, c.header, nil)
				code := connect.CodeOf(err)
				reason, _ := rpcerror.Reason(err)
				switch {
				case c.scope == 0:
					Expect(code).To(Equal(connect.CodeUnauthenticated), "%s with %s", procedure, c.name)
					Expect(reason).To(Equal("unauthenticated"), "%s with %s", procedure, c.name)
				case c.scope < need:
					Expect(code).To(Equal(connect.CodePermissionDenied), "%s with %s", procedure, c.name)
					Expect(reason).To(Equal("permission_denied"), "%s with %s", procedure, c.name)
					Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("required_scope", need.String()))
				case slices.Contains(tokenProcedures, procedure):
					Expect(code).NotTo(BeElementOf(connect.CodeUnauthenticated, connect.CodePermissionDenied, connect.CodeUnimplemented),
						"%s with %s: %v", procedure, c.name, err)
				default:
					Expect(code).To(Equal(connect.CodeUnimplemented), "%s with %s: %v", procedure, c.name, err)
				}
				if err != nil {
					Expect(err.Error()).NotTo(ContainSubstring("thr_"), "a refusal never echoes the token")
				}
				checked++
			}
		}
		Expect(checked).To(Equal(48 * len(credentials)))
		Expect(w.logs.String()).To(ContainSubstring(`"code":"permission_denied"`))
		for _, bearer := range []string{read, submit, operate, revoked, expired, job} {
			Expect(w.logs.String()).NotTo(ContainSubstring(bearer), "the access log never holds a token")
			Expect(w.logs.String()).NotTo(ContainSubstring(creds.Hash(bearer)), "nor its hash")
		}
	})

	It("refuses a read token's SubmitBuild as permission_denied naming scope submit", func(ctx SpecContext) {
		_, read := w.issue(ctx, apitoken.Token{Scope: apitoken.Read})
		_, err := w.call(ctx, threshv1connect.BuildServiceSubmitBuildProcedure, "Bearer "+read, &threshv1.SubmitBuildRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied))
		Expect(err.Error()).To(ContainSubstring(`needs scope "submit"`))
		detail := rpcerror.Detail(err)
		Expect(detail.GetReason()).To(Equal("PERMISSION_DENIED"))
		Expect(detail.GetNextStep()).NotTo(BeEmpty())
		Expect(detail.GetMetadata()).To(HaveKeyWithValue("required_scope", "submit"))
	})

	It("names the missing credential, with a next step", func(ctx SpecContext) {
		_, err := w.call(ctx, threshv1connect.BuildServiceGetBuildProcedure, "", nil)
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated))
		Expect(err.Error()).To(ContainSubstring("Authorization: Bearer"))
		Expect(rpcerror.Detail(err).GetNextStep()).NotTo(BeEmpty())
	})

	It("refuses a revoked token on the very next request", func(ctx SpecContext) {
		id, bearer := w.issue(ctx, apitoken.Token{Scope: apitoken.Operate})
		_, err := w.call(ctx, threshv1connect.OperatorServiceListTokensProcedure, "Bearer "+bearer, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = w.call(ctx, threshv1connect.OperatorServiceRevokeTokenProcedure, "Bearer "+bearer, &threshv1.RevokeTokenRequest{TokenId: id})
		Expect(err).NotTo(HaveOccurred())
		_, err = w.call(ctx, threshv1connect.OperatorServiceListTokensProcedure, "Bearer "+bearer, nil)
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated))
	})

	It("puts the token on the call's context for the handler", func(ctx SpecContext) {
		id, bearer := w.issue(ctx, apitoken.Token{Scope: apitoken.Read, Pipelines: []string{"web"}})
		var seen apitoken.Token
		srv := connect.NewServer(api.Authenticate(w.tokens))
		threshv1connect.RegisterBuildServiceHandler(srv, recorder{seen: &seen})
		info := &connect.CallInfo{}
		info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		Expect(srv.Call(ctx, threshv1connect.BuildServiceGetBuildProcedure, info, &stream{})).To(Succeed())
		Expect(seen.ID).To(Equal(id))
		Expect(seen.AllowsPipeline("web")).To(BeTrue())
		Expect(seen.AllowsPipeline("api")).To(BeFalse())
	})
})

// recorder is a BuildService whose GetBuild records the caller's token.
type recorder struct {
	threshv1connect.UnimplementedBuildServiceHandler
	seen *apitoken.Token
}

func (r recorder) GetBuild(ctx context.Context, _ *threshv1.GetBuildRequest) (*threshv1.GetBuildResponse, error) {
	*r.seen, _ = api.PrincipalOf(ctx)
	return &threshv1.GetBuildResponse{}, nil
}
