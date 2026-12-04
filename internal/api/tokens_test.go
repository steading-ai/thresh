package api_test

import (
	"fmt"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The token procedures", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var (
		w       *world
		operate string
	)

	BeforeEach(func(ctx SpecContext) {
		testsupport.ForbidNetwork()
		w = newWorld()
		_, operate = w.issue(ctx, apitoken.Token{Scope: apitoken.Operate})
	})

	create := func(ctx SpecContext, t *threshv1.Token, requestID string) (*threshv1.CreateTokenResponse, error) {
		sent, err := w.call(ctx, threshv1connect.OperatorServiceCreateTokenProcedure, "Bearer "+operate,
			&threshv1.CreateTokenRequest{Token: t, RequestId: requestID})
		if err != nil {
			return nil, err
		}
		Expect(sent).To(HaveLen(1))
		return sent[0].(*threshv1.CreateTokenResponse), nil
	}

	It("issues a token whose bearer works at its scope", func(ctx SpecContext) {
		res, err := create(ctx, &threshv1.Token{Description: "ci", Scope: threshv1.Scope_SCOPE_SUBMIT, PipelineSlugs: []string{"web"}}, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(res.GetBearer()).To(HavePrefix("thr_"))
		Expect(res.GetToken().GetScope()).To(Equal(threshv1.Scope_SCOPE_SUBMIT))
		Expect(res.GetToken().GetCreatedAt().AsTime()).To(Equal(w.now))
		_, err = w.call(ctx, threshv1connect.BuildServiceSubmitBuildProcedure, "Bearer "+res.GetBearer(), nil)
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented))
		_, err = w.call(ctx, threshv1connect.OperatorServiceCreateQueueProcedure, "Bearer "+res.GetBearer(), nil)
		Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied))
	})

	It("answers a repeated request_id from its receipt, which never holds the bearer", Label(testsupport.Req(27)), func(ctx SpecContext) {
		spec := &threshv1.Token{Description: "ci", Scope: threshv1.Scope_SCOPE_READ}
		first, err := create(ctx, spec, "req-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(first.GetBearer()).NotTo(BeEmpty())
		again, err := create(ctx, spec, "req-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(again.GetToken().GetTokenId()).To(Equal(first.GetToken().GetTokenId()))
		Expect(again.GetBearer()).To(BeEmpty())
		for _, r := range w.receipts.byID {
			Expect(string(r.Response)).NotTo(ContainSubstring(first.GetBearer()))
		}
		_, err = create(ctx, &threshv1.Token{Description: "other", Scope: threshv1.Scope_SCOPE_READ}, "req-1")
		reason, _ := rpcerror.Reason(err)
		Expect(reason).To(Equal("key_reused"))
	})

	DescribeTable("refuses a token it can't issue as invalid_argument",
		func(ctx SpecContext, t *threshv1.Token) {
			_, err := create(ctx, t, "")
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		},
		Entry("no scope", &threshv1.Token{Description: "d"}),
		Entry("an operate token restricted to a pipeline", &threshv1.Token{Description: "d", Scope: threshv1.Scope_SCOPE_OPERATE, PipelineSlugs: []string{"web"}}),
		Entry("an expiry in the past", &threshv1.Token{Description: "d", Scope: threshv1.Scope_SCOPE_READ, ExpiresAt: timestamppb.New(time.Unix(0, 0))}),
	)

	It("lists tokens newest first, a page at a time, leaving out revoked ones unless asked", func(ctx SpecContext) {
		for i := range 4 {
			_, err := create(ctx, &threshv1.Token{Description: fmt.Sprint(i), Scope: threshv1.Scope_SCOPE_READ}, "")
			Expect(err).NotTo(HaveOccurred())
		}
		_, err := w.call(ctx, threshv1connect.OperatorServiceRevokeTokenProcedure, "Bearer "+operate, &threshv1.RevokeTokenRequest{TokenId: "tok003"})
		Expect(err).NotTo(HaveOccurred())
		list := func(req *threshv1.ListTokensRequest) *threshv1.ListTokensResponse {
			sent, err := w.call(ctx, threshv1connect.OperatorServiceListTokensProcedure, "Bearer "+operate, req)
			Expect(err).NotTo(HaveOccurred())
			return sent[0].(*threshv1.ListTokensResponse)
		}
		ids := func(res *threshv1.ListTokensResponse) []string {
			var out []string
			for _, t := range res.GetTokens() {
				out = append(out, t.GetTokenId())
			}
			return out
		}
		page := list(&threshv1.ListTokensRequest{PageSize: 2})
		Expect(ids(page)).To(Equal([]string{"tok005", "tok004"}))
		page = list(&threshv1.ListTokensRequest{PageSize: 2, PageToken: page.GetNextPageToken()})
		Expect(ids(page)).To(Equal([]string{"tok002", "tok001"}))
		Expect(page.GetNextPageToken()).To(BeEmpty())
		Expect(ids(list(&threshv1.ListTokensRequest{IncludeRevoked: true}))).To(Equal([]string{"tok005", "tok004", "tok003", "tok002", "tok001"}))
		for _, t := range list(&threshv1.ListTokensRequest{IncludeRevoked: true}).GetTokens() {
			Expect(proto.Size(t)).To(BeNumerically(">", 0))
			Expect(t.ProtoReflect().Descriptor().Fields().ByName("bearer")).To(BeNil())
		}
		_, err = w.call(ctx, threshv1connect.OperatorServiceListTokensProcedure, "Bearer "+operate, &threshv1.ListTokensRequest{PageToken: "junk"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
	})

	It("revokes a token by ID, again harmlessly, and answers not_found for an unknown one", func(ctx SpecContext) {
		res, err := create(ctx, &threshv1.Token{Description: "d", Scope: threshv1.Scope_SCOPE_READ}, "")
		Expect(err).NotTo(HaveOccurred())
		id := res.GetToken().GetTokenId()
		revoke := func(id string) (*threshv1.RevokeTokenResponse, error) {
			sent, err := w.call(ctx, threshv1connect.OperatorServiceRevokeTokenProcedure, "Bearer "+operate, &threshv1.RevokeTokenRequest{TokenId: id})
			if err != nil {
				return nil, err
			}
			return sent[0].(*threshv1.RevokeTokenResponse), nil
		}
		first, err := revoke(id)
		Expect(err).NotTo(HaveOccurred())
		Expect(first.GetToken().GetRevokedAt()).NotTo(BeNil())
		w.now = w.now.Add(time.Minute)
		again, err := revoke(id)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.GetToken().GetRevokedAt().AsTime()).To(Equal(first.GetToken().GetRevokedAt().AsTime()))
		_, err = revoke("nope")
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		_, err = revoke("")
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
	})
})
