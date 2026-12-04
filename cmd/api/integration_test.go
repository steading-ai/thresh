package main

import (
	"context"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("The native API through the gateway", Ordered, Label(testsupport.Integration, testsupport.Req(31), testsupport.Req(34)), func() {
	var (
		operate  string
		operator threshv1connect.OperatorServiceClient
		builds   threshv1connect.BuildServiceClient
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "api")
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		table, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		_, operate, err = tokens.Issue(ctx, apitoken.Token{Description: "the bootstrap token", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		client := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, e.Gateway))
		operator = threshv1connect.NewOperatorServiceClient(client)
		builds = threshv1connect.NewBuildServiceClient(client)
	})

	as := func(ctx context.Context, bearer string) context.Context {
		ctx, info := connect.NewClientContext(ctx)
		if bearer != "" {
			info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		}
		return ctx
	}

	It("admits the bootstrap operator token to operate procedures, such as creating a queue", func(ctx SpecContext) {
		_, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented), "admitted, to a procedure without a handler yet: %v", err)
		_, err = operator.ListTokens(as(ctx, operate), &threshv1.ListTokensRequest{})
		Expect(err).NotTo(HaveOccurred())
	})

	It("issues a read token that reads, can't submit, and stops working once revoked", func(ctx SpecContext) {
		res, err := operator.CreateToken(as(ctx, operate), &threshv1.CreateTokenRequest{
			Token: &threshv1.Token{Description: "a reader", Scope: threshv1.Scope_SCOPE_READ}, RequestId: ids.ULID(time.Now()),
		})
		Expect(err).NotTo(HaveOccurred())
		read := res.GetBearer()
		Expect(read).To(HavePrefix(apitoken.Prefix))

		_, err = builds.GetBuild(as(ctx, read), &threshv1.GetBuildRequest{BuildId: "b"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented), "%v", err)
		_, err = builds.SubmitBuild(as(ctx, read), &threshv1.SubmitBuildRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied), "%v", err)
		Expect(err.Error()).To(ContainSubstring(`needs scope "submit"`))

		_, err = operator.RevokeToken(as(ctx, operate), &threshv1.RevokeTokenRequest{TokenId: res.GetToken().GetTokenId()})
		Expect(err).NotTo(HaveOccurred())
		_, err = builds.GetBuild(as(ctx, read), &threshv1.GetBuildRequest{BuildId: "b"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated), "the very next request: %v", err)
	})

	It("refuses a call with no token, and a job token, as unauthenticated", Label(testsupport.Req(24)), func(ctx SpecContext) {
		job, err := creds.Opaque(creds.PrefixJob)
		Expect(err).NotTo(HaveOccurred())
		for _, bearer := range []string{"", job} {
			_, err := builds.GetBuild(as(ctx, bearer), &threshv1.GetBuildRequest{BuildId: "b"})
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated), "%q: %v", bearer, err)
		}
	})
})
