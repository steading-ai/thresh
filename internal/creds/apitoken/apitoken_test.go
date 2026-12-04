package apitoken_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Native API tokens", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var (
		store *apitokentest.Memory
		svc   *apitoken.Service
		now   time.Time
		n     int
	)

	BeforeEach(func() {
		store, now, n = &apitokentest.Memory{}, time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC), 0
		svc = &apitoken.Service{
			Store: store,
			NewID: func() string { n++; return fmt.Sprintf("t%03d", n) },
			Now:   func() time.Time { return now },
		}
	})

	issue := func(ctx context.Context, t apitoken.Token) (apitoken.Token, string) {
		GinkgoHelper()
		t.Description = "a spec"
		issued, bearer, err := svc.Issue(ctx, t, nil)
		Expect(err).NotTo(HaveOccurred())
		return issued, bearer
	}

	It("issues a thr_ token the agent redacts, which verifies as its scope and pipelines", Label(testsupport.Req(27)), func(ctx SpecContext) {
		t, bearer := issue(ctx, apitoken.Token{Scope: apitoken.Submit, Pipelines: []string{"b", "a", "b"}})
		Expect(bearer).To(HavePrefix(apitoken.Prefix))
		Expect(bearer).To(HaveLen(len(apitoken.Prefix) + 43))
		Expect(t.ID).To(Equal("t001"))
		Expect(t.CreatedAt).To(Equal(now))
		got, err := svc.Verify(ctx, bearer)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(t))
		Expect(got.Pipelines).To(Equal([]string{"a", "b"}))
		Expect(got.AllowsPipeline("a")).To(BeTrue())
		Expect(got.AllowsPipeline("c")).To(BeFalse())
	})

	It("orders the scopes, each implying those before it", func() {
		for _, c := range []struct {
			have, need apitoken.Scope
			ok         bool
		}{
			{apitoken.Read, apitoken.Read, true},
			{apitoken.Read, apitoken.Submit, false},
			{apitoken.Read, apitoken.Operate, false},
			{apitoken.Submit, apitoken.Read, true},
			{apitoken.Submit, apitoken.Submit, true},
			{apitoken.Submit, apitoken.Operate, false},
			{apitoken.Operate, apitoken.Read, true},
			{apitoken.Operate, apitoken.Submit, true},
			{apitoken.Operate, apitoken.Operate, true},
		} {
			Expect(apitoken.Token{Scope: c.have}.Allows(c.need)).To(Equal(c.ok), "%s needs %s", c.have, c.need)
		}
	})

	It("refuses a token that is malformed, unknown, expired or revoked, and another kind of credential", func(ctx SpecContext) {
		_, live := issue(ctx, apitoken.Token{Scope: apitoken.Read})
		_, expiring := issue(ctx, apitoken.Token{Scope: apitoken.Read, ExpiresAt: now.Add(time.Hour)})
		revokedToken, revoked := issue(ctx, apitoken.Token{Scope: apitoken.Operate})
		_, err := svc.Revoke(ctx, revokedToken.ID, nil)
		Expect(err).NotTo(HaveOccurred())
		now = now.Add(time.Hour)

		job, err := creds.Opaque(creds.PrefixJob)
		Expect(err).NotTo(HaveOccurred())
		for token, want := range map[string]error{
			"":                                apitoken.ErrMalformed,
			"thr_short":                       apitoken.ErrMalformed,
			job:                               apitoken.ErrMalformed,
			"bkaa_" + strings.Repeat("A", 43): apitoken.ErrMalformed,
			apitoken.Prefix + live[4:5] + "x": apitoken.ErrMalformed,
			apitoken.Prefix + strings.Repeat("Q", 43): apitoken.ErrUnknown,
			expiring: apitoken.ErrExpired,
			revoked:  apitoken.ErrRevoked,
		} {
			_, err := svc.Verify(ctx, token)
			Expect(err).To(MatchError(want), "token %q", token)
		}
		_, err = svc.Verify(ctx, live)
		Expect(err).NotTo(HaveOccurred())
	})

	It("applies a revocation to the very next verification", func(ctx SpecContext) {
		t, bearer := issue(ctx, apitoken.Token{Scope: apitoken.Read})
		_, err := svc.Verify(ctx, bearer)
		Expect(err).NotTo(HaveOccurred())
		revoked, err := svc.Revoke(ctx, t.ID, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(revoked.RevokedAt).To(Equal(now))
		_, err = svc.Verify(ctx, bearer)
		Expect(err).To(MatchError(apitoken.ErrRevoked))
	})

	It("answers a repeated revocation with the first, committing only its receipt", func(ctx SpecContext) {
		t, _ := issue(ctx, apitoken.Token{Scope: apitoken.Read})
		first, err := svc.Revoke(ctx, t.ID, nil)
		Expect(err).NotTo(HaveOccurred())
		now = now.Add(time.Minute)
		receipt := func(t apitoken.Token) (idempotency.Write, error) { return "receipt for " + t.RevokedAt.String(), nil }
		again, err := svc.Revoke(ctx, t.ID, receipt)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.RevokedAt).To(Equal(first.RevokedAt))
		Expect(store.Receipts).To(Equal([]idempotency.Write{"receipt for " + first.RevokedAt.String()}))
		_, err = svc.Revoke(ctx, "nope", nil)
		Expect(err).To(MatchError(apitoken.ErrNotFound))
	})

	DescribeTable("refuses to issue a token it can't describe",
		func(ctx SpecContext, t apitoken.Token, reason string) {
			_, _, err := svc.Issue(ctx, t, nil)
			Expect(err).To(MatchError(apitoken.ErrInvalid))
			Expect(err).To(MatchError(ContainSubstring(reason)))
		},
		Entry("no scope", apitoken.Token{Description: "d"}, "needs scope"),
		Entry("no description", apitoken.Token{Scope: apitoken.Read}, "description"),
		Entry("an operate token restricted to pipelines", apitoken.Token{Description: "d", Scope: apitoken.Operate, Pipelines: []string{"p"}}, "operate token"),
		Entry("an expiry already past", apitoken.Token{Description: "d", Scope: apitoken.Read, ExpiresAt: time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)}, "expiry"),
		Entry("an empty pipeline slug", apitoken.Token{Description: "d", Scope: apitoken.Read, Pipelines: []string{""}}, "slug is empty"),
	)

	It("commits the issue's receipt with the token, made from the issued token", func(ctx SpecContext) {
		var seen apitoken.Token
		t, _, err := svc.Issue(ctx, apitoken.Token{Description: "d", Scope: apitoken.Read}, func(t apitoken.Token) (idempotency.Write, error) {
			seen = t
			return "receipt", nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(seen).To(Equal(t))
		Expect(store.Receipts).To(Equal([]idempotency.Write{"receipt"}))
	})

	It("parses scope names", func() {
		for _, s := range []apitoken.Scope{apitoken.Read, apitoken.Submit, apitoken.Operate} {
			Expect(apitoken.ParseScope(s.String())).To(Equal(s))
		}
		_, err := apitoken.ParseScope("admin")
		Expect(err).To(MatchError(apitoken.ErrInvalid))
	})
})
