package e2e_test

import (
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/creds/oidc/oidctest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// fetch reads url and returns its body.
func fetch(ctx SpecContext, url string) []byte {
	GinkgoHelper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	Expect(err).NotTo(HaveOccurred())
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.StatusCode).To(Equal(http.StatusOK), "GET %s: %s", url, body)
	return body
}

var halves = regexp.MustCompile(`header=(\S+)\s+rest=(\S+)`)

var _ = Describe("OIDC tokens", Ordered, Label(testsupport.E2E, testsupport.Req(26), testsupport.Op("oidc.token")), func() {
	It("issues the agent a token a relying party verifies through discovery, and refuses an audience the pipeline doesn't allow", func(ctx SpecContext) {
		b := submit(ctx, "oidc.yml")
		Expect(b.Jobs).To(HaveLen(2))
		tokenLog := string(output(ctx, b.Jobs[0].ID))
		refusedLog := string(output(ctx, b.Jobs[1].ID))
		Expect(b.State).To(Equal("passed"), "the logs:\n%s\n%s", tokenLog, refusedLog)

		m := halves.FindStringSubmatch(tokenLog)
		Expect(m).NotTo(BeNil(), "the token step's log:\n%s", tokenLog)
		token := m[1] + "." + m[2]

		// The relying party reads discovery at the issuer. The stack's
		// issuer is the gateway's address on its own network, so the spec
		// reads it through the gateway's address here
		// (docs/local-limitations.md "OIDC").
		var discovery struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		Expect(json.Unmarshal(fetch(ctx, s.Endpoints.Gateway+oidc.DiscoveryPath), &discovery)).To(Succeed())
		Expect(discovery.JWKSURI).To(HavePrefix(discovery.Issuer))
		jwks := fetch(ctx, s.Endpoints.Gateway+strings.TrimPrefix(discovery.JWKSURI, discovery.Issuer))

		_, claims, err := oidctest.Verify(token, jwks)
		Expect(err).NotTo(HaveOccurred())
		Expect(claims["iss"]).To(Equal(discovery.Issuer))
		Expect(claims["aud"]).To(Equal("sts.amazonaws.com"))
		Expect(claims["job_id"]).To(Equal(b.Jobs[0].ID))
		Expect(claims["pipeline_slug"]).To(Equal("hello"))
		Expect(claims["cluster_id"]).NotTo(BeEmpty())
		exp, err := claims["exp"].(json.Number).Int64()
		Expect(err).NotTo(HaveOccurred())
		Expect(time.Unix(exp, 0)).To(BeTemporally(">", time.Now()))
		Expect(claims[oidc.AWSTagsClaim]).To(Equal(map[string]any{"principal_tags": map[string]any{
			"pipeline_id": []any{claims["pipeline_id"]},
		}}))

		Expect(refusedLog).To(ContainSubstring("exit=77"))
		Expect(refusedLog).To(ContainSubstring(`422 Unprocessable Entity: audience "https://not-allowed.example" not allowed for pipeline "hello"`))
	}, SpecTimeout(10*time.Minute))
})
