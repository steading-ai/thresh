package oidc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gstruct"

	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/creds/oidc/oidctest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// jobs is an in-memory oidc.Jobs.
type jobs map[string]oidc.Job

func (j jobs) Job(_ context.Context, id string) (oidc.Job, error) {
	if job, ok := j[id]; ok {
		return job, nil
	}
	return oidc.Job{}, fmt.Errorf("job %s: %w", id, oidc.ErrNotFound)
}

var appJob = oidc.Job{
	ID: "job-1", PipelineID: "pl-1", PipelineSlug: "app",
	BuildID: "b-1", BuildNumber: 7, BuildBranch: "main", BuildCommit: "abc123", BuildSource: "api",
	StepKey: "deploy", AgentID: "ag-1", ClusterID: "cl-1", ClusterName: "default", QueueID: "q-1", QueueKey: "linux",
	AgentTags: map[string]string{"queue": "linux", "os": "linux"},
	Audiences: []string{"sts.amazonaws.com"},
}

func num(v any) int64 {
	GinkgoHelper()
	n, ok := v.(json.Number)
	Expect(ok).To(BeTrue(), "%v (%T) isn't a number", v, v)
	i, err := n.Int64()
	Expect(err).NotTo(HaveOccurred())
	return i
}

var _ = Describe("OIDC tokens", Label(testsupport.Unit, testsupport.Req(26), testsupport.Op("oidc.token")), func() {
	var (
		ctx    context.Context
		local  *keys.Local
		issuer *oidc.Issuer
		now    time.Time
		path   string
	)

	BeforeEach(func() {
		ctx = context.Background()
		path = filepath.Join(GinkgoT().TempDir(), "signing.pem")
		var err error
		local, err = keys.OpenLocal(path)
		Expect(err).NotTo(HaveOccurred())
		now = time.Unix(1_800_000_000, 0)
		issuer = &oidc.Issuer{
			URL: "https://ci.example.com", Org: "acme", Keys: local, SigningKey: local.ID(),
			Jobs: jobs{appJob.ID: appJob, "bare": {ID: "bare", PipelineSlug: "app", BuildBranch: "v1", BuildTag: "v1.0.0", BuildCommit: "def456"}},
			Now:  func() time.Time { return now },
		}
	})

	// issue requests a token for job id with its own token and verifies
	// it against the issuer's key set.
	issue := func(id string, req oidc.Request) (map[string]any, map[string]any) {
		GinkgoHelper()
		got, err := issuer.Token(ctx, id, id, req)
		Expect(err).NotTo(HaveOccurred())
		jwks, err := issuer.JWKS(ctx)
		Expect(err).NotTo(HaveOccurred())
		header, claims, err := oidctest.Verify(got.Token, jwks)
		Expect(err).NotTo(HaveOccurred())
		Expect(claims["jti"]).To(Equal(got.ID))
		return header, claims
	}
	refusal := func(req oidc.Request) string {
		GinkgoHelper()
		_, err := issuer.Token(ctx, appJob.ID, appJob.ID, req)
		var r *oidc.Refusal
		Expect(err).To(BeAssignableToTypeOf(r), "%v", err)
		return err.(*oidc.Refusal).Message
	}

	It("signs a token that verifies with the published key, carrying the job's claims, the default audience and the compound subject", func() {
		header, claims := issue(appJob.ID, oidc.Request{})
		Expect(header).To(Equal(map[string]any{"alg": "ES256", "typ": "JWT", "kid": local.ID()}))
		Expect(claims).To(gstruct.MatchAllKeys(gstruct.Keys{
			"iss": Equal("https://ci.example.com"), "aud": Equal("https://ci.example.com/acme"),
			"sub": Equal("organization:acme:pipeline:app:ref:refs/heads/main:commit:abc123:step:deploy"),
			"iat": Equal(json.Number("1800000000")), "nbf": Equal(json.Number("1800000000")), "exp": Equal(json.Number("1800000300")),
			"jti": HaveLen(32), "organization_id": Equal(issuer.OrganizationID()), "organization_slug": Equal("acme"),
			"pipeline_id": Equal("pl-1"), "pipeline_slug": Equal("app"), "build_id": Equal("b-1"), "build_number": Equal(json.Number("7")),
			"build_branch": Equal("main"), "build_commit": Equal("abc123"), "build_source": Equal("api"),
			"step_key": Equal("deploy"), "job_id": Equal("job-1"), "agent_id": Equal("ag-1"), "runner_environment": Equal("self-hosted"),
		}))
		Expect(issuer.OrganizationID()).To(MatchRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`))
	})

	It("names a tag's ref in the subject, carries build_tag, and a null step_key for a step with no key", func() {
		_, claims := issue("bare", oidc.Request{})
		Expect(claims["sub"]).To(Equal("organization:acme:pipeline:app:ref:refs/tags/v1.0.0:commit:def456:step:"))
		Expect(claims).To(HaveKeyWithValue("build_tag", "v1.0.0"))
		Expect(claims).To(HaveKeyWithValue("step_key", BeNil()))
	})

	It("adds the optional claims asked for, the subject claim, and AWS session tags as strings", func() {
		_, claims := issue(appJob.ID, oidc.Request{
			Audience: "sts.amazonaws.com", Claims: []string{"cluster_id", "queue_key", "agent_tag:os", "pipeline_id"},
			AWSSessionTags: []string{"pipeline_id", "build_number", "cluster_name", "build_tag"}, SubjectClaim: "queue_id",
		})
		Expect(claims["aud"]).To(Equal("sts.amazonaws.com"))
		Expect(claims["sub"]).To(Equal("q-1"))
		Expect(claims).To(HaveKeyWithValue("queue_id", "q-1"))
		Expect(claims).To(HaveKeyWithValue("cluster_id", "cl-1"))
		Expect(claims).To(HaveKeyWithValue("queue_key", "linux"))
		Expect(claims).To(HaveKeyWithValue("agent_tag:os", "linux"))
		Expect(claims).To(HaveKeyWithValue("cluster_name", "default"))
		Expect(claims).NotTo(HaveKey("build_tag"))
		Expect(claims[oidc.AWSTagsClaim]).To(Equal(map[string]any{"principal_tags": map[string]any{
			"pipeline_id": []any{"pl-1"}, "build_number": []any{"7"}, "cluster_name": []any{"default"}, "build_tag": []any{""},
		}}))
	})

	It("gives a lifetime of 0 the default and takes one up to the maximum", func() {
		_, claims := issue(appJob.ID, oidc.Request{Lifetime: 0})
		Expect(num(claims["exp"]) - num(claims["iat"])).To(Equal(int64(oidc.DefaultLifetime / time.Second)))
		_, claims = issue(appJob.ID, oidc.Request{Lifetime: int(oidc.MaxLifetime / time.Second)})
		Expect(num(claims["exp"]) - num(claims["iat"])).To(Equal(int64(oidc.MaxLifetime / time.Second)))
	})

	DescribeTable("refuses, with a message, a request the policy doesn't allow",
		func(req oidc.Request, message string) {
			Expect(refusal(req)).To(Equal(message))
		},
		Entry("an audience the pipeline doesn't allow", oidc.Request{Audience: "https://evil.example"}, `audience "https://evil.example" not allowed for pipeline "app"`),
		Entry("a lifetime over the maximum", oidc.Request{Lifetime: 3601}, "lifetime 3601 is over the maximum, 3600 seconds"),
		Entry("a lifetime whose nanoseconds overflow", oidc.Request{Lifetime: 18446744074}, "lifetime 18446744074 is over the maximum, 3600 seconds"),
		Entry("a negative lifetime", oidc.Request{Lifetime: -1}, "lifetime -1 is negative"),
		Entry("an unknown claim", oidc.Request{Claims: []string{"email"}}, `claim "email" is not a claim a token carries`),
		Entry("a blank claim", oidc.Request{Claims: []string{""}}, `claim "" is not a claim a token carries`),
		Entry("a tag the agent doesn't have", oidc.Request{Claims: []string{"agent_tag:gpu"}}, `claim "agent_tag:gpu": the job's agent has no tag "gpu"`),
		Entry("an unknown session tag", oidc.Request{AWSSessionTags: []string{"email"}}, `session tag "email" is not a claim a token carries`),
		Entry("a subject claim that isn't an immutable identifier", oidc.Request{SubjectClaim: "pipeline_slug"},
			`subject claim "pipeline_slug" is not one of organization_id, pipeline_id, cluster_id, queue_id, build_id, job_id, agent_id`),
	)

	It("refuses a subject claim, claim or session tag the job has no value for, and leaves agent_id out when it has none", func() {
		_, err := issuer.Token(ctx, "bare", "bare", oidc.Request{SubjectClaim: "cluster_id"})
		Expect(err).To(MatchError(`oidc: subject claim "cluster_id" has no value for this job`))
		_, err = issuer.Token(ctx, "bare", "bare", oidc.Request{Claims: []string{"queue_key"}})
		Expect(err).To(MatchError(`oidc: claim "queue_key" has no value for this job`))
		_, err = issuer.Token(ctx, "bare", "bare", oidc.Request{AWSSessionTags: []string{"agent_id"}})
		Expect(err).To(MatchError(`oidc: session tag "agent_id" has no value for this job`))
		_, claims := issue("bare", oidc.Request{})
		Expect(claims).NotTo(HaveKey("agent_id"))
	})

	DescribeTable("checks the issuer as IAM requires a provider URL",
		func(issuer string, insecure bool, problem string) {
			err := oidc.CheckIssuer(issuer, insecure)
			if problem == "" {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(err).To(MatchError(ContainSubstring(problem)))
		},
		Entry("an https origin", "https://ci.example.com", false, ""),
		Entry("an https URL with a path", "https://ci.example.com/oidc", false, ""),
		Entry("http", "http://ci.example.com", false, "must be https"),
		Entry("a port", "https://ci.example.com:8443", false, "no port"),
		Entry("a query", "https://ci.example.com?a=b", false, "no credentials, query"),
		Entry("a trailing slash", "https://ci.example.com/", false, "trailing slash"),
		Entry("credentials", "https://u:p@ci.example.com", false, "no credentials"),
		Entry("a relative URL", "ci.example.com", false, "absolute URL"),
		Entry("a local stack's http issuer, allowed", "http://shim-gateway:8080", true, ""),
		Entry("a local stack's issuer with a query", "http://shim-gateway:8080?x", true, "query"),
	)

	It("issues a new token to each repeat of one request", func() {
		a, err := issuer.Token(ctx, appJob.ID, appJob.ID, oidc.Request{})
		Expect(err).NotTo(HaveOccurred())
		b, err := issuer.Token(ctx, appJob.ID, appJob.ID, oidc.Request{})
		Expect(err).NotTo(HaveOccurred())
		Expect(a.ID).NotTo(Equal(b.ID))
		Expect(a.Token).NotTo(Equal(b.Token))
	})

	It("refuses another job's token, and an unknown job", Label(testsupport.Req(25)), func() {
		_, err := issuer.Token(ctx, "bare", appJob.ID, oidc.Request{})
		Expect(err).To(MatchError(oidc.ErrForbidden))
		_, err = issuer.Token(ctx, "gone", "gone", oidc.Request{})
		Expect(err).To(MatchError(oidc.ErrNotFound))
	})

	It("describes the issuer, its key set and its algorithm in the discovery document", func() {
		body, err := issuer.Discovery()
		Expect(err).NotTo(HaveOccurred())
		var d map[string]any
		Expect(json.Unmarshal(body, &d)).To(Succeed())
		Expect(d).To(HaveKeyWithValue("issuer", "https://ci.example.com"))
		Expect(d).To(HaveKeyWithValue("jwks_uri", "https://ci.example.com/.well-known/jwks"))
		Expect(d).To(HaveKeyWithValue("id_token_signing_alg_values_supported", []any{"ES256"}))
		Expect(d).To(HaveKeyWithValue("response_types_supported", []any{"id_token"}))
		Expect(d).To(HaveKeyWithValue("subject_types_supported", []any{"public"}))
		Expect(d["claims_supported"]).To(ContainElements("aud", "iat", "iss", "sub", "job_id", "cluster_id", oidc.AWSTagsClaim))
	})

	It("publishes both keys after a rotation, and a token the old key signed still verifies", func() {
		old, err := issuer.Token(ctx, appJob.ID, appJob.ID, oidc.Request{})
		Expect(err).NotTo(HaveOccurred())
		rotated, err := keys.RotateLocal(path)
		Expect(err).NotTo(HaveOccurred())
		Expect(rotated.ID()).NotTo(Equal(local.ID()))
		reopened, err := keys.OpenLocal(path)
		Expect(err).NotTo(HaveOccurred())
		Expect(reopened.ID()).To(Equal(rotated.ID()))
		issuer.Keys, issuer.SigningKey = reopened, reopened.ID()

		jwks, err := issuer.JWKS(ctx)
		Expect(err).NotTo(HaveOccurred())
		var set struct {
			Keys []struct{ Kid string } `json:"keys"`
		}
		Expect(json.Unmarshal(jwks, &set)).To(Succeed())
		Expect(set.Keys).To(ConsistOf(HaveField("Kid", local.ID()), HaveField("Kid", rotated.ID())))

		header, _, err := oidctest.Verify(old.Token, jwks)
		Expect(err).NotTo(HaveOccurred())
		Expect(header["kid"]).To(Equal(local.ID()))
		fresh, _ := issue(appJob.ID, oidc.Request{})
		Expect(fresh["kid"]).To(Equal(rotated.ID()))
	})

	It("rejects a token whose signature another key made", func() {
		got, err := issuer.Token(ctx, appJob.ID, appJob.ID, oidc.Request{})
		Expect(err).NotTo(HaveOccurred())
		other, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "other.pem"))
		Expect(err).NotTo(HaveOccurred())
		pub, err := other.PublicKeys(ctx)
		Expect(err).NotTo(HaveOccurred())
		pub[0].ID = local.ID()
		jwks, err := keys.JWKS(pub)
		Expect(err).NotTo(HaveOccurred())
		_, _, err = oidctest.Verify(got.Token, jwks)
		Expect(err).To(MatchError(ContainSubstring("doesn't verify")))
	})
})
