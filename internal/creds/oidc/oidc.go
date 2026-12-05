// Package oidc issues the OIDC tokens jobs request through oidc.token
// (docs/specs/012-secrets-oidc-repository-credentials.md), signed through
// the key port, and the discovery document and key set relying parties
// verify them with. The claims, audiences, lifetimes and refusals are
// docs/security.md "OIDC tokens" and docs/compatibility/decisions.md,
// Q-012-04 and Q-012-05.
package oidc

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/steading-ai/thresh/internal/creds/keys"
)

var (
	// ErrForbidden means the token's job isn't the job the request names.
	ErrForbidden = errors.New("oidc: not this credential's job")
	// ErrNotFound means there is no such job.
	ErrNotFound = errors.New("oidc: no such job")
)

// Refusal is a request the policy refuses, such as an audience the
// pipeline doesn't allow. Its message is the job's to read: it names only
// what the request sent and the policy's limits.
type Refusal struct {
	Message string
}

func (r *Refusal) Error() string { return "oidc: " + r.Message }

func refuse(format string, a ...any) error { return &Refusal{Message: fmt.Sprintf(format, a...)} }

// The lifetimes docs/security.md "OIDC tokens" sets.
const (
	// DefaultLifetime is a token's lifetime when the request asks for
	// none.
	DefaultLifetime = 5 * time.Minute
	// MaxLifetime is the longest lifetime a request may ask for.
	MaxLifetime = time.Hour
)

// AWSTagsClaim is the claim AWS reads session tags from
// (https://docs.aws.amazon.com/IAM/latest/UserGuide/id_session-tags.html).
const AWSTagsClaim = "https://aws.amazon.com/tags"

// AgentTagPrefix starts an optional claim naming one of the agent's tags.
const AgentTagPrefix = "agent_tag:"

// Standard are the claims every token carries, besides the registered
// ones; build_tag only when the build has a tag.
var Standard = []string{
	"organization_id", "organization_slug", "pipeline_id", "pipeline_slug",
	"build_id", "build_number", "build_branch", "build_tag", "build_commit", "build_source",
	"step_key", "job_id", "agent_id", "runner_environment",
}

// Optional are the claims a request may add, besides AgentTagPrefix ones.
var Optional = []string{"cluster_id", "cluster_name", "queue_id", "queue_key"}

// Subjects are the claims a request may make the subject: the immutable
// identifiers.
var Subjects = []string{"organization_id", "pipeline_id", "cluster_id", "queue_id", "build_id", "job_id", "agent_id"}

// valued are the claims a job may have no value for, which a token then
// leaves out.
var valued = []string{"agent_id", "cluster_id", "cluster_name", "queue_id", "queue_key"}

// registered are the JWT claims every token carries (RFC 7519 section 4.1).
var registered = []string{"iss", "sub", "aud", "exp", "nbf", "iat", "jti"}

// RunnerEnvironment is runner_environment: environments Thresh starts
// run the operator's own agent.
const RunnerEnvironment = "self-hosted"

// Job is what a token asserts about the job that requested it, all of it
// read from the job's records.
type Job struct {
	ID           string
	PipelineID   string
	PipelineSlug string
	BuildID      string
	BuildNumber  uint64
	BuildBranch  string
	// BuildTag is empty when the build has no tag.
	BuildTag    string
	BuildCommit string
	BuildSource string
	// StepKey is empty when the step has no key.
	StepKey     string
	AgentID     string
	ClusterID   string
	ClusterName string
	QueueID     string
	QueueKey    string
	// AgentTags are the agent's tags by name.
	AgentTags map[string]string
	// Audiences are the audiences the pipeline allows besides the default.
	Audiences []string
}

// Jobs reads the job a token is for: items.OIDC.
type Jobs interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
}

// Request is what a job asks for (docs/specs/012-secrets-oidc-repository-credentials.md
// "OIDC token request"); it selects claims, never their values.
type Request struct {
	Audience       string   `json:"audience"`
	Lifetime       int      `json:"lifetime"`
	Claims         []string `json:"claims"`
	AWSSessionTags []string `json:"aws_session_tags"`
	SubjectClaim   string   `json:"subject_claim"`
}

// Issuer issues tokens as Issuer URL for organization Org.
type Issuer struct {
	// URL is the issuer, iss: the deployment's origin, whose
	// /.well-known/openid-configuration relying parties read.
	URL string
	// Org is the organization's slug.
	Org        string
	Keys       keys.Keys
	SigningKey string
	Jobs       Jobs
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Issued is a token and its ID, jti, which is what may be logged of it.
type Issued struct {
	Token string
	ID    string
}

// CheckIssuer reports why issuer can't be a token's iss: it must be an
// absolute https URL with no port, query, fragment, credentials or
// trailing slash, as IAM requires of a provider URL
// (https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html).
// With insecure set it may be http and name a port, for a local stack
// whose relying parties share its network.
func CheckIssuer(issuer string, insecure bool) error {
	u, err := url.Parse(issuer)
	switch {
	case err != nil:
		return fmt.Errorf("oidc: issuer %q: %w", issuer, err)
	case u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.HasSuffix(u.Path, "/"):
		return fmt.Errorf("oidc: issuer %q must be an absolute URL with no credentials, query, fragment or trailing slash", issuer)
	case insecure && (u.Scheme == "http" || u.Scheme == "https"):
		return nil
	case u.Scheme != "https":
		return fmt.Errorf("oidc: issuer %q must be https", issuer)
	case u.Port() != "":
		return fmt.Errorf("oidc: issuer %q must name no port", issuer)
	}
	return nil
}

// DefaultAudience is the audience a token names when the request names
// none: the issuer's host and the organization's slug.
func (i *Issuer) DefaultAudience() string {
	host := i.URL
	if u, err := url.Parse(i.URL); err == nil && u.Host != "" {
		host = u.Host
	}
	return "https://" + host + "/" + i.Org
}

// OrganizationID is organization_id: the name-based UUID of the
// organization's slug, the same for every token of one organization.
func (i *Issuer) OrganizationID() string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("urn:thresh:organization:"+i.Org)).String()
}

// Token issues a token for job pathJobID to a credential of job
// callerJobID.
func (i *Issuer) Token(ctx context.Context, callerJobID, pathJobID string, req Request) (Issued, error) {
	if callerJobID != pathJobID {
		return Issued{}, ErrForbidden
	}
	j, err := i.Jobs.Job(ctx, pathJobID)
	if err != nil {
		return Issued{}, err
	}
	now := i.now()
	lifetime, err := lifetimeOf(req.Lifetime)
	if err != nil {
		return Issued{}, err
	}
	aud, err := i.audience(j, req.Audience)
	if err != nil {
		return Issued{}, err
	}
	available := i.claims(j)
	claims := map[string]any{}
	for _, name := range Standard {
		if v, ok := available[name]; ok {
			claims[name] = v
		}
	}
	add := func(name, why string) error {
		v, ok := available[name]
		if !ok && name == "build_tag" {
			// A build without a tag carries none.
			return nil
		}
		if !ok && slices.Contains(valued, name) {
			return refuse("%s %q has no value for this job", why, name)
		}
		if !ok {
			if strings.HasPrefix(name, AgentTagPrefix) {
				return refuse("%s %q: the job's agent has no tag %q", why, name, strings.TrimPrefix(name, AgentTagPrefix))
			}
			return refuse("%s %q is not a claim a token carries", why, name)
		}
		claims[name] = v
		return nil
	}
	for _, name := range req.Claims {
		if err := add(name, "claim"); err != nil {
			return Issued{}, err
		}
	}
	sub := subject(j, i.Org)
	if req.SubjectClaim != "" {
		if !slices.Contains(Subjects, req.SubjectClaim) {
			return Issued{}, refuse("subject claim %q is not one of %s", req.SubjectClaim, strings.Join(Subjects, ", "))
		}
		v, _ := available[req.SubjectClaim].(string)
		if v == "" {
			return Issued{}, refuse("subject claim %q has no value for this job", req.SubjectClaim)
		}
		claims[req.SubjectClaim] = v
		sub = v
	}
	if len(req.AWSSessionTags) > 0 {
		tags := map[string][]string{}
		for _, name := range req.AWSSessionTags {
			if err := add(name, "session tag"); err != nil {
				return Issued{}, err
			}
			tags[name] = []string{tagValue(claims[name])}
		}
		claims[AWSTagsClaim] = map[string]any{"principal_tags": tags}
	}
	jti := make([]byte, 16)
	if _, err := rand.Read(jti); err != nil {
		return Issued{}, fmt.Errorf("oidc: %w", err)
	}
	id := hex.EncodeToString(jti)
	claims["iss"], claims["sub"], claims["aud"] = i.URL, sub, aud
	claims["iat"], claims["nbf"], claims["exp"] = now.Unix(), now.Unix(), now.Add(lifetime).Unix()
	claims["jti"] = id
	token, err := i.sign(ctx, claims)
	if err != nil {
		return Issued{}, err
	}
	return Issued{Token: token, ID: id}, nil
}

func lifetimeOf(seconds int) (time.Duration, error) {
	switch {
	case seconds < 0:
		return 0, refuse("lifetime %d is negative", seconds)
	case seconds == 0:
		return DefaultLifetime, nil
	case seconds > int(MaxLifetime/time.Second):
		return 0, refuse("lifetime %d is over the maximum, %d seconds", seconds, int(MaxLifetime/time.Second))
	}
	return time.Duration(seconds) * time.Second, nil
}

func (i *Issuer) audience(j Job, asked string) (string, error) {
	def := i.DefaultAudience()
	if asked == "" || asked == def || slices.Contains(j.Audiences, asked) {
		if asked == "" {
			return def, nil
		}
		return asked, nil
	}
	return "", refuse("audience %q not allowed for pipeline %q", asked, j.PipelineSlug)
}

// claims are every claim j can carry, by name, with its value; a step
// with no key has a null step_key.
func (i *Issuer) claims(j Job) map[string]any {
	c := map[string]any{
		"organization_id": i.OrganizationID(), "organization_slug": i.Org,
		"pipeline_id": j.PipelineID, "pipeline_slug": j.PipelineSlug,
		"build_id": j.BuildID, "build_number": j.BuildNumber, "build_branch": j.BuildBranch,
		"build_commit": j.BuildCommit, "build_source": j.BuildSource,
		"step_key": nil, "job_id": j.ID, "runner_environment": RunnerEnvironment,
	}
	for name, v := range map[string]string{
		"agent_id": j.AgentID, "cluster_id": j.ClusterID, "cluster_name": j.ClusterName, "queue_id": j.QueueID, "queue_key": j.QueueKey,
	} {
		// A job without one carries none, rather than an empty value a
		// relying party could match.
		if v != "" {
			c[name] = v
		}
	}
	if j.BuildTag != "" {
		c["build_tag"] = j.BuildTag
	}
	if j.StepKey != "" {
		c["step_key"] = j.StepKey
	}
	for name, v := range j.AgentTags {
		c[AgentTagPrefix+name] = v
	}
	return c
}

// subject is the default sub: the organization, pipeline, ref, commit and
// step.
func subject(j Job, org string) string {
	ref := "refs/heads/" + j.BuildBranch
	if j.BuildTag != "" {
		ref = "refs/tags/" + j.BuildTag
	}
	return "organization:" + org + ":pipeline:" + j.PipelineSlug + ":ref:" + ref + ":commit:" + j.BuildCommit + ":step:" + j.StepKey
}

// tagValue is a claim's value as a session tag: numbers as decimal
// strings, null as the empty string.
func tagValue(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	case uint64:
		return strconv.FormatUint(v, 10)
	}
	return fmt.Sprint(v)
}

func (i *Issuer) sign(ctx context.Context, claims map[string]any) (string, error) {
	h, err := json.Marshal(map[string]string{"alg": "ES256", "typ": "JWT", "kid": i.SigningKey})
	if err != nil {
		return "", fmt.Errorf("oidc: %w", err)
	}
	c, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("oidc: %w", err)
	}
	input := segment(h) + "." + segment(c)
	sig, err := i.Keys.Sign(ctx, i.SigningKey, []byte(input))
	if err != nil {
		return "", fmt.Errorf("oidc: sign: %w", err)
	}
	return input + "." + segment(sig), nil
}

func segment(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func (i *Issuer) now() time.Time {
	if i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

// The paths relying parties read, below the issuer.
const (
	DiscoveryPath = "/.well-known/openid-configuration"
	JWKSPath      = "/.well-known/jwks"
)

// Discovery is the OpenID Provider Metadata
// (https://openid.net/specs/openid-connect-discovery-1_0.html#ProviderMetadata).
func (i *Issuer) Discovery() ([]byte, error) {
	claims := append(append(append([]string{}, registered...), Standard...), Optional...)
	claims = append(claims, AWSTagsClaim)
	return json.Marshal(map[string]any{
		"issuer":                                i.URL,
		"jwks_uri":                              strings.TrimSuffix(i.URL, "/") + JWKSPath,
		"response_types_supported":              []string{"id_token"},
		"subject_types_supported":               []string{"public"},
		"id_token_signing_alg_values_supported": []string{"ES256"},
		"scopes_supported":                      []string{"openid"},
		"claims_supported":                      claims,
	})
}

// JWKS is the key set: every key the port reports.
func (i *Issuer) JWKS(ctx context.Context) ([]byte, error) {
	ks, err := i.Keys.PublicKeys(ctx)
	if err != nil {
		return nil, fmt.Errorf("oidc: %w", err)
	}
	return keys.JWKS(ks)
}
