package edge

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/steading-ai/thresh/internal/creds"
)

// CredKind is a credential kind of the protocol's credential matrix
// (docs/specs/002-authentication-and-credentials.md, CONVENTIONS.md).
type CredKind string

// The credential kinds the agent presents to the edge.
const (
	// RegistrationToken is, for Thresh, an environment's acquisition
	// token (docs/security.md "Acquisition token").
	RegistrationToken CredKind = "registration-token"
	AgentAccessToken  CredKind = "agent-access-token"
	JobAccessToken    CredKind = "job-access-token"
)

// Principal is who a request's credential resolves to.
type Principal struct {
	Kind  CredKind
	EnvID string
	// JobID is the job of a registration or job access token.
	JobID string
	// FinishOnly marks a job token whose job has an outcome; the router
	// admits it to job.finish alone.
	FinishOnly bool
}

// OtherJob reports whether p is a job token of a job other than jobID,
// which every job-path handler denies with 403 (docs/security.md
// "Isolation").
func (p Principal) OtherJob(jobID string) bool {
	return p.Kind == JobAccessToken && p.JobID != jobID
}

type principalKey struct{}

// PrincipalOf returns the principal the router resolved for r.
func PrincipalOf(r *http.Request) (Principal, bool) {
	p, ok := r.Context().Value(principalKey{}).(Principal)
	return p, ok
}

func withPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// Credentials verifies the tokens the edge is presented with:
// creds.Service.
type Credentials interface {
	VerifyAcquisition(ctx context.Context, token string) (creds.AcquisitionClaims, error)
	VerifyAgent(ctx context.Context, token string) (creds.Record, error)
	ResolveJob(ctx context.Context, token string) (creds.Record, bool, error)
}

// OpFinish is job.finish, the one operation a finish-only job token
// reaches.
const OpFinish OperationID = "job.finish"

// bearer returns the credential of an `Authorization: Token <credential>`
// header, the agent's scheme, or `Bearer <credential>`.
func bearer(r *http.Request) (string, bool) {
	scheme, credential, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || credential == "" || strings.ContainsAny(credential, " \t") {
		return "", false
	}
	if !strings.EqualFold(scheme, "Token") && !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return credential, true
}

// kindOf classifies a credential by its prefix.
func kindOf(credential string) (CredKind, bool) {
	switch {
	case strings.HasPrefix(credential, creds.PrefixAcquisition):
		return RegistrationToken, true
	case strings.HasPrefix(credential, creds.PrefixAgent):
		return AgentAccessToken, true
	case strings.HasPrefix(credential, creds.PrefixJob):
		return JobAccessToken, true
	}
	return "", false
}

// authenticate resolves r's credential for a route of op accepting kinds,
// following docs/security.md "Ingress authentication": the header, the
// prefix against the route's kinds, then the credential's record.
func (rt *Router) authenticate(r *http.Request, op OperationID, kinds []CredKind) (Principal, *Error) {
	credential, ok := bearer(r)
	if !ok {
		return Principal{}, &Error{Status: http.StatusUnauthorized, Message: MsgNoCredential}
	}
	kind, ok := kindOf(credential)
	if !ok || !accepts(kinds, kind) {
		return Principal{}, &Error{Status: http.StatusUnauthorized, Message: MsgWrongCredential}
	}
	ctx := r.Context()
	var p Principal
	var err error
	switch kind {
	case RegistrationToken:
		var c creds.AcquisitionClaims
		c, err = rt.creds.VerifyAcquisition(ctx, credential)
		p = Principal{Kind: kind, EnvID: c.Env, JobID: c.Job}
	case AgentAccessToken:
		var rec creds.Record
		rec, err = rt.creds.VerifyAgent(ctx, credential)
		p = Principal{Kind: kind, EnvID: rec.EnvID}
	case JobAccessToken:
		var rec creds.Record
		var finishOnly bool
		rec, finishOnly, err = rt.creds.ResolveJob(ctx, credential)
		p = Principal{Kind: kind, EnvID: rec.EnvID, JobID: rec.JobID, FinishOnly: finishOnly}
	}
	if err != nil {
		if refused(err) {
			return Principal{}, &Error{Status: http.StatusUnauthorized, Message: MsgInvalidCredential}
		}
		rt.log.Error(ctx, "verifying a credential", "op", string(op), "kind", string(kind), "error", err.Error())
		return Principal{}, &Error{Status: http.StatusInternalServerError, Message: MsgInternal}
	}
	if p.FinishOnly && op != OpFinish {
		return Principal{}, &Error{Status: http.StatusUnauthorized, Message: MsgInvalidCredential}
	}
	return p, nil
}

func accepts(kinds []CredKind, kind CredKind) bool {
	for _, k := range kinds {
		if k == kind {
			return true
		}
	}
	return false
}

// refused reports a credential creds refused, as opposed to a failure to
// check it.
func refused(err error) bool {
	for _, e := range []error{
		creds.ErrTokenMalformed, creds.ErrTokenSignature, creds.ErrTokenExpired, creds.ErrTokenUnknown,
		creds.ErrTokenRevoked, creds.ErrTokenUsed, creds.ErrWrongJob,
	} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}
