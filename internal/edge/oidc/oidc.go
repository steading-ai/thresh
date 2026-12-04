// Package oidc serves oidc.token
// (docs/specs/012-secrets-oidc-repository-credentials.md) and the
// discovery document and key set relying parties verify its tokens with,
// over internal/creds/oidc.
package oidc

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Issuer *oidc.Issuer
	// Log receives each token's ID and failures; log.New("edge.oidc") when
	// nil.
	Log *log.Logger
}

// The messages the handlers answer with besides a refusal's own
// (docs/compatibility/decisions.md, Q-012-05).
const (
	MsgForbidden = "a job token requests tokens for its own job only"
	MsgNotFound  = "no such job"
	MsgBody      = "the request body isn't the OIDC token request JSON the agent sends"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgForbidden, MsgNotFound, MsgBody, MsgInternal}

// maxAge is how long a relying party may cache the discovery document and
// the key set, in seconds: short enough that a rotation's new key is
// fetched well before the old one is removed (docs/security.md "Keys").
const maxAge = "300"

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers oidc.token on rt, for job tokens, and the discovery
// document and key set, for anyone.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.oidc")
	}
	rt.Register("oidc.token", http.MethodPost, "/jobs/{id}/oidc/tokens", []edge.CredKind{edge.JobAccessToken}, http.HandlerFunc(h.token))
	rt.RegisterPublic("oidc.discovery", http.MethodGet, oidc.DiscoveryPath, http.HandlerFunc(h.discovery))
	rt.RegisterPublic("oidc.jwks", http.MethodGet, oidc.JWKSPath, http.HandlerFunc(h.jwks))
}

func (h *handler) token(w http.ResponseWriter, r *http.Request) {
	var req oidc.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return
	}
	p, _ := edge.PrincipalOf(r)
	issued, err := h.o.Issuer.Token(r.Context(), p.JobID, r.PathValue("id"), req)
	var refusal *oidc.Refusal
	switch {
	case errors.Is(err, oidc.ErrForbidden):
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
		return
	case errors.Is(err, oidc.ErrNotFound):
		edge.WriteError(w, http.StatusNotFound, MsgNotFound)
		return
	case errors.As(err, &refusal):
		edge.WriteError(w, http.StatusUnprocessableEntity, refusal.Message)
		return
	case err != nil:
		h.log.Error(r.Context(), "oidc: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
		return
	}
	// The token's ID, never the token (R27).
	h.log.Info(r.Context(), "oidc: token issued", "job_id", p.JobID, "jti", issued.ID)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(struct {
		Token string `json:"token"`
	}{issued.Token})
}

func (h *handler) discovery(w http.ResponseWriter, r *http.Request) {
	body, err := h.o.Issuer.Discovery()
	h.document(w, r, body, err)
}

func (h *handler) jwks(w http.ResponseWriter, r *http.Request) {
	body, err := h.o.Issuer.JWKS(r.Context())
	h.document(w, r, body, err)
}

func (h *handler) document(w http.ResponseWriter, r *http.Request, body []byte, err error) {
	if err != nil {
		h.log.Error(r.Context(), "oidc: document failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age="+maxAge)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
