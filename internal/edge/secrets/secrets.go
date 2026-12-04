// Package secrets serves secrets.get
// (docs/specs/012-secrets-oidc-repository-credentials.md) over the use
// cases of internal/domain/secret.
package secrets

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handler.
type Options struct {
	Secrets *secret.Service
	// Log receives failures; log.New("edge.secrets") when nil.
	Log *log.Logger
}

// The messages the handler answers with. MsgUnavailable is the one every
// refusal shares (docs/compatibility/decisions.md, Q-012-02).
const (
	MsgUnavailable = "Secret not found or access denied"
	MsgInternal    = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgUnavailable, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers secrets.get on rt, for job tokens.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.secrets")
	}
	rt.Register("secrets.get", http.MethodGet, "/jobs/{id}/secrets", []edge.CredKind{edge.JobAccessToken}, http.HandlerFunc(h.get))
}

// response is the Secret response
// (docs/specs/012-secrets-oidc-repository-credentials.md "Secret
// response").
type response struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	UUID  string `json:"uuid"`
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	s, err := h.o.Secrets.ForJob(r.Context(), p.JobID, r.PathValue("id"), r.URL.Query().Get("key"))
	switch {
	case errors.Is(err, secret.ErrUnavailable):
		edge.WriteError(w, http.StatusNotFound, MsgUnavailable)
		return
	case err != nil:
		// The error names parameters, never values.
		h.log.Error(r.Context(), "secrets: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(response{Key: s.Key, Value: s.Value, UUID: s.UUID})
}
