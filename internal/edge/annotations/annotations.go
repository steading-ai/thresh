// Package annotations serves annotations.create and annotations.remove
// (docs/specs/011-build-metadata-annotations-steps.md) over the use cases
// of internal/domain/annotation.
package annotations

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Annotations *annotation.Service
	// Log receives failures; log.New("edge.annotations") when nil.
	Log *log.Logger
}

// The messages the handlers answer with
// (docs/compatibility/decisions.md, Q-011-06 to Q-011-08).
const (
	MsgForbidden = "this credential can't reach that job's annotations"
	MsgBody      = "the request body isn't the annotation JSON the agent sends"
	MsgInvalid   = "the annotation breaks a limit or names a value it doesn't take"
	MsgConflict  = "the annotation kept changing under this write"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgForbidden, MsgBody, MsgInvalid, MsgConflict, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the two operations on rt.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.annotations")
	}
	kinds := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("annotations.create", http.MethodPost, "/jobs/{id}/annotations", kinds, http.HandlerFunc(h.create))
	rt.Register("annotations.remove", http.MethodDelete, "/jobs/{id}/annotations/{context}", kinds, http.HandlerFunc(h.remove))
}

// caller is the use cases' caller for the request's credential.
func caller(r *http.Request) annotation.Caller {
	p, _ := edge.PrincipalOf(r)
	if p.Kind == edge.JobAccessToken {
		return annotation.Caller{JobID: p.JobID}
	}
	return annotation.Caller{EnvID: p.EnvID}
}

// wireAnnotation is the agent's Annotation object
// (docs/specs/011-build-metadata-annotations-steps.md "Annotation object").
type wireAnnotation struct {
	Body     string `json:"body"`
	Context  string `json:"context"`
	Style    string `json:"style"`
	Append   bool   `json:"append"`
	Priority int    `json:"priority"`
	Scope    string `json:"scope"`
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	var in wireAnnotation
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return
	}
	err := h.o.Annotations.Create(r.Context(), caller(r), r.PathValue("id"), annotation.Create{
		Body: in.Body, Context: in.Context, Style: annotation.Style(in.Style), Append: in.Append,
		Priority: in.Priority, Scope: annotation.Scope(in.Scope),
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// remove answers 204 whether or not the annotation existed
// (docs/compatibility/decisions.md, Q-011-08).
func (h *handler) remove(w http.ResponseWriter, r *http.Request) {
	scope := annotation.Scope(r.URL.Query().Get("scope"))
	if err := h.o.Annotations.Remove(r.Context(), caller(r), r.PathValue("id"), r.PathValue("context"), scope); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// fail answers a use case's error.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, annotation.ErrForbidden):
		// An unknown job answers as a denied one does, so no answer
		// reveals whether another build's job exists (docs/security.md
		// "Isolation").
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
	case errors.Is(err, annotation.ErrInvalid):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid)
	case errors.Is(err, annotation.ErrConflict):
		// The write didn't happen, so the agent's retry of a 5xx can't
		// apply it twice.
		edge.WriteError(w, http.StatusServiceUnavailable, MsgConflict)
	default:
		h.log.Error(r.Context(), "annotations: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}
