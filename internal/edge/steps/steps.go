// Package steps serves step.export, step.update, step.cancel and
// build.cancel (docs/specs/011-build-metadata-annotations-steps.md) over
// the use cases of internal/domain/step and internal/domain/cancel. What
// each operation takes and answers is docs/compatibility/decisions.md's
// Q-011-09 to Q-011-13.
package steps

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/edge"
)

// Canceler cancels a step's jobs or a build: cancel.Service.
type Canceler interface {
	CancelStep(ctx context.Context, buildID, stepID string, by build.Cancel) error
	CancelBuild(ctx context.Context, buildID string, by build.Cancel, rcpt build.Receipt[state.BuildState]) error
}

// Options configures the handlers.
type Options struct {
	Steps    *step.Service
	Canceler Canceler
	// Log receives failures; log.New("edge.steps") when nil.
	Log *log.Logger
}

// The messages the handlers answer with. A 422 carries the use case's
// reason after MsgInvalid, which names what it refused and ends in fixed
// text, never in a suffix the agent retries on.
const (
	MsgForbidden = "this credential can't reach that step or build"
	MsgBody      = "the request body isn't the JSON the agent sends"
	MsgInvalid   = "the step doesn't take that"
	MsgConflict  = "the step kept changing under this write"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgForbidden, MsgBody, MsgInvalid, MsgConflict, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the four operations on rt.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.steps")
	}
	kinds := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("step.export", http.MethodPost, "/steps/{step}/export", kinds, http.HandlerFunc(h.export))
	rt.Register("step.update", http.MethodPut, "/steps/{step}", kinds, http.HandlerFunc(h.update))
	rt.Register("step.cancel", http.MethodPost, "/steps/{step}/cancel", kinds, http.HandlerFunc(h.cancelStep))
	rt.Register("build.cancel", http.MethodPost, "/builds/{id}/cancel", kinds, http.HandlerFunc(h.cancelBuild))
}

// caller is the use cases' caller for the request's credential.
func caller(r *http.Request) step.Caller {
	p, _ := edge.PrincipalOf(r)
	if p.Kind == edge.JobAccessToken {
		return step.Caller{JobID: p.JobID}
	}
	return step.Caller{EnvID: p.EnvID}
}

// actor names who canceled, as the cancellation records it.
func actor(c step.Caller) string {
	if c.JobID != "" {
		return "job " + c.JobID
	}
	return "environment " + c.EnvID
}

// wireExport is the agent's StepExportRequest object.
type wireExport struct {
	Attribute string `json:"attribute"`
	BuildID   string `json:"build_id"`
	Format    string `json:"format"`
}

func (h *handler) export(w http.ResponseWriter, r *http.Request) {
	var in wireExport
	if !decode(w, r, &in) {
		return
	}
	out, err := h.o.Steps.Export(r.Context(), caller(r), step.Ref{IDOrKey: r.PathValue("step"), BuildID: in.BuildID}, in.Attribute, in.Format)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, struct {
		Output string `json:"output"`
	}{out})
}

// wireUpdate is the agent's StepUpdate object.
type wireUpdate struct {
	IdempotencyUUID string `json:"idempotency_uuid"`
	BuildID         string `json:"build_id"`
	Attribute       string `json:"attribute"`
	Value           string `json:"value"`
	Append          bool   `json:"append"`
}

func (h *handler) update(w http.ResponseWriter, r *http.Request) {
	var in wireUpdate
	if !decode(w, r, &in) {
		return
	}
	err := h.o.Steps.Update(r.Context(), caller(r), step.Ref{IDOrKey: r.PathValue("step"), BuildID: in.BuildID},
		step.Update{Attribute: in.Attribute, Value: in.Value, Append: in.Append, UUID: in.IdempotencyUUID})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, struct{}{})
}

// wireCancel is the agent's StepCancel object. force and
// force_grace_period are read and change nothing (Q-011-13).
type wireCancel struct {
	BuildID          string `json:"build_id"`
	Force            bool   `json:"force"`
	ForceGracePeriod int    `json:"force_grace_period"`
}

// wireUUID is the agent's StepCancelResponse and Build objects.
type wireUUID struct {
	UUID string `json:"uuid"`
}

func (h *handler) cancelStep(w http.ResponseWriter, r *http.Request) {
	var in wireCancel
	if !decode(w, r, &in) {
		return
	}
	c := caller(r)
	st, err := h.o.Steps.Resolve(r.Context(), c, step.Ref{IDOrKey: r.PathValue("step"), BuildID: in.BuildID})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if err := h.o.Canceler.CancelStep(r.Context(), st.BuildID, st.ID, build.Cancel{Reason: "canceled by step cancel", Actor: actor(c)}); err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, wireUUID{UUID: st.ID})
}

func (h *handler) cancelBuild(w http.ResponseWriter, r *http.Request) {
	c := caller(r)
	id := r.PathValue("id")
	if err := h.o.Steps.Reach(r.Context(), c, id); err != nil {
		h.fail(w, r, err)
		return
	}
	if err := h.o.Canceler.CancelBuild(r.Context(), id, build.Cancel{Reason: "canceled by build cancel", Actor: actor(c)}, nil); err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, wireUUID{UUID: id})
}

// decode reads the request body into v, answering 400 when it isn't JSON.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return false
	}
	return true
}

// fail answers a use case's error.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, step.ErrForbidden):
		// An unknown step or build answers as a denied one does, so no
		// answer reveals whether another build's identifier exists
		// (docs/security.md "Isolation").
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
	case errors.Is(err, step.ErrInvalid), errors.Is(err, step.ErrReused):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid+": "+reason(err))
	case errors.Is(err, step.ErrStale):
		edge.WriteError(w, http.StatusServiceUnavailable, MsgConflict)
	default:
		h.log.Error(r.Context(), "steps: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

// reason is err's message without the sentinel's own text.
func reason(err error) string {
	msg := err.Error()
	for _, s := range []error{step.ErrInvalid, step.ErrReused} {
		if rest, ok := strings.CutPrefix(msg, s.Error()+": "); ok {
			return rest
		}
		if msg == s.Error() {
			return strings.TrimPrefix(msg, "step: ")
		}
	}
	return msg
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
}
