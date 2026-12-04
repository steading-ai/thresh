// Package metadata serves metadata.set, metadata.set_batch, metadata.get,
// metadata.exists and metadata.keys
// (docs/specs/011-build-metadata-annotations-steps.md) over the use cases
// of internal/domain/metadata.
package metadata

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	MetaData *metadata.Service
	// Log receives failures; log.New("edge.metadata") when nil.
	Log *log.Logger
}

// The messages the handlers answer with
// (docs/compatibility/decisions.md, Q-011-01 to Q-011-03).
const (
	MsgForbidden = "this credential can't reach that job or build"
	MsgBody      = "the request body isn't the meta-data JSON the agent sends"
	MsgInvalid   = "the meta-data breaks a limit"
	MsgNotFound  = "no meta-data has that key"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgForbidden, MsgBody, MsgInvalid, MsgNotFound, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the five operations on rt: the writes on job paths,
// as the agent sends them, and the reads on job and build paths alike.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.metadata")
	}
	kinds := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("metadata.set", http.MethodPost, "/jobs/{id}/data/set", kinds, http.HandlerFunc(h.set))
	rt.Register("metadata.set_batch", http.MethodPost, "/jobs/{id}/data/set-batch", kinds, http.HandlerFunc(h.setBatch))
	for _, build := range []bool{false, true} {
		path := "/jobs/{id}/data/"
		if build {
			path = "/builds/{id}/data/"
		}
		rt.Register("metadata.get", http.MethodPost, path+"get", kinds, h.read(build, h.get))
		rt.Register("metadata.exists", http.MethodPost, path+"exists", kinds, h.read(build, h.exists))
		rt.Register("metadata.keys", http.MethodPost, path+"keys", kinds, h.read(build, h.keys))
	}
}

// caller is the use cases' caller for the request's credential.
func caller(r *http.Request) metadata.Caller {
	p, _ := edge.PrincipalOf(r)
	if p.Kind == edge.JobAccessToken {
		return metadata.Caller{JobID: p.JobID}
	}
	return metadata.Caller{EnvID: p.EnvID}
}

// read serves a read on a job path, or on a build path when build is set.
func (h *handler) read(build bool, f func(http.ResponseWriter, *http.Request, metadata.Scope)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f(w, r, metadata.Scope{Build: build, ID: r.PathValue("id")})
	})
}

// job is the job scope of a write's path, its ID unescaped by the router.
func job(r *http.Request) metadata.Scope { return metadata.Scope{ID: r.PathValue("id")} }

// wireMetaData is the agent's MetaData object
// (docs/specs/011-build-metadata-annotations-steps.md "MetaData object").
type wireMetaData struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (h *handler) set(w http.ResponseWriter, r *http.Request) {
	var in wireMetaData
	if !decode(w, r, &in) {
		return
	}
	if err := h.o.MetaData.Set(r.Context(), caller(r), job(r), in.Key, in.Value); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) setBatch(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Items []wireMetaData `json:"items"`
	}
	if !decode(w, r, &in) {
		return
	}
	es := make([]metadata.Entry, len(in.Items))
	for i, it := range in.Items {
		es[i] = metadata.Entry{Key: it.Key, Value: it.Value}
	}
	if err := h.o.MetaData.SetBatch(r.Context(), caller(r), job(r), es); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, s metadata.Scope) {
	var in wireMetaData
	if !decode(w, r, &in) {
		return
	}
	v, err := h.o.MetaData.Get(r.Context(), caller(r), s, in.Key)
	if errors.Is(err, metadata.ErrNotFound) {
		// docs/compatibility/decisions.md, Q-011-03.
		edge.WriteError(w, http.StatusNotFound, MsgNotFound)
		return
	}
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, wireMetaData{Key: in.Key, Value: v})
}

func (h *handler) exists(w http.ResponseWriter, r *http.Request, s metadata.Scope) {
	var in wireMetaData
	if !decode(w, r, &in) {
		return
	}
	ok, err := h.o.MetaData.Exists(r.Context(), caller(r), s, in.Key)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, struct {
		Exists bool `json:"exists"`
	}{ok})
}

func (h *handler) keys(w http.ResponseWriter, r *http.Request, s metadata.Scope) {
	ks, err := h.o.MetaData.Keys(r.Context(), caller(r), s)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, ks)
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
	case errors.Is(err, metadata.ErrForbidden):
		// An unknown ID answers as a denied one does, so no answer reveals
		// whether another build's identifier exists (docs/security.md
		// "Isolation").
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
	case errors.Is(err, metadata.ErrInvalid):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid)
	default:
		h.log.Error(r.Context(), "metadata: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
}
