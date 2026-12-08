// Package pipelines serves pipeline.upload and pipeline.upload_status
// (docs/specs/010-pipeline-uploads.md) over the upload use cases of
// internal/domain/build.
package pipelines

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Uploads *build.Uploads
	// Log receives failures; log.New("edge.pipelines") when nil.
	Log *log.Logger
}

// The messages the handlers answer with. The agent stops an upload on
// any of the 4xx ones and shows the message (docs/specs/010-pipeline-uploads.md
// "pipeline.upload").
const (
	MsgNotYours  = "this credential can't upload a pipeline for that job: run the upload in the job the token belongs to, while it is running"
	MsgBody      = "the request body isn't the pipeline change the agent sends"
	MsgReused    = "this upload's uuid was already used for a different pipeline"
	MsgTooLarge  = "the pipeline is larger than Thresh takes in one upload: split it into several"
	MsgNotFound  = "this job has no pipeline upload with that uuid"
	MsgForbidden = "this credential can't reach that job's pipeline uploads"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgNotYours, MsgForbidden, MsgBody, MsgReused, MsgTooLarge, MsgNotFound, MsgInternal}

// retryAfter is the seconds the agent waits before polling an upload
// that is still pending.
const retryAfter = "1"

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers both operations on rt.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.pipelines")
	}
	kinds := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("pipeline.upload", http.MethodPost, "/jobs/{id}/pipelines", kinds, http.HandlerFunc(h.upload))
	rt.Register("pipeline.upload_status", http.MethodGet, "/jobs/{id}/pipelines/{uuid}", kinds, http.HandlerFunc(h.status))
}

// uploader is the use cases' caller for the request's credential.
func uploader(r *http.Request) build.Uploader {
	p, _ := edge.PrincipalOf(r)
	if p.Kind == edge.JobAccessToken {
		return build.Uploader{JobID: p.JobID}
	}
	return build.Uploader{EnvID: p.EnvID}
}

// wireStatus is the upload status body (docs/specs/010-pipeline-uploads.md
// "Pipeline upload status response body").
type wireStatus struct {
	State   build.UploadState `json:"state"`
	Message string            `json:"message"`
}

func (h *handler) upload(w http.ResponseWriter, r *http.Request) {
	if p, _ := edge.PrincipalOf(r); p.OtherJob(r.PathValue("id")) {
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
		return
	}
	var in struct {
		UUID     string          `json:"uuid"`
		Pipeline json.RawMessage `json:"pipeline"`
		Replace  bool            `json:"replace"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			edge.WriteError(w, http.StatusUnprocessableEntity, MsgTooLarge)
			return
		}
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgBody)
		return
	}
	jobID := r.PathValue("id")
	up, err := h.o.Uploads.Accept(r.Context(), uploader(r), jobID, build.UploadRequest{UUID: in.UUID, Pipeline: in.Pipeline, Replace: in.Replace})
	switch {
	case errors.Is(err, build.ErrNotYours):
		edge.WriteError(w, http.StatusUnauthorized, MsgNotYours)
		return
	case errors.Is(err, build.ErrUploadInvalid):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgBody)
		return
	case errors.Is(err, build.ErrUploadReused):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgReused)
		return
	case errors.Is(err, build.ErrUploadTooLarge):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgTooLarge)
		return
	case err != nil:
		h.fail(w, r, "pipeline.upload", err)
		return
	}
	// The agent matches jobs/<job>/pipelines/<uuid> in the Location against
	// the job and uuid it sent, unescaped (docs/specs/010-pipeline-uploads.md
	// "Location validation").
	w.Header().Set("Location", edge.Base+"/jobs/"+jobID+"/pipelines/"+up.UUID)
	w.Header().Set("Retry-After", retryAfter)
	writeJSON(w, http.StatusAccepted, wireStatus{State: up.State, Message: up.Message})
}

func (h *handler) status(w http.ResponseWriter, r *http.Request) {
	if p, _ := edge.PrincipalOf(r); p.OtherJob(r.PathValue("id")) {
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
		return
	}
	up, err := h.o.Uploads.Status(r.Context(), uploader(r), r.PathValue("id"), r.PathValue("uuid"))
	switch {
	case errors.Is(err, build.ErrNotFound):
		edge.WriteError(w, http.StatusNotFound, MsgNotFound)
		return
	case err != nil:
		h.fail(w, r, "pipeline.upload_status", err)
		return
	}
	if up.State == build.UploadPending {
		w.Header().Set("Retry-After", retryAfter)
	}
	writeJSON(w, http.StatusOK, wireStatus{State: up.State, Message: up.Message})
}

// fail answers an error the request didn't cause.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.Error(r.Context(), "pipelines: request failed", "op", op, "error", err.Error())
	edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
