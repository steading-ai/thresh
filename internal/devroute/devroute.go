// Package devroute is the development submission route of
// docs/adr/0006-ingress-and-native-api.md: a small HTTP interface under
// /dev/v1/ that submits a build, reports its state, reads a job's log,
// cancels a build or job and unblocks a job, for development and tests. It is enabled
// only by configuration, never in an AWS deployment, and every request
// carries the static development token configuration names.
package devroute

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// Prefix is the path every route is under.
const Prefix = "/dev/v1/"

// MaxBody is the largest request body a submission takes.
const MaxBody = 1 << 20

// LogPage is the most log bytes one read returns.
const LogPage = 1 << 20

// Submitter creates builds: *build.Submitter.
type Submitter interface {
	Submit(ctx context.Context, s build.Submission) (build.Submitted, error)
}

// Builds reads a build's state and its jobs': items.Builds.
type Builds interface {
	Snapshot(ctx context.Context, buildID string) (build.Snapshot, error)
	Job(ctx context.Context, id string) (build.Job, error)
}

// Logs reads a job's log: *logs.Service.
type Logs interface {
	Read(ctx context.Context, jobID string, from, limit uint64) (logs.Page, error)
	ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (logs.Page, error)
}

// Canceler cancels builds and jobs: *cancel.Service.
type Canceler interface {
	CancelBuild(ctx context.Context, buildID string, by build.Cancel, rcpt build.Receipt[state.BuildState]) error
	CancelJob(ctx context.Context, jobID string, by build.Cancel) error
}

// Unblocker unblocks a block or input step's job: *build.Unblocker.
type Unblocker interface {
	Unblock(ctx context.Context, jobID string, values map[string]string, rcpt build.Receipt[string]) error
}

// Actor is who the route's cancellations are recorded as made by.
const Actor = "dev route"

// Handler serves the route. Token is the development token a request must
// bear; a Handler with none refuses every request.
type Handler struct {
	Token     string
	Submitter Submitter
	Builds    Builds
	Logs      Logs
	Canceler  Canceler
	Unblocker Unblocker
}

// CancelRequest is the body of POST builds/{id}/cancel and
// jobs/{id}/cancel, which may be empty.
type CancelRequest struct {
	Reason string `json:"reason"`
}

// UnblockRequest is the body of POST jobs/{id}/unblock, which may be
// empty: the values of the step's fields, by key.
type UnblockRequest struct {
	Fields map[string]string `json:"fields"`
}

// SubmitRequest is the body of POST builds.
type SubmitRequest struct {
	Pipeline string `json:"pipeline"`
	Commit   string `json:"commit"`
	Branch   string `json:"branch"`
	Message  string `json:"message"`
	YAML     string `json:"yaml"`
}

// SubmitResponse answers POST builds.
type SubmitResponse struct {
	BuildID string   `json:"build_id"`
	Number  uint64   `json:"number"`
	JobIDs  []string `json:"job_ids"`
}

// BuildResponse answers GET builds/{id}.
type BuildResponse struct {
	BuildID string `json:"build_id"`
	State   string `json:"state"`
	Jobs    []Job  `json:"jobs"`
}

// Job is one of a build's jobs, in its steps' order.
type Job struct {
	ID         string `json:"id"`
	State      string `json:"state"`
	ExitStatus string `json:"exit_status,omitempty"`
	// Version is the job record's version, which each transition
	// advances.
	Version uint64 `json:"version"`
}

// Error is the body of every refusal.
type Error struct {
	Error string `json:"error"`
}

// Header names of a log read's response, whose body is the log's bytes.
const (
	HeaderNextOffset = "Thresh-Next-Offset"
	HeaderLength     = "Thresh-Log-Length"
	// HeaderCursor resumes the read at its next offset, as the cursor
	// query parameter, without the search an offset takes.
	HeaderCursor = "Thresh-Log-Cursor"
)

// Routes returns the route's handler.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+Prefix+"builds", h.submit)
	mux.HandleFunc("GET "+Prefix+"builds/{id}", h.build)
	mux.HandleFunc("GET "+Prefix+"jobs/{id}", h.job)
	mux.HandleFunc("GET "+Prefix+"jobs/{id}/log", h.log)
	mux.HandleFunc("POST "+Prefix+"builds/{id}/cancel", h.cancel(func(ctx context.Context, id string, by build.Cancel) error {
		return h.Canceler.CancelBuild(ctx, id, by, nil)
	}))
	mux.HandleFunc("POST "+Prefix+"jobs/{id}/cancel", h.cancel(func(ctx context.Context, id string, by build.Cancel) error {
		return h.Canceler.CancelJob(ctx, id, by)
	}))
	mux.HandleFunc("POST "+Prefix+"jobs/{id}/unblock", h.unblock)
	return h.authorized(mux)
}

func (h *Handler) authorized(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if h.Token == "" || !ok || subtle.ConstantTimeCompare([]byte(token), []byte(h.Token)) != 1 {
			refuse(w, http.StatusUnauthorized, "a development token is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) submit(w http.ResponseWriter, r *http.Request) {
	var req SubmitRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		refuse(w, http.StatusBadRequest, "the body is not a submission: "+err.Error())
		return
	}
	out, err := h.Submitter.Submit(r.Context(), build.Submission{
		PipelineSlug: req.Pipeline, Commit: req.Commit, Branch: req.Branch, Message: req.Message, YAML: req.YAML,
	})
	var perr *pipeline.Error
	var perrs pipeline.Errors
	switch {
	case errors.Is(err, build.ErrUnsupported), errors.As(err, &perr), errors.As(err, &perrs):
		refuse(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, config.ErrNotFound):
		refuse(w, http.StatusNotFound, err.Error())
	case err != nil:
		refuse(w, http.StatusInternalServerError, err.Error())
	default:
		reply(w, http.StatusCreated, SubmitResponse{BuildID: out.BuildID, Number: out.Number, JobIDs: out.JobIDs})
	}
}

func (h *Handler) build(w http.ResponseWriter, r *http.Request) {
	s, err := h.Builds.Snapshot(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, build.ErrNotFound):
		refuse(w, http.StatusNotFound, err.Error())
		return
	case err != nil:
		refuse(w, http.StatusInternalServerError, err.Error())
		return
	}
	resp := BuildResponse{BuildID: s.BuildID, State: string(s.State), Jobs: []Job{}}
	for i := range s.Graph.Nodes {
		for _, j := range s.Jobs[dag.ID(i)] {
			resp.Jobs = append(resp.Jobs, Job{ID: j.ID, State: string(j.State), ExitStatus: j.ExitStatus, Version: uint64(j.Version)})
		}
	}
	reply(w, http.StatusOK, resp)
}

func (h *Handler) job(w http.ResponseWriter, r *http.Request) {
	j, err := h.Builds.Job(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, build.ErrNotFound):
		refuse(w, http.StatusNotFound, err.Error())
	case err != nil:
		refuse(w, http.StatusInternalServerError, err.Error())
	default:
		reply(w, http.StatusOK, Job{ID: j.ID, State: string(j.State), ExitStatus: j.ExitStatus, Version: uint64(j.Version)})
	}
}

func (h *Handler) log(w http.ResponseWriter, r *http.Request) {
	var (
		p   logs.Page
		err error
	)
	if c := r.URL.Query().Get("cursor"); c != "" {
		p, err = h.Logs.ReadFrom(r.Context(), r.PathValue("id"), c, LogPage)
	} else {
		var from uint64
		if o := r.URL.Query().Get("offset"); o != "" {
			if from, err = strconv.ParseUint(o, 10, 64); err != nil {
				refuse(w, http.StatusBadRequest, "offset is not a byte offset")
				return
			}
		}
		p, err = h.Logs.Read(r.Context(), r.PathValue("id"), from, LogPage)
	}
	if errors.Is(err, logs.ErrCursor) {
		refuse(w, http.StatusBadRequest, "cursor is not one a log read returned")
		return
	}
	if err != nil {
		refuse(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(HeaderNextOffset, strconv.FormatUint(p.Next, 10))
	w.Header().Set(HeaderLength, strconv.FormatUint(p.Length, 10))
	w.Header().Set(HeaderCursor, p.Cursor)
	_, _ = w.Write(p.Data)
}

// cancel serves a cancellation that do carries out, answering 204 once it
// is recorded, including for something already ended.
func (h *Handler) cancel(do func(ctx context.Context, id string, by build.Cancel) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req CancelRequest
		if !decode(w, r, &req) {
			return
		}
		err := do(r.Context(), r.PathValue("id"), build.Cancel{Reason: req.Reason, Actor: Actor})
		switch {
		case errors.Is(err, build.ErrNotFound):
			refuse(w, http.StatusNotFound, err.Error())
		case err != nil:
			refuse(w, http.StatusInternalServerError, err.Error())
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}

func (h *Handler) unblock(w http.ResponseWriter, r *http.Request) {
	var req UnblockRequest
	if !decode(w, r, &req) {
		return
	}
	err := h.Unblocker.Unblock(r.Context(), r.PathValue("id"), req.Fields, nil)
	var ferrs build.FieldErrors
	switch {
	case errors.Is(err, build.ErrNotFound):
		refuse(w, http.StatusNotFound, err.Error())
	case errors.Is(err, build.ErrNotBlocked), errors.Is(err, build.ErrBuildEnded), errors.As(err, &ferrs):
		refuse(w, http.StatusUnprocessableEntity, err.Error())
	case err != nil:
		refuse(w, http.StatusInternalServerError, err.Error())
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// decode reads r's JSON body into v, which an empty body leaves as it is,
// and refuses the request when it can't.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		refuse(w, http.StatusBadRequest, "the body can't be read: "+err.Error())
		return false
	}
	return true
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func refuse(w http.ResponseWriter, status int, msg string) {
	reply(w, status, Error{Error: msg})
}
