// Package jobs serves the operations that take a job from acquisition to
// completion: acquire, start, state and finish
// (docs/specs/006-job-acquisition.md,
// docs/specs/007-job-execution-lifecycle.md).
package jobs

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Jobs *job.Service
	// Log receives failures; log.New("edge.jobs") when nil.
	Log *log.Logger
}

// The messages these handlers answer with. None ends in a suffix the agent
// retries on (docs/specs/006-job-acquisition.md "Retry").
const (
	MsgLocked        = "the job is waiting for its dependencies"
	MsgNotAcquirable = "the job can't be acquired"
	MsgRefused       = "the job no longer accepts this request"
	MsgNotYours      = "this credential isn't for this job"
	MsgBadBody       = "request body isn't the expected JSON"
	MsgBusy          = "the job is changing; try again"
	MsgInternal      = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgLocked, MsgNotAcquirable, MsgRefused, MsgNotYours, MsgBadBody, MsgBusy, MsgInternal}

// maxRetryAfter caps the seconds a 423 asks the agent to wait.
const maxRetryAfter = 30

type handlers struct {
	o   Options
	log *log.Logger
}

// Register registers the job operations on rt.
func Register(rt *edge.Router, o Options) {
	h := &handlers{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.jobs")
	}
	either := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("job.acquire", http.MethodPut, "/jobs/{id}/acquire", []edge.CredKind{edge.AgentAccessToken}, http.HandlerFunc(h.acquire))
	rt.Register("job.start", http.MethodPut, "/jobs/{id}/start", either, http.HandlerFunc(h.start))
	rt.Register("job.state", http.MethodGet, "/jobs/{id}", either, http.HandlerFunc(h.state))
	rt.Register(edge.OpFinish, http.MethodPut, "/jobs/{id}/finish", either, http.HandlerFunc(h.finish))
}

// target returns the job the path names and the credential's environment,
// refusing a job token for another job.
func target(w http.ResponseWriter, r *http.Request) (envID, jobID string, ok bool) {
	p, _ := edge.PrincipalOf(r)
	jobID = r.PathValue("id")
	if p.Kind == edge.JobAccessToken && p.JobID != jobID {
		edge.WriteError(w, http.StatusUnauthorized, MsgNotYours)
		return "", "", false
	}
	return p.EnvID, jobID, true
}

func (h *handlers) acquire(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := target(w, r)
	if !ok {
		return
	}
	p, err := h.o.Jobs.Acquire(r.Context(), envID, jobID)
	if errors.Is(err, job.ErrLocked) {
		w.Header().Set("Retry-After", retryAfter(r.Header.Get("X-Buildkite-Backoff-Sequence")))
		edge.WriteError(w, http.StatusLocked, MsgLocked)
		return
	}
	if err != nil {
		h.fail(w, r, "job.acquire", err)
		return
	}
	writeJSON(w, p)
}

// retryAfter is the seconds to wait after the attempt the backoff
// sequence counts: 2^n, as the agent's own tests expect, capped at
// maxRetryAfter. It is plain decimal seconds, the only form the agent
// reads reliably (docs/specs/006-job-acquisition.md "Retry-After").
func retryAfter(sequence string) string {
	n, err := strconv.Atoi(sequence)
	if err != nil || n < 0 {
		n = 0
	}
	wait := maxRetryAfter
	if n < 5 {
		wait = min(1<<n, maxRetryAfter)
	}
	return strconv.Itoa(wait)
}

type startRequest struct {
	StartedAt string `json:"started_at"`
}

func (h *handlers) start(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := target(w, r)
	if !ok {
		return
	}
	var req startRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.StartedAt == "" {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	if err := h.o.Jobs.Start(r.Context(), envID, jobID, req.StartedAt); err != nil {
		h.fail(w, r, "job.start", err)
		return
	}
	writeJSON(w, map[string]string{"id": jobID})
}

func (h *handlers) state(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := target(w, r)
	if !ok {
		return
	}
	s, err := h.o.Jobs.State(r.Context(), envID, jobID)
	if err != nil {
		h.fail(w, r, "job.state", err)
		return
	}
	writeJSON(w, map[string]string{"state": string(s)})
}

type finishRequest struct {
	ExitStatus        string `json:"exit_status"`
	Signal            string `json:"signal"`
	SignalReason      string `json:"signal_reason"`
	FinishedAt        string `json:"finished_at"`
	ChunksFailedCount int    `json:"chunks_failed_count"`
}

func (h *handlers) finish(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := target(w, r)
	if !ok {
		return
	}
	var req finishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !decimal(req.ExitStatus) || req.FinishedAt == "" {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	err := h.o.Jobs.Finish(r.Context(), envID, jobID, job.Finish{
		ExitStatus: req.ExitStatus, Signal: req.Signal, SignalReason: req.SignalReason,
		FinishedAt: req.FinishedAt, ChunksFailedCount: req.ChunksFailedCount,
	})
	if err != nil {
		h.fail(w, r, "job.finish", err)
		return
	}
	writeJSON(w, map[string]string{"id": jobID})
}

// decimal reports whether s is a decimal integer, as exit_status always is
// (docs/specs/007-job-execution-lifecycle.md "Finish request").
func decimal(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

// fail answers a use case's error.
func (h *handlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	switch {
	case errors.Is(err, job.ErrNotOwner):
		edge.WriteError(w, http.StatusUnauthorized, MsgNotYours)
	case errors.Is(err, job.ErrNotAcquirable):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgNotAcquirable)
	case errors.Is(err, job.ErrRefused):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgRefused)
	case errors.Is(err, job.ErrStale):
		edge.WriteError(w, http.StatusServiceUnavailable, MsgBusy)
	default:
		h.log.Error(r.Context(), "job operation failed", "op", op, "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}
