// Package jobs serves the operations that take a job from acquisition to
// completion: acquire, start, state and finish, and the ones a running
// job makes of itself: update, promise_failure and errors
// (docs/specs/006-job-acquisition.md,
// docs/specs/007-job-execution-lifecycle.md).
package jobs

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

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
	MsgForbidden     = "this credential can't reach that job"
	MsgInvalid       = "the job doesn't take that"
	MsgPromised      = "another exit status is promised for this job"
	MsgQuota         = "this job stored as many error reports as it may"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgLocked, MsgNotAcquirable, MsgRefused, MsgNotYours, MsgBadBody, MsgBusy, MsgInternal, MsgForbidden, MsgInvalid, MsgPromised, MsgQuota}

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
	rt.Register("job.update", http.MethodPut, "/jobs/{id}", either, http.HandlerFunc(h.update))
	rt.Register("job.promise_failure", http.MethodPut, "/jobs/{id}/promise_failure", either, http.HandlerFunc(h.promise))
	rt.Register("job.errors.capture", http.MethodPost, "/jobs/{id}/errors", either, http.HandlerFunc(h.capture))
}

// own returns the job the path names and the credential's environment,
// answering 403 for a job token of another job, as docs/security.md
// "Isolation" has every denial answer.
func own(w http.ResponseWriter, r *http.Request) (envID, jobID string, ok bool) {
	p, _ := edge.PrincipalOf(r)
	jobID = r.PathValue("id")
	if p.Kind == edge.JobAccessToken && p.JobID != jobID {
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
		return "", "", false
	}
	return p.EnvID, jobID, true
}

// update serves job.update, whose one attribute is timeout, in whole
// minutes from the job's start (Q-007-07).
func (h *handlers) update(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := own(w, r)
	if !ok {
		return
	}
	var req map[string]string
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req) != 1 {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	for attribute, value := range req {
		if attribute != "timeout" {
			edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid+": attribute "+strconv.Quote(attribute)+"; job update changes timeout")
			return
		}
		minutes, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid+": timeout "+strconv.Quote(value)+" isn't a whole number of minutes")
			return
		}
		if err := h.o.Jobs.Rearm(r.Context(), envID, jobID, minutes); err != nil {
			h.failOwn(w, r, "job.update", err)
			return
		}
	}
	writeJSON(w, map[string]string{"id": jobID})
}

type promiseRequest struct {
	ExitStatus *int   `json:"exit_status"`
	Reason     string `json:"reason"`
}

// promise serves job.promise_failure, answering 204 (Q-007-10).
func (h *handlers) promise(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := own(w, r)
	if !ok {
		return
	}
	var req promiseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ExitStatus == nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	if err := h.o.Jobs.PromiseFailure(r.Context(), envID, jobID, job.Promise{ExitStatus: *req.ExitStatus, Reason: req.Reason}); err != nil {
		h.failOwn(w, r, "job.promise_failure", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type captureRequest struct {
	Code           string    `json:"code"`
	Message        string    `json:"message"`
	Timestamp      time.Time `json:"timestamp"`
	IdempotencyKey string    `json:"idempotency_key"`
}

// capture serves job.errors.capture, answering 201 with the report's key
// (Q-007-06).
func (h *handlers) capture(w http.ResponseWriter, r *http.Request) {
	envID, jobID, ok := own(w, r)
	if !ok {
		return
	}
	var req captureRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	err := h.o.Jobs.CaptureError(r.Context(), envID, jobID, job.CapturedError{
		Key: req.IdempotencyKey, Code: req.Code, Message: req.Message, Timestamp: req.Timestamp,
	})
	if err != nil {
		h.failOwn(w, r, "job.errors.capture", err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{"uuid": req.IdempotencyKey})
}

// failOwn answers an error of update, promise_failure or errors. An
// environment that doesn't own the job is denied with 403. A value
// promise_failure or errors doesn't take is 400, since a 422 means
// something else to the agent (Q-007-10, Q-007-06).
func (h *handlers) failOwn(w http.ResponseWriter, r *http.Request, op string, err error) {
	switch {
	case errors.Is(err, job.ErrNotOwner):
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
	case errors.Is(err, job.ErrInvalid) && op != "job.update":
		// The agent reports a 422 to job.promise_failure as a job that is
		// no longer running, and a 422 to a report stops the bootstrap
		// sending any more.
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody+": "+strings.TrimPrefix(err.Error(), job.ErrInvalid.Error()+": "))
	case errors.Is(err, job.ErrInvalid), errors.Is(err, job.ErrTimeout):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid+": "+strings.TrimPrefix(strings.TrimPrefix(err.Error(), job.ErrInvalid.Error()+": "), "job: "))
	case errors.Is(err, job.ErrConflict):
		edge.WriteError(w, http.StatusConflict, MsgPromised)
	case errors.Is(err, job.ErrQuota):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgQuota)
	default:
		h.fail(w, r, op, err)
	}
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
