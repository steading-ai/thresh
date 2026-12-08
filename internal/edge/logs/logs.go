// Package logs serves logs.chunk.upload, the agent's upload of a chunk of
// a job's log (docs/specs/008-job-logs.md), over the log use cases of
// internal/domain/logs. It never logs a chunk's contents (R27).
package logs

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handler.
type Options struct {
	Logs *logs.Service
	// Log receives failures; log.New("edge.logs") when nil.
	Log *log.Logger
}

// The messages the handler answers with. The agent drops a chunk on any
// 4xx and retries on anything else, so every refusal of the chunk itself
// is a 4xx and only a failure to store it is a 5xx
// (docs/specs/008-job-logs.md "Retry").
const (
	MsgNotYours  = "this credential isn't for this job"
	MsgForbidden = "this credential can't reach that job's log"
	MsgQuery     = "sequence, offset and size must be unsigned decimal integers"
	MsgBadChunk  = "the chunk isn't gzip of size bytes"
	MsgInactive  = "the job takes no log chunks in its state"
	MsgTooLarge  = "the chunk is over the largest chunk, or the log over its maximum size or number of chunks"
	MsgRange     = "the sequence or offset is out of range"
	MsgBusy      = "the chunk is being stored by another request; send it again"
	MsgConflict  = "another chunk is stored under this sequence"
	MsgEncoding  = "the chunk's encoding must be gzip or identity"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgNotYours, MsgForbidden, MsgQuery, MsgBadChunk, MsgInactive, MsgTooLarge, MsgRange, MsgBusy, MsgConflict, MsgEncoding, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers logs.chunk.upload on rt.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.logs")
	}
	rt.RegisterEncoded("logs.chunk.upload", http.MethodPost, "/jobs/{id}/chunks",
		[]edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}, http.HandlerFunc(h.upload))
}

func (h *handler) upload(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	jobID := r.PathValue("id")
	if p.OtherJob(jobID) {
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
		return
	}
	q := r.URL.Query()
	sequence, ok1 := unsigned(q.Get("sequence"))
	offset, ok2 := unsigned(q.Get("offset"))
	size, ok3 := unsigned(q.Get("size"))
	if !ok1 || !ok2 || !ok3 {
		edge.WriteError(w, http.StatusBadRequest, MsgQuery)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBadChunk)
		return
	}
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))) {
	case "gzip":
	case "", "identity":
		// The agent always compresses; a client that doesn't gets its
		// chunk compressed here, since the store keeps gzip bodies.
		if body, err = compress(body); err != nil {
			h.fail(w, r, err)
			return
		}
	default:
		edge.WriteError(w, http.StatusUnsupportedMediaType, MsgEncoding)
		return
	}
	if err := h.o.Logs.Append(r.Context(), p.EnvID, jobID, sequence, offset, size, body); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

// unsigned parses an unsigned decimal integer, as the agent writes the
// query's three parameters.
func unsigned(s string) (uint64, bool) {
	if s == "" || strings.HasPrefix(s, "+") {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

func compress(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// fail answers a use case's error. A refused chunk is a 4xx, so the agent
// drops it; anything else is a 5xx, so it retries.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, logs.ErrNotOwner):
		edge.WriteError(w, http.StatusUnauthorized, MsgNotYours)
	case errors.Is(err, logs.ErrInactive):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInactive)
	case errors.Is(err, logs.ErrBadChunk):
		edge.WriteError(w, http.StatusBadRequest, MsgBadChunk)
	case errors.Is(err, logs.ErrTooLarge):
		edge.WriteError(w, http.StatusRequestEntityTooLarge, MsgTooLarge)
	case errors.Is(err, logs.ErrOutOfRange):
		edge.WriteError(w, http.StatusBadRequest, MsgRange)
	case errors.Is(err, logs.ErrBusy):
		edge.WriteError(w, http.StatusServiceUnavailable, MsgBusy)
	case errors.Is(err, logs.ErrConflict):
		edge.WriteError(w, http.StatusConflict, MsgConflict)
	default:
		h.log.Error(r.Context(), "log chunk upload failed", "op", "logs.chunk.upload", "job_id", r.PathValue("id"), "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}
