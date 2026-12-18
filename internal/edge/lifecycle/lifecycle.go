// Package lifecycle serves the agent-lifecycle operations an acquire-job
// agent calls: register, connect, heartbeat, ping, disconnect, stop and
// token identity (docs/specs/003-agent-lifecycle.md,
// docs/specs/004-dispatch-polling.md, docs/specs/002-authentication-and-credentials.md).
package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/edge"
)

// Intervals are the seconds the agent is told to wait between pings,
// heartbeats and job-state polls. Each must be positive: the agent panics
// on a zero (docs/specs/003-agent-lifecycle.md "Zero or invalid
// intervals", docs/adr/0006-ingress-and-native-api.md "Interval knobs").
type Intervals struct {
	Ping      int
	Heartbeat int
	JobStatus int
}

// Options configures the handlers.
type Options struct {
	Agents    *agent.Service
	Intervals Intervals
	// Organization is the organization slug token identity reports.
	Organization string
	// Log receives failures; log.New("edge.lifecycle") when nil.
	Log *log.Logger
}

// The messages these handlers answer with. None ends in a suffix the agent
// retries on (docs/specs/006-job-acquisition.md "Retry").
const (
	// MsgNotEligible is the exact message that makes an acquire-job agent
	// exit 27 (docs/specs/003-agent-lifecycle.md "Job acquisition token
	// rejection").
	MsgNotEligible   = "Job is not eligible for job acquisition registration"
	MsgBadBody       = "request body isn't the expected JSON"
	MsgNotRegistered = "no agent is registered for this environment"
	MsgBusy          = "the environment is changing; try again"
	MsgInternal      = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgNotEligible, MsgBadBody, MsgNotRegistered, MsgBusy, MsgInternal}

type handlers struct {
	o   Options
	log *log.Logger
}

// Register registers the lifecycle operations on rt. It fails when an
// interval isn't positive.
func Register(rt *edge.Router, o Options) error {
	if o.Intervals.Ping <= 0 || o.Intervals.Heartbeat <= 0 || o.Intervals.JobStatus <= 0 {
		return fmt.Errorf("lifecycle: intervals must be positive, got %+v", o.Intervals)
	}
	h := &handlers{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.lifecycle")
	}
	registration := []edge.CredKind{edge.RegistrationToken}
	agentOnly := []edge.CredKind{edge.AgentAccessToken}
	rt.Register("agent.register", http.MethodPost, "/register", registration, http.HandlerFunc(h.register))
	rt.Register("token.identity", http.MethodGet, "/token", registration, http.HandlerFunc(h.identity))
	rt.Register("agent.connect", http.MethodPost, "/connect", agentOnly, http.HandlerFunc(h.connect))
	rt.Register("agent.heartbeat", http.MethodPost, "/heartbeat", agentOnly, http.HandlerFunc(h.heartbeat))
	rt.Register("dispatch.ping", http.MethodGet, "/ping", agentOnly, http.HandlerFunc(h.ping))
	rt.Register("agent.disconnect", http.MethodPost, "/disconnect", agentOnly, http.HandlerFunc(h.disconnect))
	rt.Register("agent.stop", http.MethodPost, "/stop", []edge.CredKind{edge.AgentAccessToken, edge.JobAccessToken}, http.HandlerFunc(h.stop))
	jobOnly := []edge.CredKind{edge.JobAccessToken}
	rt.Register("agent.pause", http.MethodPost, "/pause", jobOnly, http.HandlerFunc(h.inapplicable))
	rt.Register("agent.resume", http.MethodPost, "/resume", jobOnly, http.HandlerFunc(h.inapplicable))
	return nil
}

// registerRequest is the part of the register body Thresh keeps
// (docs/specs/003-agent-lifecycle.md "Register request").
type registerRequest struct {
	Name     string   `json:"name"`
	Hostname string   `json:"hostname"`
	OS       string   `json:"os"`
	Arch     string   `json:"arch"`
	Version  string   `json:"version"`
	Build    string   `json:"build"`
	MetaData []string `json:"meta_data"`
	Features []string `json:"features"`
}

type registerResponse struct {
	ID                string   `json:"id"`
	Name              string   `json:"name"`
	AccessToken       string   `json:"access_token"`
	PingInterval      int      `json:"ping_interval"`
	JobStatusInterval int      `json:"job_status_interval"`
	HeartbeatInterval int      `json:"heartbeat_interval"`
	MetaData          []string `json:"meta_data"`
}

func (h *handlers) register(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	var req registerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	reg, err := h.o.Agents.Register(r.Context(), p.EnvID, p.JobID, agent.Agent{
		Name: req.Name, Hostname: req.Hostname, OS: req.OS, Arch: req.Arch,
		AgentVersion: req.Version, Build: req.Build, MetaData: req.MetaData, Features: req.Features,
	})
	if err != nil {
		h.fail(w, r, "agent.register", err)
		return
	}
	meta := reg.Agent.MetaData
	if meta == nil {
		meta = []string{}
	}
	writeJSON(w, registerResponse{
		ID: reg.Agent.ID, Name: reg.Agent.Name, AccessToken: reg.AccessToken,
		PingInterval: h.o.Intervals.Ping, JobStatusInterval: h.o.Intervals.JobStatus, HeartbeatInterval: h.o.Intervals.Heartbeat,
		MetaData: meta,
	})
}

// identity answers AgentTokenIdentity for an acquisition token
// (docs/specs/002-authentication-and-credentials.md "AgentTokenIdentity").
// Fields Thresh has no value for are empty, which the agent decodes as
// absent (Q-002-01).
func (h *handlers) identity(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	writeJSON(w, map[string]string{
		"uuid":              "",
		"description":       "acquisition token of environment " + p.EnvID,
		"token_type":        "acquisition",
		"organization_slug": h.o.Organization,
		"organization_uuid": "",
		"cluster_uuid":      "",
		"cluster_name":      "",
	})
}

func (h *handlers) connect(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	if err := h.o.Agents.Connect(r.Context(), p.EnvID); err != nil {
		h.fail(w, r, "agent.connect", err)
		return
	}
	writeJSON(w, map[string]string{"connection_state": "connected"})
}

type heartbeat struct {
	SentAt     string `json:"sent_at,omitempty"`
	ReceivedAt string `json:"received_at,omitempty"`
}

func (h *handlers) heartbeat(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	var req heartbeat
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		edge.WriteError(w, http.StatusBadRequest, MsgBadBody)
		return
	}
	at, err := h.o.Agents.Heartbeat(r.Context(), p.EnvID)
	if err != nil {
		h.fail(w, r, "agent.heartbeat", err)
		return
	}
	writeJSON(w, heartbeat{SentAt: req.SentAt, ReceivedAt: at.UTC().Format(time.RFC3339)})
}

// ping always tells the agent to disconnect: an acquire-job agent pings
// only after its job (docs/specs/006-job-acquisition.md "Acquire-job mode
// end to end"). It never carries a job or pause. A failure to record the
// ping is logged and still answered with disconnect, since the
// environment ends from its job's outcome, not from the agent (R1).
func (h *handlers) ping(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	if err := h.o.Agents.Ping(r.Context(), p.EnvID); err != nil {
		h.log.Error(r.Context(), "recording a ping", "env_id", p.EnvID, "error", err.Error())
	}
	writeJSON(w, map[string]string{"action": "disconnect"})
}

// disconnect is idempotent, and answers 2xx even for an environment it
// can't find: the agent only logs a failure (docs/specs/003-agent-lifecycle.md).
func (h *handlers) disconnect(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	err := h.o.Agents.Disconnect(r.Context(), p.EnvID)
	if err != nil && !errors.Is(err, agent.ErrNotFound) && !errors.Is(err, agent.ErrNotRegistered) {
		h.fail(w, r, "agent.disconnect", err)
		return
	}
	writeJSON(w, map[string]string{"connection_state": "disconnected"})
}

// stop drains the environment of the credential's agent or job. Its body,
// `{}` or `{"force":true}`, isn't read: canceling the job on force is the
// cancel operation's.
func (h *handlers) stop(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	if err := h.o.Agents.Stop(r.Context(), p.EnvID); err != nil {
		h.fail(w, r, "agent.stop", err)
		return
	}
	writeJSON(w, map[string]string{})
}

// inapplicable answers agent.pause and agent.resume, which a job's
// buildkite-agent pause and resume send, as their compatibility entries
// decide (docs/compatibility/matrix.yaml): Thresh never answers a ping
// with pause, which is all these calls could ask of an acquire-job agent,
// so it accepts them and changes nothing.
func (h *handlers) inapplicable(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]string{})
}

// fail answers a use case's error.
func (h *handlers) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	switch {
	case errors.Is(err, agent.ErrNotEligible):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgNotEligible)
	case errors.Is(err, agent.ErrNotRegistered), errors.Is(err, agent.ErrNotFound):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgNotRegistered)
	case errors.Is(err, agent.ErrStale):
		edge.WriteError(w, http.StatusServiceUnavailable, MsgBusy)
	case errors.Is(err, context.Canceled):
		edge.WriteError(w, http.StatusServiceUnavailable, MsgBusy)
	default:
		h.log.Error(r.Context(), "lifecycle operation failed", "op", op, "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	body, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}
