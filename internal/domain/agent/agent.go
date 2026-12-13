// Package agent holds the use cases of an environment's agent: register,
// connect, heartbeat, ping, disconnect and stop
// (docs/specs/003-agent-lifecycle.md, docs/specs/004-dispatch-polling.md),
// and an operator's reads and terminate of an environment.
// An agent belongs to one environment, which runs one job in acquire-job
// mode (docs/adr/0002-execution-model.md). The package records state; the
// effects of an environment's transitions are the reactor's (ADR 0003).
package agent

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Env is what the use cases read and write of an environment.
type Env struct {
	ID      string
	JobID   string
	State   state.EnvState
	Version state.Version
	// AgentID is the agent its first registration created.
	AgentID string
	QueueID string
	// CreatedAt is when capacity was reserved for it, HeartbeatAt when its
	// agent last sent a heartbeat, and EndedAt when it terminated or
	// failed; each is zero before then.
	CreatedAt, HeartbeatAt, EndedAt time.Time
}

// Job is what the use cases read of a job.
type Job struct {
	ID    string
	EnvID string
	State state.JobState
}

// Agent is an agent registration, as the agent described itself.
type Agent struct {
	ID       string
	EnvID    string
	Name     string
	Hostname string
	OS       string
	Arch     string
	// AgentVersion is the agent's version string, such as 4.15.0.
	AgentVersion string
	Build        string
	MetaData     []string
	Features     []string
}

// Store reads and writes environments, jobs and agents. Every write that
// changes an environment's state is conditioned on its version.
type Store interface {
	// Env and Job return an error wrapping ErrNotFound when there is none.
	Env(ctx context.Context, id string) (Env, error)
	Job(ctx context.Context, id string) (Job, error)
	// Register writes a, and moves env to state to with its agent ID set,
	// in one write conditioned on env.Version. When to is env.State, the
	// environment keeps its version. It fails with ErrStale when env
	// moved.
	Register(ctx context.Context, env Env, to state.EnvState, a Agent) error
	// Transition moves env to state to, conditioned on env.Version, with
	// receipt when it isn't nil, and fails with ErrStale when env moved or
	// the receipt's key has one already.
	Transition(ctx context.Context, env Env, to state.EnvState, receipt idempotency.Write) error
	// Unchanged commits receipt, conditioned on env still being at
	// env.Version, and fails as Transition does.
	Unchanged(ctx context.Context, env Env, receipt idempotency.Write) error
	// Live returns every environment that hasn't ended, of queue queueID
	// when it isn't empty.
	Live(ctx context.Context, queueID string) ([]Env, error)
	// Connected records the agent's connect or disconnect at.
	Connected(ctx context.Context, agentID string, connected bool, at time.Time) error
	// Heartbeat records the environment's agent was alive at, and, while
	// the environment is bound, arms its heartbeat-loss deadline again, so
	// it falls due only once heartbeats stop (R21).
	Heartbeat(ctx context.Context, envID string, at time.Time) error
}

// Tokens issues agent access tokens: creds.Service.
type Tokens interface {
	IssueAgent(ctx context.Context, envID string) (string, error)
}

// The use cases' errors.
var (
	// ErrNotFound: no such environment or job.
	ErrNotFound = errors.New("agent: not found")
	// ErrStale: the environment moved since it was read.
	ErrStale = errors.New("agent: environment changed")
	// ErrNotEligible: the environment or its job can't take a
	// registration (docs/security.md "Acquisition token", step 2).
	ErrNotEligible = errors.New("agent: job is not eligible for registration")
	// ErrNotRegistered: the environment has no agent.
	ErrNotRegistered = errors.New("agent: environment has no registered agent")
)

// attempts bounds the rereads when an environment moves under a use case.
const attempts = 5

// Service runs the use cases.
type Service struct {
	Store  Store
	Tokens Tokens
	// NewID returns a new agent ID; a random UUID when nil, since the
	// protocol's agent IDs are UUIDs (docs/data-model.md "Formats").
	NewID func() string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Service) newID() string {
	if s.NewID != nil {
		return s.NewID()
	}
	return uuid()
}

// uuid returns a random version 4 UUID (RFC 9562 section 5.4).
func uuid() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Registered is what a registration returns.
type Registered struct {
	Agent       Agent
	AccessToken string
}

// Register registers the agent of envID, which its acquisition token
// names with jobID. A repeated registration before acquire returns the
// same agent, updated as described, with a new access token that
// replaces the old one (docs/security.md "Acquisition token").
func (s *Service) Register(ctx context.Context, envID, jobID string, a Agent) (Registered, error) {
	for range attempts {
		env, err := s.Store.Env(ctx, envID)
		if err != nil {
			return Registered{}, notEligibleIfMissing(err)
		}
		job, err := s.Store.Job(ctx, jobID)
		if err != nil {
			return Registered{}, notEligibleIfMissing(err)
		}
		to, err := eligible(env, job)
		if err != nil {
			return Registered{}, err
		}
		a.ID, a.EnvID = env.AgentID, env.ID
		if a.ID == "" {
			a.ID = s.newID()
		}
		err = s.Store.Register(ctx, env, to, a)
		if errors.Is(err, ErrStale) {
			continue
		}
		if err != nil {
			return Registered{}, err
		}
		token, err := s.Tokens.IssueAgent(ctx, env.ID)
		if err != nil {
			return Registered{}, err
		}
		return Registered{Agent: a, AccessToken: token}, nil
	}
	return Registered{}, fmt.Errorf("agent: register %s: %w", envID, ErrStale)
}

// eligible decides whether env and job take a registration, and the
// state env moves to.
func eligible(env Env, job Job) (state.EnvState, error) {
	if env.JobID != job.ID || job.EnvID != env.ID || job.State != state.JobProvisioning {
		return "", ErrNotEligible
	}
	switch env.State {
	case state.EnvBound:
		// A registration repeated before acquire.
		return env.State, nil
	case state.EnvRequested, state.EnvProvisioning, state.EnvBooting:
		to, _, err := state.Env.Next(env.State, state.EnvRegistered)
		if err != nil {
			return "", ErrNotEligible
		}
		return to, nil
	}
	return "", ErrNotEligible
}

func notEligibleIfMissing(err error) error {
	if errors.Is(err, ErrNotFound) {
		return ErrNotEligible
	}
	return err
}

// Connect records that envID's agent connected. Repeating it changes
// nothing more (R8).
func (s *Service) Connect(ctx context.Context, envID string) error {
	return s.connected(ctx, envID, true)
}

// Disconnect records that envID's agent disconnected. It doesn't end the
// environment, and repeating it changes nothing more (R8).
func (s *Service) Disconnect(ctx context.Context, envID string) error {
	return s.connected(ctx, envID, false)
}

func (s *Service) connected(ctx context.Context, envID string, connected bool) error {
	env, err := s.Store.Env(ctx, envID)
	if err != nil {
		return err
	}
	if env.AgentID == "" {
		return ErrNotRegistered
	}
	return s.Store.Connected(ctx, env.AgentID, connected, s.now())
}

// Heartbeat records that envID's agent is alive, and returns when.
func (s *Service) Heartbeat(ctx context.Context, envID string) (time.Time, error) {
	at := s.now()
	return at, s.Store.Heartbeat(ctx, envID, at)
}

// Ping records that envID's agent asked for work. In acquire-job mode it
// pings only once its job is over, so a bound environment starts
// draining; in any other state the ping changes nothing. The caller tells
// the agent to disconnect either way.
func (s *Service) Ping(ctx context.Context, envID string) error {
	_, err := s.event(ctx, envID, state.EnvPing, nil)
	return err
}

// Stop starts draining envID. An environment already draining or ended
// stays as it is.
func (s *Service) Stop(ctx context.Context, envID string) error {
	_, err := s.event(ctx, envID, state.EnvStopRequested, nil)
	return err
}

// Terminate is an operator's stop of envID: it starts draining it, as
// Stop does, and returns it as the call left it. rcpt's receipt for that
// is committed with the transition, or, for an environment already
// draining or ended, which stays as it is, with a check that it hasn't
// moved since it was read.
func (s *Service) Terminate(ctx context.Context, envID string, rcpt func(Env) (idempotency.Write, error)) (Env, error) {
	return s.event(ctx, envID, state.EnvStopRequested, rcpt)
}

// Environment returns envID, read strongly.
func (s *Service) Environment(ctx context.Context, envID string) (Env, error) {
	return s.Store.Env(ctx, envID)
}

// Live returns every environment that hasn't ended, of queue queueID when
// it isn't empty, newest first.
func (s *Service) Live(ctx context.Context, queueID string) ([]Env, error) {
	envs, err := s.Store.Live(ctx, queueID)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(envs, func(a, b Env) int { return cmp.Compare(b.ID, a.ID) })
	return envs, nil
}

// event applies e to envID if its state takes e, rereading when the
// environment moves under it, and returns the environment as it left it.
// rcpt, when it isn't nil, is the receipt to commit for that.
func (s *Service) event(ctx context.Context, envID string, e state.EnvEvent, rcpt func(Env) (idempotency.Write, error)) (Env, error) {
	for range attempts {
		env, err := s.Store.Env(ctx, envID)
		if err != nil {
			return Env{}, err
		}
		to, _, err := state.Env.Next(env.State, e)
		var illegal *state.ErrIllegalTransition
		unchanged := errors.As(err, &illegal) || to == env.State
		if !unchanged && err != nil {
			return Env{}, err
		}
		out := env
		if !unchanged {
			out.State, out.Version = to, env.Version.Next()
		}
		var w idempotency.Write
		if rcpt != nil {
			if w, err = rcpt(out); err != nil {
				return Env{}, err
			}
		}
		switch {
		case unchanged && w == nil:
			return out, nil
		case unchanged:
			err = s.Store.Unchanged(ctx, env, w)
		default:
			err = s.Store.Transition(ctx, env, to, w)
		}
		if !errors.Is(err, ErrStale) {
			return out, err
		}
	}
	return Env{}, fmt.Errorf("agent: %s on %s: %w", e, envID, ErrStale)
}
