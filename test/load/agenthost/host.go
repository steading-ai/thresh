// Package agenthost runs the load suite's synthetic agents on this
// machine for a deployment in AWS, whose fake backend provisions
// environments that run nothing (docs/development.md, "AWS"). It finds
// the environments the deployment provisions on the suite's queues by
// polling the native API, and starts one agent for each through the
// synthetic backend's own Driver (internal/exec/synthetic), so the
// agents and the behaviours their jobs' commands select are those the
// local stack's load driver runs. It stops an agent once its environment
// has ended, as the synthetic backend's terminate does locally.
//
// It polls ListEnvironments, one list for each of the run's queues,
// rather than following WatchEvents: the live environments cover every
// build, retries included, with no stream to hold or resume, and an
// environment is listed once it is booting, which is when its
// acquisition token is published. A stream held through the run would
// hold one of the deployment's few Lambda executions for its whole
// length.
package agenthost

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/exec"
)

// Env is what the host reads of an environment.
type Env struct {
	ID, JobID, QueueID string
	State              threshv1.EnvironmentState
}

// Environments reads the deployment's environments.
type Environments interface {
	// Live lists every environment that hasn't ended.
	Live(ctx context.Context) ([]Env, error)
	// Ended reports whether the environment has ended, or is unknown.
	Ended(ctx context.Context, id string) (bool, error)
}

// Driver runs the agents: a *synthetic.Driver.
type Driver interface {
	Provision(spec exec.EnvSpec) (exec.Handle, error)
	Terminate(id string)
	Next(ctx context.Context, limit int) []exec.Event
}

// Host starts an agent for each environment the deployment provisions on
// its queues, once each, and stops it once the environment has ended.
type Host struct {
	Envs   Environments
	Driver Driver
	// Queues are the keys of the queues whose environments it hosts, by
	// queue ID.
	Queues map[string]string
	// Endpoint is the /v3 URL the agents speak to.
	Endpoint string
	// Every is how often it lists the environments.
	Every   time.Duration
	Retrier *Retrier
	Log     *slog.Logger
	// Failed, when set, is called with each environment the driver
	// couldn't start an agent in, such as one whose token it couldn't
	// read.
	Failed func(exec.Event)

	// started are the environments it started an agent for, and stopped
	// those it has seen end.
	started, stopped map[string]bool
}

// Run polls until ctx is done, and returns nil then; it returns early
// only when a call fails in a way no retry can change, such as a token
// the API refuses.
func (h *Host) Run(ctx context.Context) error {
	go h.drain(ctx)
	for {
		err := h.Tick(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil && Reason(err) == "":
			return err
		case err != nil:
			h.Log.Warn("listing the environments", "error", err.Error())
		}
		t := time.NewTimer(h.Every)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
	}
}

// Tick lists the live environments once, starts an agent for each booting
// one of its queues it hasn't started, and stops each it started that is
// no longer listed and has ended.
func (h *Host) Tick(ctx context.Context) error {
	if h.started == nil {
		h.started, h.stopped = map[string]bool{}, map[string]bool{}
	}
	var live []Env
	err := h.Retrier.Do(ctx, "ListEnvironments", func(ctx context.Context) (err error) {
		live, err = h.Envs.Live(ctx)
		return err
	})
	if err != nil {
		return err
	}
	listed := map[string]bool{}
	for _, env := range live {
		key, ok := h.Queues[env.QueueID]
		if !ok {
			continue
		}
		listed[env.ID] = true
		if h.started[env.ID] || env.State != threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING {
			continue
		}
		spec := exec.EnvSpec{ID: env.ID, JobID: env.JobID, Queue: key, Endpoint: h.Endpoint, BootstrapCredential: acquisition.Name(env.ID)}
		if _, err := h.Driver.Provision(spec); err != nil {
			// The next tick tries again: the environment stays booting
			// until an agent registers from it.
			h.Log.Warn("starting an agent", "env_id", env.ID, "error", err.Error())
			continue
		}
		h.started[env.ID] = true
	}
	for id := range h.started {
		if listed[id] || h.stopped[id] {
			continue
		}
		var ended bool
		err := h.Retrier.Do(ctx, "GetEnvironment", func(ctx context.Context) (err error) {
			ended, err = h.Envs.Ended(ctx, id)
			return err
		})
		if err != nil {
			return err
		}
		if ended {
			h.Driver.Terminate(id)
			h.stopped[id] = true
		}
	}
	return nil
}

// drain reads the driver's reports, which no backend reads here: it
// logs an agent that exited other than 0, and hands Failed an
// environment that failed.
func (h *Host) drain(ctx context.Context) {
	for ctx.Err() == nil {
		for _, ev := range h.Driver.Next(ctx, 100) {
			switch {
			case ev.Kind == exec.Failed:
				h.Log.Warn("environment failed", "env_id", ev.EnvID, "reason", ev.Reason)
				if h.Failed != nil {
					h.Failed(ev)
				}
			case ev.Kind == exec.Exited && ev.Code != 0:
				h.Log.Info("agent exited", "env_id", ev.EnvID, "code", ev.Code, "reason", ev.Reason)
			}
		}
	}
}

// Native reads environments through the native API's operator service,
// with a token that may operate.
type Native struct {
	Ops threshv1connect.OperatorServiceClient
	// As returns ctx carrying the token.
	As func(ctx context.Context) context.Context
	// Queues are the IDs of the queues whose environments Live lists, so
	// it reads the run's environments alone, however many others the
	// deployment holds.
	Queues []string
}

// Live implements Environments, reading every page of each queue's live
// environments.
func (n Native) Live(ctx context.Context) ([]Env, error) {
	var out []Env
	for _, q := range n.Queues {
		page := ""
		for {
			res, err := n.Ops.ListEnvironments(n.As(ctx), &threshv1.ListEnvironmentsRequest{QueueId: q, Live: true, PageSize: 100, PageToken: page})
			if err != nil {
				return nil, err
			}
			for _, e := range res.GetEnvironments() {
				out = append(out, Env{ID: e.GetEnvironmentId(), JobID: e.GetJobId(), QueueID: e.GetQueueId(), State: e.GetState()})
			}
			if page = res.GetNextPageToken(); page == "" {
				break
			}
		}
	}
	return out, nil
}

// Ended implements Environments: an environment terminated, failed or
// not found has ended.
func (n Native) Ended(ctx context.Context, id string) (bool, error) {
	res, err := n.Ops.GetEnvironment(n.As(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: id})
	var ce *connect.Error
	if errors.As(err, &ce) && ce.Code() == connect.CodeNotFound {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch res.GetEnvironment().GetState() {
	case threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED, threshv1.EnvironmentState_ENVIRONMENT_STATE_FAILED:
		return true, nil
	}
	return false, nil
}

// Resolver reads acquisition tokens from Parameter Store through r,
// retrying a throttled read: the synthetic Driver's Resolver.
type Resolver struct {
	Reader  *acquisition.Reader
	Retrier *Retrier
}

// Resolve reads the parameter named ref.
func (r Resolver) Resolve(ctx context.Context, ref string) (string, error) {
	var token string
	err := r.Retrier.Do(ctx, "ssm:GetParameter", func(ctx context.Context) (err error) {
		token, err = r.Reader.Resolve(ctx, ref)
		return err
	})
	return token, err
}
