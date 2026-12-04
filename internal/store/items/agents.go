package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Agents keeps environments' agents in the table: agent.Store.
type Agents struct {
	Table *store.Table
}

var _ agent.Store = Agents{}

// Env implements agent.Store, with a strongly consistent read.
func (a Agents) Env(ctx context.Context, id string) (agent.Env, error) {
	it, err := a.Table.Get(ctx, EnvironmentKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return agent.Env{}, fmt.Errorf("environment %s: %w", id, agent.ErrNotFound)
	}
	if err != nil {
		return agent.Env{}, err
	}
	e, err := Decode[Environment](it)
	if err != nil {
		return agent.Env{}, err
	}
	return agent.Env{ID: e.ID, JobID: e.JobID, State: e.State, Version: e.Version, AgentID: e.AgentID}, nil
}

// Job implements agent.Store, with a strongly consistent read.
func (a Agents) Job(ctx context.Context, id string) (agent.Job, error) {
	it, err := a.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return agent.Job{}, fmt.Errorf("job %s: %w", id, agent.ErrNotFound)
	}
	if err != nil {
		return agent.Job{}, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return agent.Job{}, err
	}
	return agent.Job{ID: j.ID, EnvID: j.EnvID, State: j.State}, nil
}

// Register implements agent.Store in one transaction: the environment's
// update, conditioned on its version, and the agent item's registration
// attributes, leaving its connection attributes as they are.
func (a Agents) Register(ctx context.Context, env agent.Env, to state.EnvState, ag agent.Agent) error {
	version := expression.Name(store.VersionAttribute)
	envUpdate := expression.Set(expression.Name("agent_id"), expression.Value(ag.ID))
	if to != env.State {
		envUpdate = a.Table.Deadlines(envUpdate.Set(expression.Name("state"), expression.Value(to)).
			Set(version, expression.Value(env.Version.Next())), state.EntityEnvironment, state.Env.Timers(env.State, to))
	}
	agentUpdate := expression.Set(expression.Name("id"), expression.Value(ag.ID)).
		Set(expression.Name("env_id"), expression.Value(ag.EnvID)).
		Set(version, expression.IfNotExists(version, expression.Value(state.First))).
		Set(expression.Name("connected"), expression.IfNotExists(expression.Name("connected"), expression.Value(false)))
	for name, v := range map[string]any{
		"name": ag.Name, "hostname": ag.Hostname, "os": ag.OS, "arch": ag.Arch,
		"agent_version": ag.AgentVersion, "build": ag.Build, "meta_data": ag.MetaData, "features": ag.Features,
	} {
		agentUpdate = agentUpdate.Set(expression.Name(name), expression.Value(v))
	}
	tx := new(store.Tx).
		Update(EnvironmentKey(env.ID), envUpdate, version.Equal(expression.Value(env.Version))).
		Update(AgentKey(ag.ID), agentUpdate,
			expression.AttributeNotExists(expression.Name("pk")).Or(expression.Name("env_id").Equal(expression.Value(ag.EnvID))))
	err := a.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && (txErr.Code == store.CodeConditionalCheckFailed || txErr.Retryable()) {
		return fmt.Errorf("environment %s: %w", env.ID, agent.ErrStale)
	}
	return err
}

// Transition implements agent.Store.
func (a Agents) Transition(ctx context.Context, env agent.Env, to state.EnvState) error {
	_, err := a.Table.Transition(ctx, EnvironmentKey(env.ID), env.Version, func(m *store.Mutation) {
		m.Update = a.Table.Deadlines(expression.Set(expression.Name("state"), expression.Value(to)),
			state.EntityEnvironment, state.Env.Timers(env.State, to))
	})
	var stale store.ErrStale
	if errors.As(err, &stale) {
		return fmt.Errorf("environment %s: %w", env.ID, agent.ErrStale)
	}
	return err
}

// Connected implements agent.Store. The write is deliberately
// unconditioned and leaves the agent item's version alone: connection
// isn't a state the reactor acts on (docs/data-model.md).
func (a Agents) Connected(ctx context.Context, agentID string, connected bool, at time.Time) error {
	when := "disconnected_at"
	if connected {
		when = "connected_at"
	}
	_, err := a.Table.Update(ctx, AgentKey(agentID),
		expression.Set(expression.Name("connected"), expression.Value(connected)).
			Set(expression.Name(when), expression.Value(Time(at))),
		expression.ConditionBuilder{})
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("agent %s: %w", agentID, agent.ErrNotFound)
	}
	return err
}

// Heartbeat implements agent.Store. It leaves the environment's version
// alone, so a heartbeat never races a state transition (docs/data-model.md).
// While the environment is bound, the same write arms its heartbeat loss
// deadline again from now, which moves the deadline's epoch on, so the
// timer the last heartbeat armed is dropped when it arrives
// (docs/adr/0003-events-and-deadlines.md); in any other state, where the
// deadline doesn't apply, it records the heartbeat alone.
func (a Agents) Heartbeat(ctx context.Context, envID string, at time.Time) error {
	// Rearm adds to the update it is given, so the plain update is built
	// afresh.
	set := func() expression.UpdateBuilder {
		return expression.Set(expression.Name("heartbeat_at"), expression.Value(Time(at)))
	}
	if renewed, ok := a.Table.Rearm(set(), state.HeartbeatLossTimer); ok {
		_, err := a.Table.Update(ctx, EnvironmentKey(envID), renewed, expression.Name("state").Equal(expression.Value(state.EnvBound)))
		var cond *store.ConditionError
		if !errors.As(err, &cond) {
			return heartbeatErr(envID, err)
		}
	}
	_, err := a.Table.Update(ctx, EnvironmentKey(envID), set(), expression.ConditionBuilder{})
	return heartbeatErr(envID, err)
}

func heartbeatErr(envID string, err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("environment %s: %w", envID, agent.ErrNotFound)
	}
	return err
}
