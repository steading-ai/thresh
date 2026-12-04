// Package provision holds the use cases that give each runnable job an
// environment and take it away again (docs/adr/0002-execution-model.md,
// docs/adr/0003-events-and-deadlines.md). The reactor calls them from the
// table's stream; none of them polls (R17, R23).
//
// A job becomes runnable: Reserve takes a slot under the global limit,
// moves the job to provisioning and creates its environment requested, in
// one transaction (R11, R12), or leaves the job runnable when the limit is
// reached (R14). The environment is requested: Launch provisions it. The
// job ends, or the backend reports the environment exited or lost: the
// environment drains, and Teardown terminates it. The backend reports it
// terminated or failed: Observe ends it, which releases its slot in the
// same transaction (R1), and the end lets Fill reserve for the next
// runnable job, of its queue or of a queue the limit turned away. An
// environment that failed after the backend accepted it is terminated, to
// reclaim anything half-created.
//
// Every use case reads what it changes and conditions its write on the
// version it read, so a record delivered twice changes nothing the second
// time (R20).
package provision

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec"
)

// Job is what the use cases read of a job attempt.
type Job struct {
	ID         string
	BuildID    string
	QueueID    string
	PipelineID string
	State      state.JobState
	Version    state.Version
	EnvID      string
	// Unplaced is a job no queue matched yet, which never becomes
	// runnable until one does (internal/domain/targeting).
	Unplaced bool
}

// Env is what the use cases read of an environment.
type Env struct {
	ID         string
	JobID      string
	QueueID    string
	PipelineID string
	State      state.EnvState
	Version    state.Version
	// Ref is the backend's handle on it, recorded once the backend
	// accepted it; empty before.
	Ref string
	// Holds are the counters its reservation took, which its end gives
	// back.
	Holds []capacity.Key
}

// Store keeps jobs and environments.
type Store interface {
	// Job and Env return an error wrapping ErrNotFound when there is none.
	Job(ctx context.Context, id string) (Job, error)
	Env(ctx context.Context, id string) (Env, error)
	// Runnable returns up to n of queue's runnable jobs, first to be
	// served first.
	Runnable(ctx context.Context, queue string, n int) ([]Job, error)
	// Reserve takes a slot under every limit that applies to j, its
	// queue's, its pipeline's and the global one, moves j from runnable
	// to provisioning with env's ID, and creates env requested holding
	// those slots, in one write. It fails with an error wrapping ErrLimit
	// and a *capacity.LimitReached naming the limit when one is reached,
	// and with ErrStale when j moved or env exists. The same write counts
	// env in j's pipeline's fair share of its queue and, when round isn't
	// zero, counts a round of the queue and records it as the round that
	// served the pipeline; it fails with ErrRound when a later round
	// already served it (docs/adr/0005-capacity-and-scheduling.md,
	// "Fairness"). Round zero is a reservation made outside a scheduling
	// pass. It fails with ErrConflict when other writes kept conflicting
	// with it.
	Reserve(ctx context.Context, j Job, env Env, round uint64) error
	// Transition moves env to state to, conditioned on its version, and
	// records ref, the backend's handle, when it isn't empty. It fails
	// with ErrStale when env moved.
	Transition(ctx context.Context, env Env, to state.EnvState, ref string) error
	// End moves env to to, terminated or failed, and releases the slots
	// it holds, in one write conditioned on env's version; when env's job
	// is still provisioning for env, the same write moves the job back to
	// runnable. It fails with ErrStale when env moved.
	End(ctx context.Context, env Env, to state.EnvState) error
	// Wait records that queue has runnable jobs the limit turned away,
	// Waiting lists such queues, and Settle forgets queue.
	Wait(ctx context.Context, queue string) error
	Waiting(ctx context.Context) ([]string, error)
	Settle(ctx context.Context, queue string) error
}

// Credentials publishes an environment's acquisition token where only the
// environment can read it, and returns the reference the backend passes
// on (docs/security.md, "Acquisition token"). Withdraw deletes what
// Bootstrap published; withdrawing a token already gone succeeds.
type Credentials interface {
	Bootstrap(ctx context.Context, envID, jobID string) (ref string, err error)
	Withdraw(ctx context.Context, envID string) error
}

// Tokens revokes the tokens an environment holds once it is gone:
// creds.Service.
type Tokens interface {
	RevokeAgentToken(ctx context.Context, envID string) error
}

// The use cases' errors.
var (
	ErrNotFound = errors.New("provision: not found")
	ErrStale    = errors.New("provision: changed")
	ErrLimit    = errors.New("provision: an environment limit is reached")
	ErrRound    = errors.New("provision: a later round served the pipeline")
	ErrConflict = errors.New("provision: other writes kept conflicting with the reservation")
)

// Provisioner runs the use cases.
type Provisioner struct {
	Store       Store
	Backend     exec.Backend
	Credentials Credentials
	Tokens      Tokens
	// NewID returns a new environment ID.
	NewID func() string
	// Endpoint is the edge's /v3 URL, as an environment reaches it.
	Endpoint string
	// Lifetime bounds how long an environment may exist.
	Lifetime time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// Candidates is how many runnable jobs Fill tries before giving up on
	// a queue; 10 when zero.
	Candidates int
}

func (p *Provisioner) now() time.Time {
	if p.Now == nil {
		return time.Now()
	}
	return p.Now()
}

// Reserve reserves an environment for job id if it is runnable. A reached
// limit leaves it runnable for Fill (R14).
func (p *Provisioner) Reserve(ctx context.Context, id string) error {
	j, err := p.Store.Job(ctx, id)
	if err != nil {
		return err
	}
	if j.State != state.JobRunnable {
		return nil
	}
	err = p.reserve(ctx, j, 0)
	if errors.Is(err, ErrStale) || errors.Is(err, ErrLimit) {
		return nil
	}
	return err
}

// ReserveRound reserves an environment for j as round of its queue, as a
// scheduling pass does (docs/adr/0005-capacity-and-scheduling.md,
// "Fairness"). It returns what Store.Reserve returns.
func (p *Provisioner) ReserveRound(ctx context.Context, j Job, round uint64) error {
	return p.reserve(ctx, j, round)
}

// reserve reserves an environment for j. When the limit refuses, it
// records j's queue as waiting, so a released slot finds it, and returns
// ErrLimit; when j moved, it returns ErrStale.
func (p *Provisioner) reserve(ctx context.Context, j Job, round uint64) error {
	env := Env{
		ID: p.NewID(), JobID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.EnvRequested, Version: state.First,
		Holds: capacity.Holds(j.QueueID, j.PipelineID),
	}
	err := p.Store.Reserve(ctx, j, env, round)
	if errors.Is(err, ErrLimit) {
		if err := p.Store.Wait(ctx, j.QueueID); err != nil {
			return err
		}
	}
	return err
}

// Fill reserves one environment for the first runnable job that can still
// take one, as when an environment has ended and released its slot. It
// tries queue, the ended environment's, and then every queue the limit
// turned away, and forgets a waiting queue it finds with nothing runnable.
// The runnable index lags its writes, so a queue whose only job has just
// turned runnable can be forgotten; the reconciler's starvation check
// (docs/adr/0005-capacity-and-scheduling.md) finds such a job.
func (p *Provisioner) Fill(ctx context.Context, queue string) error {
	waiting, err := p.Store.Waiting(ctx)
	if err != nil {
		return err
	}
	queues := append([]string{queue}, slices.DeleteFunc(waiting, func(q string) bool { return q == queue })...)
	n := p.Candidates
	if n <= 0 {
		n = 10
	}
	for _, q := range queues {
		jobs, err := p.Store.Runnable(ctx, q, n)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			if err := p.Store.Settle(ctx, q); err != nil {
				return err
			}
			continue
		}
	jobs:
		for _, j := range jobs {
			// ErrStale is a job another reservation took, and a pipeline's
			// limit refuses only its own jobs: the next one may still fit.
			// The queue's limit refuses the rest of its jobs, and the
			// global limit every queue's.
			var reached *capacity.LimitReached
			switch err := p.reserve(ctx, j, 0); {
			case err == nil:
				return nil
			case errors.As(err, &reached) && reached.Key.Scope == capacity.ScopePipeline:
			case errors.As(err, &reached) && reached.Key.Scope == capacity.ScopeQueue:
				break jobs
			case errors.Is(err, ErrLimit):
				return nil
			case !errors.Is(err, ErrStale):
				return err
			}
		}
	}
	return nil
}

// Launch provisions environment id if it is still requested. A backend
// that refuses outright, with a CapacityError that isn't retryable, fails
// the environment, which releases its slot and returns its job to
// runnable. Any other error fails the call, so the record is retried:
// Provision is idempotent by environment ID (R19). An environment drained
// before the backend was asked is left to Teardown, which ends it. When
// the environment was drained or ended while the backend was creating it,
// Launch records the backend's ref on a draining one, so Teardown knows
// the backend has it, and terminates what the backend created. An
// environment that ended while its token was being published has its
// token withdrawn and revoked again, since Gone may have run before the
// token existed.
func (p *Provisioner) Launch(ctx context.Context, id string) error {
	env, err := p.Store.Env(ctx, id)
	if err != nil {
		return err
	}
	if env.State != state.EnvRequested {
		return nil
	}
	ref, err := p.Credentials.Bootstrap(ctx, env.ID, env.JobID)
	if err != nil {
		return err
	}
	if env, err = p.Store.Env(ctx, id); err != nil {
		return err
	}
	if state.Env.Terminal(env.State) {
		return p.Gone(ctx, env.ID)
	}
	if env.State != state.EnvRequested {
		// Drained before the backend was asked: Teardown ends it.
		return nil
	}
	h, err := p.Backend.Provision(ctx, exec.EnvSpec{
		ID: env.ID, JobID: env.JobID, Queue: env.QueueID, Endpoint: p.Endpoint,
		BootstrapCredential: ref, Deadline: p.now().Add(p.Lifetime),
	})
	var capacityErr *exec.CapacityError
	if errors.As(err, &capacityErr) && !capacityErr.Retryable {
		return p.ignoreStale(p.end(ctx, env, state.EnvCapacityExhausted))
	}
	if err != nil {
		return err
	}
	err = p.apply(ctx, env, state.EnvProvisionAccepted, h.Ref)
	if !errors.Is(err, ErrStale) {
		return err
	}
	if env, err = p.Store.Env(ctx, id); err != nil {
		return err
	}
	if env.State == state.EnvDraining {
		if err := p.ignoreStale(p.Store.Transition(ctx, env, state.EnvDraining, h.Ref)); err != nil {
			return err
		}
	}
	if env.State == state.EnvDraining || state.Env.Terminal(env.State) {
		return p.Backend.Terminate(ctx, env.ID)
	}
	return nil
}

// Registered withdraws the acquisition token of environment id, whose
// agent has registered with it, so nothing can read it again.
func (p *Provisioner) Registered(ctx context.Context, id string) error {
	return p.Credentials.Withdraw(ctx, id)
}

// Gone revokes every token environment id holds, which has terminated or
// failed (the environment's RevokeAgentToken effect), and withdraws its
// acquisition token. Each runs whether or not the other failed, so an
// unreachable parameter store doesn't hold up the revocation.
func (p *Provisioner) Gone(ctx context.Context, id string) error {
	return errors.Join(p.Tokens.RevokeAgentToken(ctx, id), p.Credentials.Withdraw(ctx, id))
}

// Reclaim terminates environment id, which failed after the backend
// accepted it, so nothing it half-created keeps running.
func (p *Provisioner) Reclaim(ctx context.Context, id string) error {
	return p.Backend.Terminate(ctx, id)
}

// Teardown terminates environment id if it is draining, and the
// backend's terminated event then ends it. It runs after Launch has
// returned, since both react to the environment's own records, in order.
// An environment with the backend's ref recorded is terminated. For one
// without, Teardown asks Describe: an environment the backend reports
// unknown was never created, no terminated event will come, and Teardown
// ends it here. That trusts Describe to know an environment as soon as
// Provision created it, in the one case a recorded ref doesn't cover: a
// Provision that failed after creating the environment.
func (p *Provisioner) Teardown(ctx context.Context, id string) error {
	return retry(func() error { return p.teardown(ctx, id) })
}

func (p *Provisioner) teardown(ctx context.Context, id string) error {
	env, err := p.Store.Env(ctx, id)
	if err != nil {
		return err
	}
	if env.State != state.EnvDraining {
		return nil
	}
	if env.Ref == "" {
		_, err := p.Backend.Describe(ctx, env.ID)
		if errors.Is(err, exec.ErrUnknown) {
			return p.apply(ctx, env, state.EnvTerminateConfirmed, "")
		}
		if err != nil {
			return err
		}
	}
	return p.Backend.Terminate(ctx, env.ID)
}

// JobEnded drains the environment of job id, which has reached a terminal
// state. An environment already draining or ended is left as it is.
func (p *Provisioner) JobEnded(ctx context.Context, id string) error {
	return retry(func() error { return p.jobEnded(ctx, id) })
}

func (p *Provisioner) jobEnded(ctx context.Context, id string) error {
	j, err := p.Store.Job(ctx, id)
	if err != nil {
		return err
	}
	if j.EnvID == "" {
		return nil
	}
	env, err := p.Store.Env(ctx, j.EnvID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, _, err := state.Env.Next(env.State, state.EnvJobEnded); err != nil {
		return nil
	}
	// A requested environment drains too, keeping its slot: Launch may be
	// creating it, and Teardown ends it once that is settled.
	return p.apply(ctx, env, state.EnvJobEnded, "")
}

// events maps the backend's events to the environment's.
var events = map[exec.EventKind]state.EnvEvent{
	exec.Launched:   state.EnvLaunched,
	exec.Running:    state.EnvRunning,
	exec.Exited:     state.EnvExited,
	exec.Lost:       state.EnvLost,
	exec.Failed:     state.EnvFailedEvent,
	exec.Terminated: state.EnvTerminateConfirmed,
}

// Observe records a backend event on its environment. The backend may
// report on an environment before Launch has recorded that it accepted
// it, so a requested environment is first moved to provisioning. An
// environment terminated without draining is first marked lost. An event
// its environment's state can't take, such as one arriving after the
// environment ended, is ignored.
func (p *Provisioner) Observe(ctx context.Context, ev exec.Event) error {
	e, ok := events[ev.Kind]
	if !ok {
		return nil
	}
	return retry(func() error { return p.observe(ctx, ev, e) })
}

func (p *Provisioner) observe(ctx context.Context, ev exec.Event, e state.EnvEvent) error {
	env, err := p.Store.Env(ctx, ev.EnvID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var before []state.EnvEvent
	if env.State == state.EnvRequested {
		before = append(before, state.EnvProvisionAccepted)
	}
	if e == state.EnvTerminateConfirmed && env.State != state.EnvDraining {
		before = append(before, state.EnvLost)
	}
	for _, b := range before {
		if env, err = p.step(ctx, env, b, ev.Ref); err != nil {
			return err
		}
	}
	if _, _, err := state.Env.Next(env.State, e); err != nil {
		return nil
	}
	return p.apply(ctx, env, e, ev.Ref)
}

// attempts bounds how often retry reads again.
const attempts = 5

// retry runs f again while another writer moves what f read between its
// read and its write, since f's change still applies to the new state.
// When the state keeps moving it gives up with an error that isn't
// ErrStale, so the record carrying the change is delivered again.
func retry(f func() error) error {
	var err error
	for range attempts {
		if err = f(); !errors.Is(err, ErrStale) {
			return err
		}
	}
	// %v, not %w: an error wrapping ErrStale would be taken as done.
	return fmt.Errorf("provision: still contended after %d attempts: %v", attempts, err)
}

// step applies e to env, if env's state can take it, and returns env as
// written.
func (p *Provisioner) step(ctx context.Context, env Env, e state.EnvEvent, ref string) (Env, error) {
	to, _, err := state.Env.Next(env.State, e)
	if err != nil {
		return env, nil
	}
	if err := p.Store.Transition(ctx, env, to, ref); err != nil {
		return env, err
	}
	env.State, env.Version = to, env.Version.Next()
	return env, nil
}

// apply applies e to env, ending it when e ends it.
func (p *Provisioner) apply(ctx context.Context, env Env, e state.EnvEvent, ref string) error {
	to, _, err := state.Env.Next(env.State, e)
	if err != nil {
		return err
	}
	if state.Env.Terminal(to) {
		return p.end(ctx, env, e)
	}
	return p.Store.Transition(ctx, env, to, ref)
}

// end ends env by e, which ends it, and releases its slot. An environment
// that ends before its job was acquired returns the job to runnable.
func (p *Provisioner) end(ctx context.Context, env Env, e state.EnvEvent) error {
	to, _, err := state.Env.Next(env.State, e)
	if err != nil {
		return err
	}
	return p.Store.End(ctx, env, to)
}

// ignoreStale treats a write another delivery got to first as done.
func (p *Provisioner) ignoreStale(err error) error {
	if errors.Is(err, ErrStale) {
		return nil
	}
	return err
}
