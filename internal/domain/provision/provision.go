// Package provision holds the use cases that give each runnable job an
// environment and take it away again (docs/adr/0002-execution-model.md,
// docs/adr/0003-events-and-deadlines.md). The reactor calls them from the
// table's stream; none of them polls (R17, R23).
//
// A scheduling pass serves a runnable job (internal/scheduler):
// ReserveRound takes a slot under the global limit, moves the job to
// provisioning and creates its environment requested, in one transaction
// (R11, R12), or leaves the job runnable when the limit is reached (R14).
// The environment is requested: Launch provisions it. The job ends, or
// the backend reports the environment exited or lost: the environment
// drains, and Teardown terminates it. The backend reports it terminated
// or failed: Observe ends it, which releases its slot in the same
// transaction (R1), and the end schedules passes for its queue and for
// every queue the limit turned away. An environment that failed after
// the backend accepted it is terminated, to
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
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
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
	// runnable until one does (internal/domain/targeting), and ClusterID
	// the cluster whose queues it waits for.
	Unplaced  bool
	ClusterID string
	// RetryOf is the job this attempt retries, if it is a retry.
	RetryOf string
	// Group is its step's concurrency group, empty for none.
	Group string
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
	// Spend is the spending its reservation counted, which its end
	// replaces with its actual cost; zero for an environment reserved
	// with no price.
	Spend spending.Reservation
	// Registered is set once an agent has registered with it, in the
	// same write that bound it, so Registered has withdrawn its
	// acquisition token.
	Registered bool
	// AcquireBy is when its acquire window falls due; zero when none is
	// armed.
	AcquireBy time.Time
	// Refusals counts the launches its backend refused for now.
	Refusals int
	// Retry is its launch retry, armed while it is requested and its
	// backend refused it for now; Retry.Due is zero when none is armed.
	Retry state.Deadline
}

// Store keeps jobs and environments.
type Store interface {
	// Job and Env return an error wrapping ErrNotFound when there is none.
	Job(ctx context.Context, id string) (Job, error)
	Env(ctx context.Context, id string) (Env, error)
	// BuildState returns build id's state, or an error wrapping
	// ErrNotFound when there is none.
	BuildState(ctx context.Context, id string) (state.BuildState, error)
	// Queue returns queue id, whose template an environment on it is
	// provisioned from, or an error wrapping ErrNotFound when there is
	// none.
	Queue(ctx context.Context, id string) (config.Queue, error)
	// Reserve takes a slot under every limit that applies to j, its
	// queue's, its pipeline's and the global one, moves j from runnable
	// to provisioning with env's ID, and creates env requested holding
	// those slots, in one write. It fails with an error wrapping ErrLimit
	// and a *capacity.LimitReached naming the limit when one is reached,
	// and with ErrStale when j moved or env exists. One of those limits
	// is the month's spending limit, which the same write checks before
	// adding env.Spend's estimate to the month's spending. The same write counts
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
	// it holds, in one write conditioned on env's version. The same write
	// settles env's job, conditioned on the job's version:
	//   - one still provisioning for env goes back to runnable, counting
	//     env against GiveUpAfter when env reached provisioning, and is
	//     given up lost at the GiveUpAfter-th;
	//   - one env holds acquired or running is lost, exit status -1, as
	//     its environment is gone (docs/adr/0002-execution-model.md, "The
	//     lost rule").
	// It fails with ErrStale when env moved, and with ErrJobMoved when
	// env's job moved after End read it.
	End(ctx context.Context, env Env, to state.EnvState) error
	// Unplace moves runnable j to waiting, unplaced with reason, in one
	// write conditioned on j's version: j leaves its queue's runnable
	// count and the runnable indexes, and is marked unplaced in its
	// cluster, so targeting places it when a queue matches its agents
	// rules (internal/domain/targeting). It fails with ErrStale when j
	// moved.
	Unplace(ctx context.Context, j Job, reason string) error
	// Wait records that queue has runnable jobs the limit turned away,
	// so the end of an environment schedules it again.
	Wait(ctx context.Context, queue string) error
	// Refused records that env's backend refused it for now: in one
	// write conditioned on env's version, it counts the refusal and arms
	// env's launch retry, due at. It fails with ErrStale when env moved.
	Refused(ctx context.Context, env Env, at time.Time) error
	// Relaunch fires env's launch retry, which env holds armed: in one
	// write conditioned on env's version, it disarms the retry, which is
	// the change the reactor launches env again on. It fails with
	// ErrStale when env moved.
	Relaunch(ctx context.Context, env Env) error
	// Backoff records that queue's backend refuses new environments
	// until then, unless a backoff recorded earlier still holds at now,
	// so a refusal delivered again writes nothing. A queue that no longer
	// exists records nothing.
	Backoff(ctx context.Context, queue string, until, now time.Time) error
}

// Credentials publishes an environment's acquisition token where only the
// environment can read it, and returns the reference the backend passes
// on (docs/security.md, "Acquisition token"). Withdraw deletes what
// Bootstrap published; withdrawing a token already gone succeeds, and a
// withdrawal the parameter store refused for its rate fails with an error
// wrapping ErrThrottled.
type Credentials interface {
	Bootstrap(ctx context.Context, envID, jobID string) (ref string, err error)
	Withdraw(ctx context.Context, envID string) error
}

// Tokens revokes the tokens of a job that reached its outcome, and those
// an environment holds once it is gone: creds.Service.
type Tokens interface {
	RevokeJobToken(ctx context.Context, envID, jobID string) error
	RevokeAgentToken(ctx context.Context, envID string) error
}

// GiveUpAfter is how many environments that reached provisioning may end
// before their job is acquired before the job is given up as lost, so a
// template that can never boot can't loop forever
// (docs/adr/0002-execution-model.md).
const GiveUpAfter = 3

// MaxRefusals bounds how often the backend may refuse to launch an
// environment that holds no acquire window, whose window would otherwise
// bound its retries, before it fails for want of capacity.
const MaxRefusals = 20

// MinRetry is the least time a launch the backend refused for now waits
// before it is tried again, so a refusal with no RetryAfter isn't retried
// at once.
const MinRetry = time.Second

// GiveUpSignalReason is the signal reason of a job given up: the one
// Buildkite's retry rules match for an error in the infrastructure a job
// runs on
// (https://buildkite.com/docs/pipelines/configure/retry#automatic-retry-attributes).
const GiveUpSignalReason = "stack_error"

// The use cases' errors.
var (
	// ErrQueueGone means a job's queue no longer exists, so the job was
	// returned to waiting for a queue instead of reserved.
	ErrQueueGone = errors.New("provision: the job's queue no longer exists")
	ErrNotFound  = errors.New("provision: not found")
	ErrStale     = errors.New("provision: changed")
	// ErrJobMoved is a write that read a job another writer has since
	// moved: unlike ErrStale, the write still has to happen, against the
	// job's new state.
	ErrJobMoved = errors.New("provision: the job changed")
	ErrLimit    = errors.New("provision: an environment limit is reached")
	ErrRound    = errors.New("provision: a later round served the pipeline")
	ErrConflict = errors.New("provision: other writes kept conflicting with the reservation")
	// ErrThrottled is a withdrawal the parameter store refused for its
	// rate. The token's revocation doesn't depend on it, so the use cases
	// leave the parameter to TokenSweep rather than fail.
	ErrThrottled = errors.New("provision: the parameter store throttled the withdrawal")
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
	// Prices prices each queue's template for the spending estimate; a
	// nil table prices every environment at nothing.
	Prices spending.PriceTable
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// Jitter returns how much later than a refusal's RetryAfter its
	// queue's backoff ends, so the queues a refusal pauses don't all
	// resume at once; up to a quarter of it more when nil.
	Jitter func(retryAfter time.Duration) time.Duration
	// Log records each launch the backend refuses, and what became of the
	// environment; nothing when nil.
	Log *slog.Logger
}

func (p *Provisioner) log() *slog.Logger {
	if p.Log != nil {
		return p.Log
	}
	return slog.New(slog.DiscardHandler)
}

func (p *Provisioner) jitter(d time.Duration) time.Duration {
	if p.Jitter != nil {
		return p.Jitter(d)
	}
	return rand.N(d/4 + 1)
}

func (p *Provisioner) now() time.Time {
	if p.Now == nil {
		return time.Now()
	}
	return p.Now()
}

// ReserveRound reserves an environment for j as round of its queue, as a
// scheduling pass does (docs/adr/0005-capacity-and-scheduling.md,
// "Fairness"). It returns what Store.Reserve returns.
func (p *Provisioner) ReserveRound(ctx context.Context, j Job, round uint64) error {
	return p.reserve(ctx, j, round)
}

// reserve reserves an environment for j. When the limit refuses, it
// records j's queue as waiting, so a released slot finds it, and returns
// ErrLimit; when j moved, it returns ErrStale. When j's queue no longer
// exists, j waits unplaced for a queue instead, and the error wraps
// ErrQueueGone as well as ErrStale.
func (p *Provisioner) reserve(ctx context.Context, j Job, round uint64) error {
	var q *config.Queue
	if j.QueueID != "" {
		got, err := p.Store.Queue(ctx, j.QueueID)
		if errors.Is(err, ErrNotFound) {
			return p.unplace(ctx, j)
		}
		if err != nil {
			return err
		}
		q = &got
	}
	spend, err := p.price(ctx, q)
	if err != nil {
		return err
	}
	env := Env{
		ID: p.NewID(), JobID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.EnvRequested, Version: state.First,
		Holds: capacity.Holds(j.QueueID, j.PipelineID), Spend: spend,
	}
	err = p.Store.Reserve(ctx, j, env, round)
	if errors.Is(err, ErrLimit) {
		if err := p.Store.Wait(ctx, j.QueueID); err != nil {
			return err
		}
	}
	return err
}

// unplace returns runnable j, whose queue no longer exists, to waiting
// for a queue its agents rules match, so no scheduling pass reserves it
// again, and returns an error wrapping ErrStale and ErrQueueGone, as j
// is no longer the runnable job the caller read.
func (p *Provisioner) unplace(ctx context.Context, j Job) error {
	if err := p.Store.Unplace(ctx, j, fmt.Sprintf("queue %s no longer exists", j.QueueID)); err != nil {
		return err
	}
	return fmt.Errorf("job %s: queue %s: %w", j.ID, j.QueueID, errors.Join(ErrStale, ErrQueueGone))
}

// price is the spending an environment on queue q reserves: q's hourly
// price for its expected duration, or nothing for a job with no queue. No
// step-key durations are recorded yet, so the queue's default is the
// expectation, and a job's timeout is set only when it is acquired, so it
// doesn't cut it (docs/adr/0005-capacity-and-scheduling.md, "Spending").
func (p *Provisioner) price(ctx context.Context, q *config.Queue) (spending.Reservation, error) {
	now := p.now()
	if p.Prices == nil || q == nil {
		return spending.Reserve(now, 0, spending.Expectation{}), nil
	}
	hourly, err := p.Prices.HourlyMicros(ctx, *q)
	if err != nil {
		return spending.Reservation{}, fmt.Errorf("provision: pricing queue %s: %w", q.ID, err)
	}
	return spending.Reserve(now, hourly, spending.Expectation{Default: time.Duration(q.Template.ExpectedMinutes) * time.Minute}), nil
}

// Launch provisions environment id if it is still requested, from its
// queue's template (targeting.EnvSpecFor). An environment whose queue no
// longer exists fails as one the backend refused does, and its job waits
// unplaced for a queue instead of becoming runnable again. A backend
// that refuses outright, with a CapacityError that isn't retryable, fails
// the environment, which releases its slot and returns its job to
// runnable. A refusal for now, a retryable CapacityError, records its
// queue's backoff, so scheduling passes reserve nothing more for the
// queue until the backend takes requests again, and keeps the
// environment requested, holding its capacity, with its launch retry
// armed for when the backoff ends; RetryLaunch fires it
// (docs/adr/0005-capacity-and-scheduling.md, "Fairness", check 4). A
// refusal whose retry would fall at or after the environment's acquire
// window, or the MaxRefusals-th of one with no window, fails it as an
// outright refusal does. While its launch retry is armed, Launch leaves
// the environment to it, so a record delivered again asks the backend
// nothing. Any other error fails the call, so the record
// is retried: Provision is idempotent by environment ID (R19). An
// environment drained
// before the backend was asked is left to Teardown, which ends it. Nor is
// the backend asked for a job that has ended, or whose build is canceling
// or has ended, read just before asking: the job's cancellation reaches
// its environment through separate records, JobEnded's or the build's
// CancelJobs effect's, which may come after this one, and an instance
// launched meanwhile would be terminated within seconds. That narrows the
// window to a cancellation landing between the read and the backend's
// answer. Such an environment stays requested, for JobEnded to drain once
// the job ends, or its acquire window if it never does. When the
// environment was drained or ended while the backend was creating it,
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
	if env.State == state.EnvBound && env.Ref == "" {
		return p.recordRef(ctx, env)
	}
	if env.State != state.EnvRequested || !env.Retry.Due.IsZero() {
		// An armed launch retry launches it when it fires.
		return nil
	}
	q, err := p.Store.Queue(ctx, env.QueueID)
	if errors.Is(err, ErrNotFound) {
		// No queue to provision from: fail the environment, as a
		// backend refusing it would, and return its job, runnable again,
		// to waiting for a queue, so no pass reserves it again.
		if err := p.ignoreStale(p.end(ctx, env, state.EnvCapacityExhausted)); err != nil {
			return err
		}
		j, err := p.Store.Job(ctx, env.JobID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if j.State != state.JobRunnable || j.QueueID != env.QueueID {
			return nil
		}
		if err := p.unplace(ctx, j); !errors.Is(err, ErrQueueGone) {
			return p.ignoreStale(err)
		}
		return nil
	}
	if err != nil {
		return err
	}
	ref, err := p.Credentials.Bootstrap(ctx, env.ID, env.JobID)
	if err != nil {
		return err
	}
	if env, err = p.Store.Env(ctx, id); err != nil {
		return err
	}
	if state.Env.Terminal(env.State) {
		return p.Gone(ctx, env)
	}
	if env.State != state.EnvRequested || !env.Retry.Due.IsZero() {
		// Drained before the backend was asked, which Teardown ends, or
		// refused by a Launch running alongside, whose retry launches it.
		return nil
	}
	if ending, err := p.ending(ctx, env.JobID); err != nil || ending {
		return err
	}
	spec := targeting.EnvSpecFor(q, targeting.Job{ID: env.JobID, EnvID: env.ID, Deadline: p.now().Add(p.Lifetime)})
	spec.Endpoint, spec.BootstrapCredential, spec.Attempt = p.Endpoint, ref, env.Refusals
	h, err := p.Backend.Provision(ctx, spec)
	var capacityErr *exec.CapacityError
	if errors.As(err, &capacityErr) {
		if !capacityErr.Retryable {
			return p.ignoreStale(p.end(ctx, env, state.EnvCapacityExhausted))
		}
		return p.refused(ctx, env, capacityErr)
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
	if env.State == state.EnvBound {
		// Its agent registered first; the acceptance records the ref.
		return p.ignoreStale(p.apply(ctx, env, state.EnvProvisionAccepted, h.Ref))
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

// refused handles the backend refusing requested env for now, asking it
// to wait retryAfter: it records env's queue's backoff, then arms env's
// launch retry when the backoff ends, or fails env when the retry would
// come too late (Launch).
func (p *Provisioner) refused(ctx context.Context, env Env, refusal *exec.CapacityError) error {
	retryAfter := refusal.RetryAfter
	now := p.now()
	wait := max(retryAfter, MinRetry)
	at := now.Add(wait + p.jitter(wait))
	if retryAfter > 0 {
		if err := p.Store.Backoff(ctx, env.QueueID, at, now); err != nil {
			return err
		}
	}
	late := !env.AcquireBy.IsZero() && !at.Before(env.AcquireBy)
	attrs := []any{"env_id", env.ID, "job_id", env.JobID, "queue_id", env.QueueID, "refusals", env.Refusals + 1, "reason", refusal.Reason}
	if late || (env.AcquireBy.IsZero() && env.Refusals+1 >= MaxRefusals) {
		p.log().Warn("launch refused; failing the environment as capacity exhausted, its job runnable again", attrs...)
		return p.ignoreStale(p.end(ctx, env, state.EnvCapacityExhausted))
	}
	p.log().Info("launch refused; retrying", append(attrs, "retry_at", at)...)
	return p.ignoreStale(p.Store.Refused(ctx, env, at))
}

// RetryLaunch fires environment id's launch retry, armed at epoch
// (Launch): when the environment is still requested with that retry
// armed, it disarms the retry, and the reactor, seeing the retry fired,
// launches the environment again. Firing is a write, not a launch, as
// the timers that call it reach no backend. An environment that has left
// requested, or whose retry has moved past epoch, is left as it is.
func (p *Provisioner) RetryLaunch(ctx context.Context, id string, epoch int64) error {
	return retry(func() error {
		env, err := p.Store.Env(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if env.State != state.EnvRequested || env.Retry.Due.IsZero() || env.Retry.Epoch != epoch {
			return nil
		}
		return p.Store.Relaunch(ctx, env)
	})
}

// Relaunched reports whether a change from old to cur is the firing of
// the environment's launch retry (RetryLaunch), on which it is launched
// again: still requested, with the retry that was armed now disarmed.
func Relaunched(old, cur Env) bool {
	return old.State == state.EnvRequested && cur.State == state.EnvRequested &&
		!old.Retry.Due.IsZero() && cur.Retry.Due.IsZero()
}

// recordRef records the backend's ref on env, bound before a Launch that
// called Provision recorded the acceptance, as when recording it failed
// and the record is retried. Asking Provision again would republish the
// token its agent has used, so Describe answers instead.
func (p *Provisioner) recordRef(ctx context.Context, env Env) error {
	h, err := p.Backend.Describe(ctx, env.ID)
	if errors.Is(err, exec.ErrUnknown) {
		// Teardown asks again, and ends it if the backend still doesn't know it.
		return nil
	}
	if err != nil {
		return err
	}
	return p.ignoreStale(p.apply(ctx, env, state.EnvProvisionAccepted, h.Ref))
}

// Registered withdraws the acquisition token of environment id, whose
// agent has registered with it, so nothing can read it again. A throttled
// withdrawal is left to TokenSweep.
func (p *Provisioner) Registered(ctx context.Context, id string) error {
	return withdrawn(p.Credentials.Withdraw(ctx, id))
}

// Gone revokes every token environment env holds, which has terminated or
// failed (the environment's RevokeAgentToken effect), and withdraws its
// acquisition token unless Registered already did. Each runs whether or
// not the other failed, so an unreachable parameter store doesn't hold up
// the revocation; a throttled withdrawal is left to TokenSweep.
func (p *Provisioner) Gone(ctx context.Context, env Env) error {
	err := p.Tokens.RevokeAgentToken(ctx, env.ID)
	if env.Registered {
		return err
	}
	return errors.Join(err, withdrawn(p.Credentials.Withdraw(ctx, env.ID)))
}

// withdrawn is the outcome of a withdrawal: nil for one the parameter
// store throttled, whose parameter TokenSweep deletes once the
// environment has ended, and err otherwise.
func withdrawn(err error) error {
	if errors.Is(err, ErrThrottled) {
		return nil
	}
	return err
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

// JobEnded revokes the job tokens of job id, which has reached a terminal
// state (its RevokeJobToken effect), and drains its environment. An
// environment already draining or ended is left as it is.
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
	if err := p.Tokens.RevokeJobToken(ctx, j.EnvID, j.ID); err != nil {
		return err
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

// Expire applies e, an environment deadline that fired, to environment
// id: the acquire window, heartbeat loss and lifetime drain it, and the
// teardown grace records that it is still draining. An environment in a
// state e doesn't take, because a transition got there first, is left as
// it is.
func (p *Provisioner) Expire(ctx context.Context, id string, e state.EnvEvent) error {
	return retry(func() error {
		env, err := p.Store.Env(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, _, err := state.Env.Next(env.State, e); err != nil {
			return nil
		}
		return p.apply(ctx, env, e, "")
	})
}

// TerminateDraining terminates environment id again, its teardown grace
// having passed while it is still draining (the CallTerminate effect),
// and ends it once the backend no longer knows it, as when the backend's
// terminated event was lost. An environment no longer draining is left as
// it is. The grace's due time stays set until the environment ends, so the
// reconciler's sweep fires it again.
func (p *Provisioner) TerminateDraining(ctx context.Context, id string) error {
	return retry(func() error {
		env, err := p.Store.Env(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if env.State != state.EnvDraining {
			return nil
		}
		if err := p.Backend.Terminate(ctx, env.ID); err != nil {
			return err
		}
		_, err = p.Backend.Describe(ctx, env.ID)
		if errors.Is(err, exec.ErrUnknown) {
			return p.apply(ctx, env, state.EnvTerminateConfirmed, "")
		}
		return err
	})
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
// read and its write, ErrStale or ErrJobMoved, since f's change still
// applies to the new state. When the state keeps moving it gives up with
// an error that is neither, so the record carrying the change is
// delivered again.
func retry(f func() error) error {
	var err error
	for range attempts {
		if err = f(); !errors.Is(err, ErrStale) && !errors.Is(err, ErrJobMoved) {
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

// ending reports whether job id has ended or is about to, its build
// canceling or ended, so it needs no environment.
func (p *Provisioner) ending(ctx context.Context, id string) (bool, error) {
	j, err := p.Store.Job(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if state.Job.Terminal(j.State) {
		return true, nil
	}
	if j.BuildID == "" {
		return false, nil
	}
	b, err := p.Store.BuildState(ctx, j.BuildID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return b == state.BuildCanceling || state.Build.Terminal(b), nil
}

// ignoreStale treats a write another delivery got to first as done.
func (p *Provisioner) ignoreStale(err error) error {
	if errors.Is(err, ErrStale) {
		return nil
	}
	return err
}
