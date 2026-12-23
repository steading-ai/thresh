package items

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// GlobalCapacityKey is the key of the global capacity counter.
var GlobalCapacityKey = store.Key{PK: "CAPACITY#GLOBAL", SK: "COUNTER"}

// The runnable index's partition and the attribute names the reservation
// and release write.
const (
	runnableIndex = "runnable"
	inUse         = "in_use"
)

// operatorSet marks the global capacity counter whose limit the operator
// set (config.Service.SetGlobalLimits).
const operatorSet = "operator_set"

// EnsureGlobalCapacity creates the global capacity counter with limit, or
// sets the limit of the one there, until the operator sets the global
// limits. After that the counter keeps the operator's limit, so a
// starting function's default never overrides it.
//
// Every reservation and release holds the counter in a transaction, and a
// plain write that meets one fails with a TransactionConflictException,
// which the SDK doesn't retry. So it reads the counter first and writes
// only when it is missing or its limit is to change, leaving a counter
// that is already right alone; a write that conflicts anyway is tried
// again after capacityBackoff.
func EnsureGlobalCapacity(ctx context.Context, t *store.Table, limit int) error {
	return retryCapacityWrite(ctx, func() error { return ensureGlobalCapacity(ctx, t, limit) })
}

// retryCapacityWrite runs write, a plain write to a capacity counter, and
// runs it again after capacityBackoff while it meets a transaction holding
// the counter.
func retryCapacityWrite(ctx context.Context, write func() error) error {
	var err error
	for attempt := range capacityRetries + 1 {
		if attempt > 0 {
			if werr := capacityBackoff(ctx, attempt); werr != nil {
				return errors.Join(err, werr)
			}
		}
		if err = write(); !writeConflicted(err) {
			return err
		}
	}
	return err
}

// ensureGlobalCapacity is one attempt of EnsureGlobalCapacity.
func ensureGlobalCapacity(ctx context.Context, t *store.Table, limit int) error {
	it, err := t.Get(ctx, GlobalCapacityKey, true)
	switch {
	case errors.Is(err, store.ErrNotFound):
		err = t.Create(ctx, store.Item{
			"pk":    &types.AttributeValueMemberS{Value: GlobalCapacityKey.PK},
			"sk":    &types.AttributeValueMemberS{Value: GlobalCapacityKey.SK},
			inUse:   &types.AttributeValueMemberN{Value: "0"},
			"limit": &types.AttributeValueMemberN{Value: fmt.Sprint(limit)},
		})
		if !errors.Is(err, store.ErrExists) {
			return err
		}
		// Another function created it since the read: set its limit
		// below, under the same condition.
	case err != nil:
		return err
	case globalLimitHeld(it, limit):
		return nil
	}
	_, err = t.Update(ctx, GlobalCapacityKey, expression.Set(expression.Name("limit"), expression.Value(limit)),
		expression.AttributeNotExists(expression.Name(operatorSet)).And(
			expression.AttributeNotExists(expression.Name("limit")).Or(expression.Name("limit").NotEqual(expression.Value(limit)))))
	var cond *store.ConditionError
	if errors.As(err, &cond) {
		return nil
	}
	return err
}

// globalLimitHeld reports whether the global counter it needs no write to
// have limit: the operator set its limit, or it has limit already.
func globalLimitHeld(it store.Item, limit int) bool {
	if _, ok := it[operatorSet]; ok {
		return true
	}
	n, ok := it["limit"].(*types.AttributeValueMemberN)
	if !ok {
		return false
	}
	v, err := strconv.Atoi(n.Value)
	return err == nil && v == limit
}

// writeConflicted reports a plain write DynamoDB refused because a
// transaction in flight held its item.
func writeConflicted(err error) bool {
	var conflict *types.TransactionConflictException
	return errors.As(err, &conflict)
}

// GlobalCapacity reads the global capacity counter.
func GlobalCapacity(ctx context.Context, t *store.Table) (capacity.Global, error) {
	it, err := t.Get(ctx, GlobalCapacityKey, true)
	if err != nil {
		return capacity.Global{}, err
	}
	g, err := Decode[struct {
		InUse int `dynamodbav:"in_use"`
		Limit int `dynamodbav:"limit"`
	}](it)
	if err != nil {
		return capacity.Global{}, err
	}
	return capacity.Global{InUse: g.InUse, Limit: g.Limit}, nil
}

// RunnablePartition is the runnable index's partition of queue.
func RunnablePartition(queue string) string { return "RUNNABLE#" + queue }

// RunnablePipelinePartition is the runnable_pipeline index's partition of
// pipeline's jobs in queue.
func RunnablePipelinePartition(queue, pipeline string) string {
	return RunnablePartition(queue) + "#" + pipeline
}

// created is the creation time the deadlines counted from creation add
// their duration to (state.TimerKind.FromCreation), or nil when the job
// has none, and they count from the transition, or an error naming j when
// its created_at is malformed, which would otherwise leave it without the
// expiry it is owed.
func (j Job) created() (map[state.TimerKind]time.Time, error) {
	t, err := parseTime(j.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("job %s: created_at: %w", j.ID, err)
	}
	if t.IsZero() {
		return nil, nil
	}
	return map[state.TimerKind]time.Time{state.JobExpiryTimer: t}, nil
}

// SetRunnable puts j in the runnable indexes, as runnable since at, in
// Buildkite's dispatch order: priority descending, then scheduled_at, then
// upload order, then job ID (docs/data-model.md, "runnable").
func (j *Job) SetRunnable(at time.Time) {
	j.RunnablePK = RunnablePartition(j.QueueID)
	j.RunnablePPK = RunnablePipelinePartition(j.QueueID, j.PipelineID)
	j.RunnableSK = j.runnableSK()
	j.RunnableAt = Time(at)
}

// runnableSK is j's place in the runnable indexes.
func (j Job) runnableSK() string {
	return N10(uint64(math.MaxInt32-int64(j.Priority))) + "#" + j.ScheduledAt + "#" + N10(j.UploadOrder) + "#" + j.ID
}

// runnableSet adds to upd the runnable index attributes of j.
func runnableSet(upd expression.UpdateBuilder, j Job) expression.UpdateBuilder {
	return upd.
		Set(expression.Name("runnable_pk"), expression.Value(j.RunnablePK)).
		Set(expression.Name("runnable_ppk"), expression.Value(j.RunnablePPK)).
		Set(expression.Name("runnable_sk"), expression.Value(j.RunnableSK)).
		Set(expression.Name("runnable_at"), expression.Value(j.RunnableAt))
}

// runnableRemove adds to upd the removal of the runnable index attributes.
func runnableRemove(upd expression.UpdateBuilder) expression.UpdateBuilder {
	return upd.
		Remove(expression.Name("runnable_pk")).
		Remove(expression.Name("runnable_ppk")).
		Remove(expression.Name("runnable_sk")).
		Remove(expression.Name("runnable_at"))
}

// Provisioning implements provision.Store on the table.
type Provisioning struct {
	Table *store.Table
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ provision.Store = Provisioning{}

func (s Provisioning) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

// provisionGet reads the item at key into a T, strongly consistent.
func provisionGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("%s: %w", key, provision.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// ProvisionJob is the provisioner's view of j.
func ProvisionJob(j Job) provision.Job {
	return provision.Job{
		ID: j.ID, BuildID: j.BuildID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: j.State, Version: j.Version, EnvID: j.EnvID,
		Unplaced: j.WaitReason != "", ClusterID: j.ClusterID, RetryOf: j.RetryOf, Group: j.ConcurrencyGroup,
	}
}

// ProvisionEnv is the provisioner's view of e, or an error naming e when
// its reserved_at is malformed.
func ProvisionEnv(e Environment) (provision.Env, error) {
	at, err := parseTime(e.ReservedAt)
	if err != nil {
		return provision.Env{}, fmt.Errorf("environment %s: reserved_at: %w", e.ID, err)
	}
	acquireBy, err := parseTime(e.AcquireWindowDue)
	if err != nil {
		return provision.Env{}, fmt.Errorf("environment %s: %s: %w", e.ID, state.AcquireWindowTimer.DueAttribute(), err)
	}
	retry, err := parseTime(e.LaunchRetryDue)
	if err != nil {
		return provision.Env{}, fmt.Errorf("environment %s: %s: %w", e.ID, state.LaunchRetryTimer.DueAttribute(), err)
	}
	return provision.Env{
		ID: e.ID, JobID: e.JobID, QueueID: e.QueueID, PipelineID: e.PipelineID, State: e.State, Version: e.Version, Ref: e.Ref, Holds: heldBy(e.Holds),
		Spend:      spending.Reservation{Month: e.SpendMonth, EstimateMicros: e.SpendEstimate, HourlyMicros: e.HourlyPrice, At: at},
		Registered: e.AgentID != "",
		AcquireBy:  acquireBy, Refusals: e.LaunchRefusals,
		Retry: state.Deadline{Epoch: e.LaunchRetryEpoch, Due: retry},
	}, nil
}

// Job implements provision.Store.
func (s Provisioning) Job(ctx context.Context, id string) (provision.Job, error) {
	j, err := provisionGet[Job](ctx, s.Table, JobKey(id))
	return ProvisionJob(j), err
}

// Queue implements provision.Store.
func (s Provisioning) Queue(ctx context.Context, id string) (config.Queue, error) {
	q, err := Config{Table: s.Table}.Queue(ctx, id)
	if errors.Is(err, config.ErrNotFound) {
		return config.Queue{}, fmt.Errorf("queue %s: %w", id, provision.ErrNotFound)
	}
	return q, err
}

// BuildState implements provision.Store.
func (s Provisioning) BuildState(ctx context.Context, id string) (state.BuildState, error) {
	b, err := provisionGet[Build](ctx, s.Table, BuildKey(id))
	return b.State, err
}

// Env implements provision.Store.
func (s Provisioning) Env(ctx context.Context, id string) (provision.Env, error) {
	e, err := provisionGet[Environment](ctx, s.Table, EnvironmentKey(id))
	if err != nil {
		return provision.Env{}, err
	}
	return ProvisionEnv(e)
}

// Reserve implements provision.Store with the reservation transaction's
// capacity counters, job and environment items (docs/data-model.md,
// "Reservation transaction"): one conditional increment for each counter
// env holds, the global one first. A queue or pipeline counter that
// doesn't exist yet, because its configuration never created it, is
// created with no limit and the reservation tried again, as the data
// model's cancellation rules give it. A transaction another write
// conflicted with is tried again, up to capacityRetries times, after
// capacityBackoff (docs/data-model.md, "When a transaction is
// cancelled"), and then fails with ErrConflict. The same transaction
// counts env in its pipeline's share item and, for a round, the queue's
// rounds (reservation items 2 and 9), and adds env's spending estimate to
// its month's ledger, conditioned on the ledger's limit, recording it in
// env's spending reservation (items 6 and 7). A ledger that doesn't exist
// yet is created with the organization's spending limit and the
// reservation tried again; a reached limit is a *capacity.LimitReached
// of capacity.ScopeSpending.
func (s Provisioning) Reserve(ctx context.Context, j provision.Job, env provision.Env, round uint64) error {
	holds := env.Holds
	if !slices.Contains(holds, capacity.Key{Scope: capacity.ScopeGlobal}) {
		return fmt.Errorf("provision: environment %s holds no global counter: %v", env.ID, holds)
	}
	if env.Spend.Month == "" || env.Spend.At.IsZero() {
		return fmt.Errorf("provision: environment %s has no spending reservation", env.ID)
	}
	e, err := Encode(Environment{
		ID: env.ID, JobID: j.ID, QueueID: j.QueueID, PipelineID: j.PipelineID, State: state.EnvRequested, Version: state.First, Holds: holdsOf(holds),
		LivePK: LivePK(env.ID), ReconciledAt: Time(s.now()),
		SpendMonth: env.Spend.Month, SpendEstimate: env.Spend.EstimateMicros, HourlyPrice: env.Spend.HourlyMicros, ReservedAt: Time(env.Spend.At),
	})
	if err != nil {
		return err
	}
	r, err := Encode(SpendingReservation{
		Month: env.Spend.Month, EnvID: env.ID, Estimate: env.Spend.EstimateMicros, Hourly: env.Spend.HourlyMicros, At: Time(env.Spend.At),
	})
	if err != nil {
		return err
	}
	s.Table.CreateDeadlines(e, state.EntityEnvironment, state.Env.CreateTimers())
	conflicts, created, ledger := 0, map[capacity.Key]bool{}, false
	for {
		tx := s.reservation(j, env, e, r, holds, round)
		// The environment counts as activity until it ends; its shard
		// goes last, so the indexes a cancellation is read by stay as
		// they are (docs/data-model.md, "Reservation transaction").
		countActivity(tx, env.ID, 1)
		err := s.Table.Write(ctx, tx)
		var txErr *store.TxError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &txErr) && txErr.Retryable() && conflicts < capacityRetries:
			conflicts++
			if err := capacityBackoff(ctx, conflicts); err != nil {
				return err
			}
			continue
		case errors.As(err, &txErr) && txErr.Retryable():
			return fmt.Errorf("%w: %w", provision.ErrConflict, err)
		case !errors.As(err, &txErr) || txErr.Code != store.CodeConditionalCheckFailed:
			return err
		case txErr.Index == len(holds)+ledgerAt && len(txErr.Current) > 0:
			return fmt.Errorf("%w: %w", provision.ErrLimit, &capacity.LimitReached{Key: capacity.Key{Scope: capacity.ScopeSpending}})
		case txErr.Index == len(holds)+ledgerAt && !ledger:
			ledger = true
			if err := s.createLedger(ctx, env.Spend.Month); err != nil {
				return err
			}
			continue
		case txErr.Index == len(holds)+shareAt:
			return fmt.Errorf("%w: %w", provision.ErrRound, err)
		case txErr.Index >= len(holds):
			return fmt.Errorf("%w: %w", provision.ErrStale, err)
		}
		k := holds[txErr.Index]
		switch {
		case len(txErr.Current) > 0:
			return fmt.Errorf("%w: %w", provision.ErrLimit, &capacity.LimitReached{Key: k})
		case k.Scope == capacity.ScopeGlobal:
			return fmt.Errorf("provision: no global capacity counter; create it with the global limit: %w", err)
		case created[k]:
			return err
		}
		created[k] = true
		if err := s.Table.Create(ctx, counter(CapacityKey(k), 0)); err != nil && !errors.Is(err, store.ErrExists) {
			return err
		}
	}
}

// conflictRetries bounds how often a conflicted transaction is tried
// again, after backoff.
const conflictRetries = 5

// Transactions on the capacity counters, the reservation and the release,
// and a write of the global counter meet every other reservation and
// release at that one item, so they wait longer between tries than other
// transactions do. The attempt'th wait is drawn uniformly from zero to
// capacityWait(attempt), full jitter: 20 ms, doubling to at most 500 ms,
// for capacityRetries tries again. That is at most 20 + 40 + 80 + 160 +
// 320 + 500 + 500 + 500 = 2,120 ms of waiting in all, half that on
// average, well inside the reactor's 30 s timeout and the scheduler's
// 60 s (internal/infra/defs).
const (
	capacityRetries     = 8
	capacityBackoffBase = 20 * time.Millisecond
	capacityBackoffCap  = 500 * time.Millisecond
)

// capacityWait is the longest the attempt'th wait, counted from 1, of a
// transaction on the capacity counters may last.
func capacityWait(attempt int) time.Duration {
	w := capacityBackoffBase
	for range attempt - 1 {
		if w >= capacityBackoffCap {
			break
		}
		w *= 2
	}
	return min(w, capacityBackoffCap)
}

// capacityDelay draws the attempt'th wait of a transaction on the
// capacity counters.
func capacityDelay(attempt int) time.Duration {
	return rand.N(capacityWait(attempt))
}

// capacityBackoff waits capacityDelay(attempt), or until ctx ends.
func capacityBackoff(ctx context.Context, attempt int) error {
	return sleep(ctx, capacityDelay(attempt))
}

// The reservation's actions after the counters it holds: the job, the
// environment, the spending ledger, the spending reservation, then the
// share item.
const (
	ledgerAt = 2
	shareAt  = 4
)

// createLedger creates month's ledger with the organization's spending
// limit, or none while the organization has no configuration.
func (s Provisioning) createLedger(ctx context.Context, month string) error {
	g, err := Config{Table: s.Table}.GlobalLimits(ctx)
	if err != nil && !errors.Is(err, config.ErrNotFound) {
		return err
	}
	return createLedger(ctx, s.Table, month, g.SpendingMicros)
}

// backoff waits a random time up to 10 ms doubled for each attempt, or
// until ctx ends.
func backoff(ctx context.Context, attempt int) error {
	return sleep(ctx, rand.N(10*time.Millisecond<<attempt))
}

// sleep waits d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// reservation is the transaction that reserves env for j, counting it at
// each of holds and in j's share item, counting round when it isn't
// zero, and adding its spending to its month's ledger. Its actions are
// holds in order, the job, the environment, the ledger, the spending
// reservation, then the share item.
func (s Provisioning) reservation(j provision.Job, env provision.Env, e, spend store.Item, holds []capacity.Key, round uint64) *store.Tx {
	tx := new(store.Tx)
	under := expression.Name(inUse).LessThan(expression.Name("limit"))
	for _, k := range holds {
		cond := expression.AttributeExists(expression.Name(inUse)).And(expression.AttributeNotExists(expression.Name("limit")).Or(under))
		if k.Scope == capacity.ScopeGlobal {
			cond = expression.AttributeExists(expression.Name("limit")).And(under)
		}
		upd := counted(expression.Add(expression.Name(inUse), expression.Value(1)))
		if k.Scope == capacity.ScopeQueue && round != 0 {
			upd = upd.Add(expression.Name("rounds"), expression.Value(1))
		}
		tx.Update(CapacityKey(k), upd, cond)
	}
	tx.Update(JobKey(j.ID),
		s.Table.Deadlines(runnableRemove(expression.
			Set(expression.Name("state"), expression.Value(state.JobProvisioning)).
			Set(expression.Name("env_id"), expression.Value(env.ID)).
			Set(expression.Name("version"), expression.Value(j.Version.Next()))),
			state.EntityJob, state.Job.Timers(state.JobRunnable, state.JobProvisioning)),
		expression.Name("state").Equal(expression.Value(state.JobRunnable)).And(expression.Name("version").Equal(expression.Value(j.Version))))
	tx.Put(e, expression.AttributeNotExists(expression.Name("pk")))
	estimate := expression.Name("estimate")
	tx.Update(SpendingLedgerKey(env.Spend.Month), expression.Add(estimate, expression.Value(env.Spend.EstimateMicros)),
		expression.AttributeExists(estimate).And(expression.AttributeNotExists(expression.Name("limit")).Or(estimate.LessThan(expression.Name("limit")))))
	tx.Put(spend, expression.AttributeNotExists(expression.Name("pk")))
	if j.PipelineID == "" {
		return tx
	}
	share := counted(expression.Add(expression.Name("envs"), expression.Value(1)).
		Add(expression.Name("runnable"), expression.Value(-1)))
	var cond expression.ConditionBuilder
	if round != 0 {
		share = share.Set(expression.Name("since"), expression.Value(round))
		cond = expression.AttributeNotExists(expression.Name("since")).Or(expression.Name("since").LessThanEqual(expression.Value(round)))
	}
	tx.Update(ShareKey(j.QueueID, j.PipelineID), share, cond)
	return tx
}

// Transition implements provision.Store.
func (s Provisioning) Transition(ctx context.Context, env provision.Env, to state.EnvState, ref string) error {
	_, err := s.Table.Transition(ctx, EnvironmentKey(env.ID), env.Version, func(m *store.Mutation) {
		m.Update = s.Table.Deadlines(expression.Set(expression.Name("state"), expression.Value(to)),
			state.EntityEnvironment, state.Env.Timers(env.State, to))
		if ref != "" {
			m.Update = m.Update.Set(expression.Name("ref"), expression.Value(ref))
		}
	})
	var stale store.ErrStale
	if errors.As(err, &stale) {
		return fmt.Errorf("%w: %w", provision.ErrStale, err)
	}
	return err
}

// Refused implements provision.Store: it counts the refusal and arms the
// environment's launch retry at at, conditioned on its version and on its
// being requested.
func (s Provisioning) Refused(ctx context.Context, env provision.Env, at time.Time) error {
	_, err := s.Table.Transition(ctx, EnvironmentKey(env.ID), env.Version, func(m *store.Mutation) {
		m.Update = s.Table.ArmAt(expression.Add(expression.Name("launch_refusals"), expression.Value(1)), state.LaunchRetryTimer, at)
		m.Condition = expression.Name("state").Equal(expression.Value(state.EnvRequested))
	})
	return envWritten(err)
}

// Relaunch implements provision.Store: it disarms the environment's
// launch retry, moving its epoch on and removing its due time,
// conditioned on its version and on its being requested. next_due stays:
// it is still no later than the earliest due time the item keeps.
func (s Provisioning) Relaunch(ctx context.Context, env provision.Env) error {
	k := state.LaunchRetryTimer
	_, err := s.Table.Transition(ctx, EnvironmentKey(env.ID), env.Version, func(m *store.Mutation) {
		m.Update = expression.Add(expression.NameNoDotSplit(k.EpochAttribute()), expression.Value(1)).
			Remove(expression.NameNoDotSplit(k.DueAttribute()))
		m.Condition = expression.Name("state").Equal(expression.Value(state.EnvRequested))
	})
	return envWritten(err)
}

// envWritten is the outcome of a write to an environment that is no
// longer as it was read: ErrStale when it moved or no longer is in the
// state the write is conditioned on.
func envWritten(err error) error {
	var stale store.ErrStale
	var cond *store.ConditionError
	if errors.As(err, &stale) || errors.As(err, &cond) {
		return fmt.Errorf("%w: %w", provision.ErrStale, err)
	}
	return err
}

// reachedProvisioning reports whether env, ending in to, counts toward
// its job's provision.GiveUpAfter: the backend named it, or failed it
// after accepting it, as one refusing every launch does. An environment
// failed while still requested, for want of capacity, never counts.
func reachedProvisioning(env provision.Env, to state.EnvState) bool {
	return env.Ref != "" || (to == state.EnvFailed && env.State != state.EnvRequested)
}

// End implements provision.Store with the release transaction's
// environment, the capacity counters it holds, its spending, its
// pipeline's share item, and its job's item (docs/data-model.md,
// "Release transaction"). It reads the job first: a job that moves
// before the write cancels it with provision.ErrJobMoved, and the caller
// reads the job again. A failed in_use > 0 guard means a counter that
// was corrupted, and is returned as it is, so the record fails loudly
// rather than driving the counter negative.
func (s Provisioning) End(ctx context.Context, env provision.Env, to state.EnvState) error {
	if len(env.Holds) == 0 {
		return fmt.Errorf("provision: environment %s holds no counters to release", env.ID)
	}
	var tx store.Tx
	tx.Update(EnvironmentKey(env.ID),
		s.Table.Deadlines(expression.
			Set(expression.Name("state"), expression.Value(to)).
			Set(expression.Name("version"), expression.Value(env.Version.Next())).
			Set(expression.Name("ended_at"), expression.Value(Time(s.now()))).
			Remove(expression.Name("live_pk")),
			state.EntityEnvironment, state.Env.Timers(env.State, to)),
		expression.Name("state").Equal(expression.Value(env.State)).And(expression.Name("version").Equal(expression.Value(env.Version))))
	for _, k := range env.Holds {
		tx.Update(CapacityKey(k),
			counted(expression.Add(expression.Name(inUse), expression.Value(-1))),
			expression.Name(inUse).GreaterThan(expression.Value(0)))
	}
	// The ledger of the reservation's month takes the environment's actual
	// cost in place of its estimate: its billable life if the backend
	// accepted it, nothing if it never did (release items 5 and 6).
	if r := env.Spend; r.Month != "" {
		if r.At.IsZero() {
			return fmt.Errorf("provision: environment %s's spending reservation has no time it was reserved", env.ID)
		}
		actual := r.Actual(s.now(), env.Ref != "")
		tx.Update(SpendingLedgerKey(r.Month), expression.Add(expression.Name("estimate"), expression.Value(actual-r.EstimateMicros)), expression.ConditionBuilder{})
		tx.Delete(SpendingReservationKey(r.Month, env.ID), expression.AttributeExists(expression.Name("pk")))
	}
	// A job item that is missing takes nothing back: the environment's
	// release mustn't depend on it. An environment with no pipeline holds
	// no share.
	var share expression.UpdateBuilder
	shared := env.PipelineID != ""
	if shared {
		share = counted(expression.Add(expression.Name("envs"), expression.Value(-1)))
	}
	j, err := provisionGet[Job](ctx, s.Table, JobKey(env.JobID))
	// jobAt is the index of the job's update, if any: conditioned on the
	// state and version just read, it fails when another writer, such as
	// recovery losing the job, moved it first.
	jobAt := -1
	switch {
	case errors.Is(err, provision.ErrNotFound):
	case err != nil:
		return err
	case j.State == state.JobProvisioning && j.EnvID == env.ID && reachedProvisioning(env, to) && j.UnacquiredEnvs+1 >= provision.GiveUpAfter:
		jobAt = tx.Len()
		tx.Update(JobKey(j.ID), s.lostJob(j, state.JobProvisioning, job.Finish{ExitStatus: job.LostExitStatus, SignalReason: provision.GiveUpSignalReason}).
			Add(expression.Name("unacquired_envs"), expression.Value(1)),
			expression.Name("state").Equal(expression.Value(j.State)).And(expression.Name("version").Equal(expression.Value(j.Version))))
	case (j.State == state.JobAcquired || j.State == state.JobRunning) && j.EnvID == env.ID:
		jobAt = tx.Len()
		tx.Update(JobKey(j.ID), s.lostJob(j, j.State, job.Finish{ExitStatus: job.LostExitStatus}),
			expression.Name("state").Equal(expression.Value(j.State)).And(expression.Name("version").Equal(expression.Value(j.Version))))
		for _, k := range executingScopes(j.QueueID, j.PipelineID) {
			tx.Update(ExecutingKey(k), counted(expression.Add(expression.Name(inUse), expression.Value(-1))), expression.ConditionBuilder{})
		}
	case j.State == state.JobProvisioning && j.EnvID == env.ID:
		// The job returns to its pipeline's runnable count, in the share
		// item the environment releases.
		if shared && ShareKey(j.QueueID, j.PipelineID) == ShareKey(env.QueueID, env.PipelineID) {
			share = share.Add(expression.Name("runnable"), expression.Value(1))
		} else if j.PipelineID != "" {
			tx.Update(ShareKey(j.QueueID, j.PipelineID), shareRunnable(1), expression.ConditionBuilder{})
		}
		created, err := j.created()
		if err != nil {
			return err
		}
		j.SetRunnable(s.now())
		requeue := s.Table.DeadlinesAt(runnableSet(expression.
			Set(expression.Name("state"), expression.Value(state.JobRunnable)).
			Set(expression.Name("version"), expression.Value(j.Version.Next())), j).
			Remove(expression.Name("env_id")),
			state.EntityJob, state.Job.Timers(state.JobProvisioning, state.JobRunnable), created)
		if reachedProvisioning(env, to) {
			requeue = requeue.Add(expression.Name("unacquired_envs"), expression.Value(1))
		}
		jobAt = tx.Len()
		tx.Update(JobKey(j.ID), requeue,
			expression.Name("state").Equal(expression.Value(state.JobProvisioning)).And(expression.Name("version").Equal(expression.Value(j.Version))))
	}
	if shared {
		tx.Update(ShareKey(env.QueueID, env.PipelineID), share, expression.Name("envs").GreaterThan(expression.Value(0)))
	}
	countActivity(&tx, env.ID, -1)
	var txErr *store.TxError
	err = writeRetrying(ctx, s.Table, &tx, capacityRetries+1, capacityBackoff)
	switch {
	case errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed && txErr.Index == 0:
		return fmt.Errorf("%w: %w", provision.ErrStale, err)
	case errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed && txErr.Index == jobAt:
		return fmt.Errorf("%w: %w", provision.ErrJobMoved, err)
	case err != nil:
		return err
	}
	return nil
}

// Unplace implements provision.Store: one transaction moves the job to
// waiting with reason, leaving its queue and the runnable indexes and
// disarming its expiry, conditioned on its state and version, takes it
// from its pipeline's runnable count in the queue, and marks it unplaced
// in its cluster. A job of a concurrency group gives back the slot it took
// to become runnable and takes its place in the group's queue again, as
// it was before Acquire, so it asks for a slot again once placed.
func (s Provisioning) Unplace(ctx context.Context, pj provision.Job, reason string) error {
	j, err := provisionGet[Job](ctx, s.Table, JobKey(pj.ID))
	if err != nil {
		return err
	}
	if j.State != state.JobRunnable || j.Version != pj.Version {
		return fmt.Errorf("job %s: %w", j.ID, provision.ErrStale)
	}
	if j.ClusterID == "" {
		return fmt.Errorf("job %s has no cluster to wait for a queue in", j.ID)
	}
	marker, err := Encode(UnplacedJob{ClusterID: j.ClusterID, JobID: j.ID})
	if err != nil {
		return err
	}
	upd := runnableRemove(expression.
		Set(expression.Name("state"), expression.Value(state.JobWaiting)).
		Set(expression.Name("version"), expression.Value(j.Version.Next())).
		Set(expression.Name("wait_reason"), expression.Value(reason)).
		Remove(expression.Name("queue_id")))
	if j.ConcurrencyGroup != "" {
		j.SetQueued()
		upd = upd.Set(expression.Name("limited_pk"), expression.Value(j.LimitedPK)).
			Set(expression.Name("limited_sk"), expression.Value(j.LimitedSK))
	}
	tx := new(store.Tx).
		Update(JobKey(j.ID), s.Table.Deadlines(upd, state.EntityJob, state.Job.Timers(state.JobRunnable, state.JobWaiting)),
			expression.Name("state").Equal(expression.Value(state.JobRunnable)).And(expression.Name("version").Equal(expression.Value(j.Version)))).
		Put(marker, expression.ConditionBuilder{})
	if j.ConcurrencyGroup != "" {
		tx.Update(ConcurrencyGroupKey(j.ConcurrencyGroup),
			expression.Delete(expression.Name("holders"), expression.Value(&types.AttributeValueMemberSS{Value: []string{j.ID}})),
			expression.ConditionBuilder{})
	}
	if j.PipelineID != "" {
		tx.Update(ShareKey(j.QueueID, j.PipelineID), shareRunnable(-1), expression.ConditionBuilder{})
	}
	err = s.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed && txErr.Index == 0 {
		return fmt.Errorf("job %s: %w: %w", j.ID, provision.ErrStale, err)
	}
	return err
}

// lostJob is the update that ends j, in state from, lost with f, the
// server's receive time of its outcome now.
func (s Provisioning) lostJob(j Job, from state.JobState, f job.Finish) expression.UpdateBuilder {
	return s.Table.Deadlines(expression.
		Set(expression.Name("state"), expression.Value(state.JobLost)).
		Set(expression.Name("version"), expression.Value(j.Version.Next())).
		Set(expression.Name("finish"), expression.Value(JobFinish{ExitStatus: f.ExitStatus, SignalReason: f.SignalReason})).
		Set(expression.Name("finish_received_at"), expression.Value(Time(s.now()))).
		Set(expression.Name("ended_at"), expression.Value(Time(s.now()))),
		state.EntityJob, state.Job.Timers(from, state.JobLost))
}

// waitingQueues is the global counter's attribute naming the queues the
// limit turned away. A string set can't hold an empty string, so each
// member is prefixed.
const waitingQueues = "waiting"

func waitingMember(queue string) string { return "Q#" + queue }

// Wait implements provision.Store.
func (s Provisioning) Wait(ctx context.Context, queue string) error {
	return retryCapacityWrite(ctx, func() error {
		_, err := s.Table.Update(ctx, GlobalCapacityKey,
			expression.Add(expression.Name(waitingQueues), expression.Value(&types.AttributeValueMemberSS{Value: []string{waitingMember(queue)}})),
			expression.ConditionBuilder{})
		return err
	})
}

// backoffFormat is backoff_until's format: whole seconds in UTC, so the
// condition that keeps a backoff still in force can compare the strings.
const backoffFormat = time.RFC3339

// Backoff implements provision.Store on the queue's capacity counter. It
// records until rounded up to the second, so a pass never resumes early.
func (s Provisioning) Backoff(ctx context.Context, queue string, until, now time.Time) error {
	at := until.UTC()
	if t := at.Truncate(time.Second); !t.Equal(at) {
		at = t.Add(time.Second)
	}
	attr := expression.Name("backoff_until")
	_, err := s.Table.Update(ctx, QueueCapacityKey(queue),
		expression.Set(attr, expression.Value(at.Format(backoffFormat))),
		expression.AttributeNotExists(attr).Or(attr.LessThanEqual(expression.Value(now.UTC().Format(backoffFormat)))))
	var held *store.ConditionError
	if errors.As(err, &held) || errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

// Settle forgets queue as waiting: scheduler.Waiting.
func (s Provisioning) Settle(ctx context.Context, queue string) error {
	return retryCapacityWrite(ctx, func() error {
		_, err := s.Table.Update(ctx, GlobalCapacityKey,
			expression.Delete(expression.Name(waitingQueues), expression.Value(&types.AttributeValueMemberSS{Value: []string{waitingMember(queue)}})),
			expression.ConditionBuilder{})
		return err
	})
}

// Waiting lists the waiting queues: handlers.WaitingQueues.
func (s Provisioning) Waiting(ctx context.Context) ([]string, error) {
	it, err := s.Table.Get(ctx, GlobalCapacityKey, true)
	if err != nil {
		return nil, err
	}
	set, _ := it[waitingQueues].(*types.AttributeValueMemberSS)
	if set == nil {
		return nil, nil
	}
	out := make([]string, 0, len(set.Value))
	for _, m := range set.Value {
		out = append(out, strings.TrimPrefix(m, "Q#"))
	}
	sort.Strings(out)
	return out, nil
}
