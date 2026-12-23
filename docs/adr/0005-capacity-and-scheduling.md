# ADR 0005: Capacity and scheduling

Status: accepted

## Context

Thresh provisions one environment per job ([ADR 0002](0002-execution-model.md)), so deciding which runnable job gets an environment next, and whether any may, is the whole of scheduling. R11 to R19 in `docs/requirements.md` govern it: account for an environment's whole billable life, enforce a required global limit and optional queue and pipeline limits atomically, let operators' limits win, queue rather than reject, keep Buildkite's priority, expiry and concurrency-group semantics, never starve a pipeline, schedule from events, stop at an estimated spending limit, and respect backend rate limits and quotas.

[ADR 0003](0003-events-and-deadlines.md) fixes the mechanism: an event that can change a queue's schedulability enqueues one pass for that queue on an SQS FIFO queue grouped by queue, so passes for one queue run one at a time and different queues run in parallel. `docs/data-model.md` fixes the reservation and release transactions. This ADR decides the policies those passes and transactions implement, for `t-limits-config`, `t-capacity-accounting`, `t-agent-targeting`, `t-scheduler`, `t-concurrency-groups`, `t-expiry` and `t-spending`.

Buildkite semantics to preserve, from `buildkite/docs` at `b116c8fd`:

- **Priority.** `priority` is an integer, default 0, higher first. Among runnable jobs in one queue the order is priority descending, then `scheduled_at` ascending (inherited from the upload job), then upload order, then ID. Priority never pre-empts a running job (`pages/pipelines/configure/workflows/job_priority.md` L44-L61).
- **Expiry.** A job not picked up expires 30 days after it was created, not scheduled, by default, and the expiry fails its build (`pages/pipelines/configure/build_timeouts.md` L92-L103).
- **Concurrency groups.** A step's `concurrency` limit applies to its `concurrency_group`, which spans pipelines. With `concurrency_method: ordered`, the default, a group's jobs enter in `scheduled_at` order; `eager` lets ready jobs pass earlier ones that aren't ready. Jobs in active states count against the group, and `block` and `input` steps break groups (`pages/pipelines/configure/workflows/controlling_concurrency.md` L22-L26 and L48-L65). Groups are independent of operator capacity limits (R15).
- **Queues.** A cluster has queues, a step targets one with `agents: {queue: …}`, and an agent token belongs to one cluster (`pages/agent/queues.md`, `pages/pipelines/security/clusters.md`).

AWS limits the provisioner meets:

- EC2's RunInstances resource bucket holds 1,000 instances and refills at 2 per second, adjustable ([EC2 API throttling](https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html)).
- Spot and On-Demand vCPU quotas default to 5, adjustable ([instance quotas](https://docs.aws.amazon.com/ec2/latest/instancetypes/ec2-instance-quotas.html)).
- Lambda adds up to 1,000 execution environments per 10 seconds per function ([Lambda scaling](https://docs.aws.amazon.com/lambda/latest/dg/scaling-behavior.html)).

On AWS, the load suite's run against the sandbox in `us-east-1` on 2026-12-19 held 200 environments under one global limit through four scenarios and 2,325 jobs. The global counter was the hottest item: the reactor logged 28 transaction conflicts on it, and every scenario's audit found the counters back at zero with no drift. Fairness and the drain held as they do locally, and no function was throttled (`docs/load/report-aws.md`, `docs/load/cloudwatch-aws.md`, `docs/capacity.md` "Measured on AWS").

## Accounting

Two counts are kept, and neither includes queued work (R11).

- **Environments.** An environment counts from its reservation, when it is written as `requested`, until it ends as `terminated` or `failed` (ADR 0002). That span covers provisioning, booting, the job, artifact transfer and teardown, which is everything a backend bills. The reservation transaction increments every counter that applies, and the release transaction, run when the environment ends, decrements them (`docs/data-model.md`, "Reservation transaction" and "Release transaction"). Capacity is never released when the job finishes: the environment is still draining and still billed.
- **Executing jobs.** A job counts from `acquired`, when the agent holds it, until it reaches a terminal state. Counters per queue and per pipeline are incremented in the acquire transaction and decremented in every transition from `acquired`, `running`, `canceling` or `timing_out` into `finished`, `lost`, `canceled` or `timed_out`, each in the same transaction as the state change (`docs/data-model.md`, "executing counter"). They limit nothing; they are reported by `capacity.Snapshot`, and `capacity.Audit` recomputes them from the job records to catch a path that missed one.

A job that is `pending`, `waiting` or `runnable` counts as neither. A job in `provisioning` is counted only through its environment.

## Limits

| Limit | Scope | Required | Measures |
|---|---|---|---|
| global | the deployment | yes | environments; optionally vCPUs and memory too |
| queue | one queue | no | environments |
| pipeline | one pipeline, across its queues | no | environments |

**Where they live.** Operators set limits in configuration (`threshctl` and the `operate` scope of the native API); they are stored on the counter items. The global counter is created at installation with its limit, so a reservation can't proceed without one (R12).

**Precedence (R13).** A pipeline's YAML can only lower its effective limit, never raise it. A pipeline that declares a limit gets the minimum of the operator's pipeline limit, if any, and its own; with no operator pipeline limit, its own value applies. Nothing in YAML touches the global or queue limits. `EffectiveLimits(pipeline, queue, declared)` returns the minimum that applies at each scope, where `declared` is the environment limit the pipeline's own configuration asks for. A step's `concurrency` is a concurrency group's limit (R15), not a declared environment limit.

**vCPUs and memory.** DynamoDB condition expressions can compare but not add, so a resource limit is kept as headroom rather than as a count. The global item holds `vcpu_free` and `memory_free`; a reservation conditions on `vcpu_free >= :vcpu AND memory_free >= :memory` and subtracts its environment template's size, and the release adds it back. Changing a limit adds the difference to the headroom. The environment limit stays a count, `in_use < #limit`, as `docs/data-model.md` gives it. An operator using EC2 sets the global vCPU limit at or below the account's vCPU quota, so the limit refuses before the quota does.

**Atomicity.** Every limit that applies is checked in the one `TransactWriteItems` that reserves the environment (`docs/data-model.md`, "Reservation transaction"): conditional increments of the global, queue and pipeline counters, the job's state, the environment's creation and the spending ledger. Any failed condition cancels the whole transaction, so two passes for different queues racing for the last global slot commit exactly one reservation, and the other job stays `runnable` (R12, R14).

## Cluster limit decision

There is no cluster limit. A queue belongs to exactly one cluster, so a cluster's environments are the sum of its queues', and queue limits already bound it; an operator who wants a cluster ceiling sets its queues' limits to add up to it. A cluster counter would add an item, two write units and a contention point to every reservation, and it enables no policy that queue limits plus the global limit can't express, since every queue reservation already passes through the global counter. A concrete counter-case, such as queues that need to borrow one cluster-wide pool dynamically, would overturn this; none is known. `Cluster` has no limit field.

## Fairness

R16 requires that no pipeline starves. Three policies were weighed:

- **Strict FIFO** by Buildkite's order. Simple and faithful, but a build that uploads 500 jobs at one priority holds the queue until all 500 have environments, starving a pipeline with one job behind it.
- **Weighted fair queueing.** Shares capacity by weight per pipeline, but every pipeline needs a weight, which is configuration burden with no default that is right, and weights interact awkwardly with Buildkite's priority.
- **Fair share with aging**, chosen. It needs no configuration, keeps Buildkite's order inside each pipeline, and has a stated bound.

**Candidates.** A job is runnable only once it holds its concurrency group's slot ("Interplay"), so every runnable job can be reserved as far as Buildkite's semantics go. Each pipeline with runnable work in queue Q has a share item, `SHARE#<queueID>` / `PIPELINE#<pipelineID>`, holding its environments in Q (`envs`), its runnable jobs in Q (`runnable`), `since` and `eligible`. A pass reads Q's share items with one `Query`, and for each pipeline with runnable jobs reads its **head**, its first runnable job in Buildkite's order (priority descending, `scheduled_at` ascending, upload order, job ID), from the `runnable_pipeline` index with a one-item `Query`. A pass therefore reads one item per pipeline with runnable work in Q, however many jobs each has queued. The pass considers only the highest priority among the heads, so priority is never inverted (R15); a pipeline whose head is in that class and whose pipeline limit isn't full is **eligible**.

**Rounds.** A round is one reservation committed in Q; the queue's counter item counts them in `rounds`, and round k is the reservation that makes it k. A pass that reserves three environments runs three rounds.

**`since`.** A pipeline's `since` is the round from which it has waited: the round in which it was last served, or the round in which it most recently became eligible after not being eligible. The pass keeps it so: at each round it marks every pipeline it finds eligible whose `eligible` flag is false with `eligible = true` and `since` = the current round, and every pipeline it finds ineligible with `eligible = false`. These are plain updates outside the reservation, safe because only that queue's pass writes them. Serving a pipeline sets `since` to the round of its reservation, in the reservation transaction, conditioned so a later `since` is never overwritten by an earlier one (`docs/data-model.md`, item 9).

**Selection.** Each round picks one eligible pipeline and reserves its head:

1. **Aging.** A pipeline is promoted in round k when `k − since > A`, where A is the aging threshold in rounds, operator configuration, default 10. Promoted pipelines go first, least recently served first: smallest `since`, then the head's `scheduled_at`, then pipeline ID.
2. **Fair share.** Otherwise the pipeline with the fewest environments in Q wins, ties broken by the head's `scheduled_at`, then upload order, then job ID. Fair share counts environments, not executing jobs, because a pipeline with environments still booting is already holding capacity.

**The bound.** Let pipeline B become eligible with `since` = r, and let N be the number of pipelines eligible in its priority class in Q while the round count is r, B included. While B stays eligible and its class stays the highest in Q, B's head is reserved no later than round **r + A + N**: within A + N rounds, or N + 10 with the default A.

- Up to round r + A, B may not be promoted, and A rounds pass.
- From round r + A + 1, B is promoted, and every round serves a promoted pipeline in order of `since`. Only a pipeline with `since` ≤ r can precede B. Such a pipeline was eligible while the round count was r, because a pipeline that becomes eligible later gets a `since` later than r. N counts every pipeline eligible in B's class at any point while the count was r, B included. There are at most N − 1 of them, and each precedes B at most once, since serving it moves its `since` past r. So B is served within N more rounds.
- If B stops being eligible, its `since` is reset when it returns, and the bound starts again from there.

A round needs capacity to free, so the bound is in rounds, not time: how long N + 10 rounds take depends on how fast environments end. In the scenario of 500 runnable jobs in pipeline A and one in pipeline B, at one priority in one queue, with capacity freeing one slot at a time, N = 2, so B's job is reserved within 12 rounds; in practice it goes in the first, because B has fewer environments in the queue.

**Correctness never depends on fairness.** The bound assumes one pass at a time for Q, which ADR 0003's per-queue serialization gives. Two passes for one queue running at once, which a visibility-timeout expiry can cause, can only change which job is chosen: limits are enforced by the transaction's conditions alone (ADR 0003, "Scheduling serialization"). The reconciler's starvation check enqueues a pass for any queue whose oldest runnable job has waited longer than an operator threshold, and reports it.

## Interplay

Four checks apply in this order, and the first that fails decides what happens. The first runs before a job becomes runnable, the next two in the pass, and the last when the reserved environment is provisioned:

1. **Buildkite concurrency group (R15).** A job whose step has a `concurrency_group` takes a slot in it before it becomes runnable: `limiting` to `runnable`, or to `limited` to wait (`docs/state-machines.md`; `docs/data-model.md`, "Concurrency slot"). The slot counts from then until the job reaches a terminal state, matching Buildkite's active states, and each job is checked against the limit it was created with, as Buildkite's are. When a slot frees, the group's queued jobs are offered it. Under `ordered`, a job takes one when the slot holders plus the jobs queued ahead of it by `scheduled_at` and upload order, ready or not, are fewer than its limit. Under `eager`, jobs that aren't ready are passed over and the ready ones queue by priority, then age. A `limited` job is not runnable, so it consumes no capacity and never blocks another pipeline's job; a pass never sees it. `block` and `input` steps break groups as Buildkite documents. The slot condition is atomic, so a group's limit is never exceeded; the `ordered` choice is made from a read, so two slots freed at once may admit two jobs whose order a concurrent admission could swap. This check is Buildkite semantics, kept apart from operator limits in code and in reporting, so an operator never mistakes a group waiting for capacity exhausted.
2. **Operator limits (R12, R13).** A full global limit, or exhausted global vCPU or memory headroom, ends the pass: nothing in the deployment can be reserved. A full queue limit ends the pass for Q. A full pipeline limit makes that pipeline ineligible.
3. **Spending (R18).** A reached spending limit ends the pass; nothing new is provisioned anywhere until the estimate falls.
4. **Backend rate limiter (R19).** This check runs after a reservation commits, when the provisioner calls `Provision`, because the backend holds the token bucket (ADR 0002, "The execution contract"). A refused `Provision` returns a `CapacityError` with `RetryAfter`; the environment stays `requested`, holding its capacity and spending reservation, and is retried with jittered backoff. The provisioner counts the refusal on the environment and arms its launch retry (ADR 0003, the deadline table) at `RetryAfter`, at least a second, plus jitter of up to a quarter of it, and the call succeeds: the stream record that asked for the launch is done, so a refusal never fails a record or reaches the stream recovery queue. When the retry fires on an environment still `requested`, the timers function records that it fired, and the reactor, seeing that write, calls `Provision` again; an EC2 refusal for want of Spot capacity, `MaxSpotInstanceCountExceeded` or `InsufficientInstanceCapacity`, waits 30 seconds each time (`ec2.CapacityRetry`). So that the pass doesn't pile more held environments behind a refusing backend, the provisioner records `backoff_until` on the queue's capacity counter, and a pass for Q reserves nothing before that time, arming a timer through the `Timers` port to run again then. The bucket is per backend and region, so queues sharing a backend each meet the refusal once before pausing, which costs one held environment per queue. A pass also reserves at most the backend's `Limits().Burst` environments. A quota refusal, such as EC2's vCPU quota, is a `CapacityError` too; when its retries are exhausted the environment fails, its capacity is released, and the job returns to `runnable` without spending an attempt (ADR 0002). Retries are exhausted when the next would fall at or after the environment's acquire window, which would drain it anyway, or, for an environment with no acquire window, at its 20th refusal (`provision.MaxRefusals`). The environment fails by `capacity_exhausted`, as on a refusal that isn't retryable; an environment the backend never named doesn't count toward its job's give-up (ADR 0002), so the job returns to `runnable` for a later pass, which the queue's backoff holds off until the backend may take it.

Checks 2 and 3 are first made against the counters the pass has read, to avoid futile transactions, and then enforced by the transaction's conditions; the transaction's cancellation reasons name the item that refused (`docs/data-model.md`, "When a transaction is cancelled"). Work refused by any check stays queued and is never rejected (R14). Every release, slot release, limit change, ledger change and backoff expiry enqueues a pass for the queues it affects (ADR 0003), so scheduling stays event-driven (R17).

## Expiry

A job that isn't acquired expires a fixed time after it was **created**, as Buildkite measures it, and only while it waits for an environment, as Buildkite's expiry applies to jobs waiting for an agent. The time is deployment configuration, default 30 days, range 1 minute to 30 days. The deadline is armed through the `Timers` port of ADR 0003 (EventBridge Scheduler, since it is longer than 15 minutes) when the job first becomes runnable, due at its creation time plus the expiry; a job whose due time has already passed expires at once. It is disarmed when the job is acquired or reaches a terminal state. A job still `pending`, `waiting`, `blocked`, `limiting` or `limited` has no expiry armed and can't expire.

When the timer fires, a conditional transition, guarded by the deadline's epoch and by the job being `runnable`, moves the job to `expired` and fails its build. A job in `provisioning` when it fires is left alone; if its environment ends before acquire, the `requeue` transition back to `runnable` re-arms the timer with the original due time, which fires at once if that time has passed. A `limited` job never expires: it waits for its concurrency group, not for an environment, and Buildkite's expiry is for jobs waiting for an agent. Expiry releases no capacity: a runnable job holds none, and an environment releases on its own path. It does release the job's concurrency slot, like every terminal transition.

## Spending

**The estimate.** For the current window, a calendar month in UTC:

```text
estimate = Σ ended environments (actual cost)
         + Σ running environments (price × elapsed + price × expected remaining)
         + Σ reserved environments not yet running (price × expected duration)
```

- expected remaining = min(timeout − elapsed, the p50 of recent durations for the step key, or the queue's default expected duration when there are fewer than 5 recent durations);
- expected duration is the same with elapsed = 0;
- price is the hourly price of the queue's environment template, from an operator price table; locally the table is simulated.

**How it is kept.** The month's ledger item holds the estimate (`docs/data-model.md`). A reservation adds the environment's expected cost and records it on the environment's reservation item. The reconciler's sweep, which runs only while environments exist (ADR 0003), re-estimates each running environment and adds the difference to the ledger. The release replaces the environment's estimate with its actual cost.

**The limit.** Reaching the limit stops new reservations, through the ledger condition in the reservation transaction, and never terminates or drains a running environment. Because the condition is checked before the increment, the last reservation may overshoot the limit by one environment's estimate.

Spending enforcement is an estimate, not an AWS billing guarantee.

## Payload priority

The job payload's `priority` is free-form on the wire (Q-006-11, Q-015-07), so Thresh decides what it sends. Thresh sends the step's integer priority, with Buildkite's meaning, as a JSON number, not a string: the pinned agent decodes the job's `priority` into a Go `int` (`api/jobs.go` L34 at `1b991151`), so a string would fail to decode the whole job, and it uses the value only as a metrics label (`docs/specs/006-job-acquisition.md`). Thresh's pipeline upload refuses a priority outside the signed 32-bit range, which keeps the `runnable` index's sort key, `2147483647 − priority` zero-padded to 10 digits, non-negative. The free-form string in Q-015-07 is the agent's own registration `priority`, which matters only to dispatch; Thresh dispatches nothing and ignores it. This resolves Q-006-11 for Thresh.

## Rejected alternatives

- **Per-job polling admission**, where each runnable job retries its own reservation on a timer. It runs compute while idle, contrary to R17, and contending jobs retry in an arbitrary order that no fairness bound can be stated for.
- **A global scheduler lock.** It serializes every queue behind every other, and a holder that dies holds scheduling until its lease expires. Per-queue serialization plus conditional transactions give the same safety without coupling queues (ADR 0003).
- **Organization-level limits.** The deployment is the tenant (`docs/architecture.md`, decision 9), so the global limit already is the organization's limit; a second one would be a duplicate counter.
- **An RBAC model for limits.** Configuration is not authority. Who may change a limit is decided by the `operate` token scope (R31), and limits themselves grant nothing to anyone.
- **A cluster limit**, for the reasons in "Cluster limit decision".
- **Fair share by executing jobs** rather than environments. It undercounts a pipeline whose environments are still booting, which would let it take more capacity while holding it.

## Consequences

- Every reservation writes the global counter and the month's ledger, so those two items cap throughput at about 250 reservation-and-release cycles per second (`docs/data-model.md`, "Hot keys"); sharding is the documented fallback.
- The reservation transaction drops the concurrency group and gains the pipeline's share item; the queue counter counts rounds; the concurrency slot is taken and released with the job's state, matching `docs/state-machines.md`. `docs/data-model.md` gives all of these.
- `t-scheduler`'s ordering function takes the share items, not an executing-jobs count, and its aging parameter defaults to 10 rounds. `t-capacity-accounting` counts executing jobs from `acquired`, not from `job.start`, since an acquired job is already the agent's.
- A priority class can wait indefinitely while a higher class keeps a queue busy. That is Buildkite's priority semantics, which R15 requires; R16's bound applies within the highest class.
- A pass's `Query` of share items reads one item per pipeline with runnable work or environments in the queue; empty share items are deleted.
- The spending estimate is approximate between reconciler sweeps and is never a billing guarantee.
