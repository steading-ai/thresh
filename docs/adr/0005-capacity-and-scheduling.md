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

## Accounting

Two counts are kept, and neither includes queued work (R11).

- **Environments.** An environment counts from its reservation, when it is written as `requested`, until it ends as `terminated` or `failed` (ADR 0002). That span covers provisioning, booting, the job, artifact transfer and teardown, which is everything a backend bills. The reservation transaction increments every counter that applies, and the release transaction, run when the environment ends, decrements them (`docs/data-model.md`, "Reservation transaction" and "Release transaction"). Capacity is never released when the job finishes: the environment is still draining and still billed.
- **Executing jobs.** A job counts from `acquired` until it reaches a terminal state. Counters per queue and per pipeline are incremented by the edge's acquire write and decremented by the terminal transition, each in the same transaction as the state change. They limit nothing; they are reported (`capacity.Snapshot`) and feed the spending estimate.

A job that is `pending`, `waiting` or `runnable` counts as neither. A job in `provisioning` is counted only through its environment.

## Limits

| Limit | Scope | Required | Measures |
|---|---|---|---|
| global | the deployment | yes | environments; optionally vCPUs and memory too |
| queue | one queue | no | environments |
| pipeline | one pipeline, across its queues | no | environments |

**Where they live.** Operators set limits in configuration (`threshctl` and the `operate` scope of the native API); they are stored on the counter items. The global counter is created at installation with its limit, so a reservation can't proceed without one (R12).

**Precedence (R13).** A pipeline's YAML can only lower its effective limit, never raise it. A pipeline that declares a limit gets the minimum of the operator's pipeline limit, if any, and its own; with no operator pipeline limit, its own value applies. Nothing in YAML touches the global or queue limits. `EffectiveLimits(pipeline, queue)` returns the minimum that applies at each scope.

**vCPUs and memory.** DynamoDB condition expressions can compare but not add, so a resource limit is kept as headroom rather than as a count. The global item holds `vcpu_free` and `memory_free`; a reservation conditions on `vcpu_free >= :vcpu AND memory_free >= :memory` and subtracts its environment template's size, and the release adds it back. Changing a limit adds the difference to the headroom. The environment limit stays a count, `in_use < #limit`, as `docs/data-model.md` gives it. An operator using EC2 sets the global vCPU limit at or below the account's vCPU quota, so the limit refuses before the quota does.

**Atomicity.** Every limit that applies is checked in the one `TransactWriteItems` that reserves the environment (`docs/data-model.md`, "Reservation transaction"): conditional increments of the global, queue and pipeline counters, the concurrency group, the job's state, the environment's creation and the spending ledger. Any failed condition cancels the whole transaction, so two passes for different queues racing for the last global slot commit exactly one reservation, and the other job stays `runnable` (R12, R14).

## Cluster limit decision

There is no cluster limit. A queue belongs to exactly one cluster, so a cluster's environments are the sum of its queues', and queue limits already bound it; an operator who wants a cluster ceiling sets its queues' limits to add up to it. A cluster counter would add an item, two write units and a contention point to every reservation, and it enables no policy that queue limits plus the global limit can't express, since every queue reservation already passes through the global counter. A concrete counter-case, such as queues that need to borrow one cluster-wide pool dynamically, would overturn this; none is known. `Cluster` has no limit field.

## Fairness

R16 requires that no pipeline starves. Three policies were weighed:

- **Strict FIFO** by Buildkite's order. Simple and faithful, but a build that uploads 500 jobs at one priority holds the queue until all 500 have environments, starving a pipeline with one job behind it.
- **Weighted fair queueing.** Shares capacity by weight per pipeline, but every pipeline needs a weight, which is configuration burden with no default that is right, and weights interact awkwardly with Buildkite's priority.
- **Fair share with aging**, chosen. It needs no configuration, keeps Buildkite's order inside each pipeline, and has a stated bound.

**Candidates.** A pass for queue Q reads Q's runnable jobs from the `runnable` index in Buildkite's order: priority descending, `scheduled_at` ascending, upload order, job ID. It considers only the highest priority class with any job it can reserve, so priority is never inverted (R15); Buildkite's priority orders and never pre-empts, so a lower class waits while a higher one has work it can reserve. Within that class, each pipeline's **head** is its first job, in Buildkite's order, that isn't blocked by its concurrency group or its pipeline limit. A pipeline with no unblocked job has no head and is not **eligible**.

**Rounds.** A round is one reservation committed in Q. A pass that reserves three environments runs three rounds. The queue's counter item counts rounds, and each pipeline's share item in Q, `SHARE#<queueID>` / `PIPELINE#<pipelineID>`, holds its environments in Q and `since`, the round it was last served or, if never served, the round in which a pass first saw it eligible.

**Selection.** Each round picks one eligible pipeline and reserves its head:

1. **Aging.** A pipeline whose head has been eligible while `round − since ≥ A` is promoted, where A is the aging threshold in rounds, operator configuration, default 10. Promoted pipelines go first, least recently served first: smallest `since`, then the head's `scheduled_at`, then pipeline ID.
2. **Fair share.** Otherwise the pipeline with the fewest environments in Q wins, ties broken by the head's `scheduled_at`, then upload order, then job ID.

Serving a pipeline sets its `since` to the current round and increments its environments in Q in the reservation transaction; the release decrements them. Fair share counts environments, not executing jobs, because a pipeline with environments still booting is already holding capacity.

**The bound.** Let pipeline B's head become eligible in round r, and let N be the number of eligible pipelines in its priority class at that round, B included. Counting only rounds in which B is eligible and its class is the highest Q can reserve, B's head is reserved within **A + N − 1 rounds**: with the default A = 10, N + 9. B is promoted no later than A rounds after r. From then on every round serves a promoted pipeline in least-recently-served order, and only pipelines whose `since` is not later than B's can precede it: at most the other N − 1 eligible at round r, each at most once, since serving one moves its `since` past B's. A pipeline that becomes eligible after r has a later `since` and can't overtake B once B is promoted.

In the scenario of 500 runnable jobs in pipeline A and one in pipeline B, at one priority in one queue, with capacity freeing one slot at a time: N = 2, so B's job is reserved within 11 rounds, and in practice in the first round, because B has fewer environments in the queue.

**Correctness never depends on fairness.** Two passes for one queue running at once, or a stale `since`, can only change which job is chosen; limits are enforced by the transaction's conditions alone (ADR 0003, "Scheduling serialization"). The reconciler's starvation check enqueues a pass for any queue whose oldest runnable job has waited longer than an operator threshold, and reports it.

## Interplay

A pass checks each candidate in this order, and the first check that fails decides what happens:

1. **Buildkite concurrency group (R15).** The job's group has a free slot for its step's current `concurrency`, and, under `ordered`, no job of the group with an earlier `scheduled_at` is still waiting. A job that fails this check is skipped: it consumes no capacity and blocks no other pipeline's job, and its pipeline's next job may be the head instead. `block` and `input` steps break groups exactly as Buildkite documents. This check is Buildkite semantics, kept separate from operator limits in code and in reporting, so an operator never confuses a group waiting with capacity exhausted.
2. **Operator limits (R12, R13).** A full global limit, or global vCPU or memory headroom, ends the pass: nothing in the deployment can be reserved. A full queue limit ends the pass for Q. A full pipeline limit makes that pipeline ineligible for the rest of the pass.
3. **Spending (R18).** A reached spending limit ends the pass; nothing new is provisioned anywhere until the estimate falls.
4. **Backend rate limiter (R19).** The pass reserves no more environments than the backend's `Limits` token bucket allows in the time it takes to provision them (ADR 0002, "The execution contract"). When the provisioner meets a `CapacityError`, the environment stays `requested` and is retried with jittered backoff after `RetryAfter`, and the queue's next pass is delayed by the same interval through the `Timers` port. A quota refusal, such as EC2's vCPU quota, is a `CapacityError` too; when its retries are exhausted the environment fails, its capacity is released, and the job returns to `runnable` without spending an attempt (ADR 0002).

Checks 1 to 3 are first made against the counters the pass has read, to avoid futile transactions, and then enforced by the transaction's conditions; the transaction's cancellation reasons name the item that refused (`docs/data-model.md`, "When a transaction is cancelled"). Work refused by any check stays queued and is never rejected (R14). Every release, limit change, ledger change and backoff expiry enqueues a pass for the queues it affects (ADR 0003), so scheduling stays event-driven (R17).

## Expiry

A job that isn't acquired expires a fixed time after it was **created**, as Buildkite measures it. The time is deployment configuration, default 30 days, range 1 minute to 30 days. The deadline is armed when the job is created, through the `Timers` port of ADR 0003 (EventBridge Scheduler, since it is longer than 15 minutes), and disarmed when the job is acquired or reaches a terminal state. A job returned to `runnable` keeps its original due time. When it fires, a conditional transition, guarded by the deadline's epoch and by the job still being unacquired, moves the job to `expired` and fails its build. Expiry releases no capacity: a job that isn't acquired holds none, except through an environment, which ends and releases on its own path. ADR 0003's timer table measures the expiry from creation accordingly.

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

The job payload's `priority` is free-form on the wire (Q-006-11, Q-015-07), so Thresh decides what it sends. Thresh sends the step's integer priority, with Buildkite's meaning, as a JSON number. The node that commissioned this ADR proposed a decimal string, but the pinned agent decodes the job's `priority` into a Go `int` (`api/jobs.go` L34 at `1b991151`), so a string would fail to decode the whole job; the agent uses the value only as a metrics label (`docs/specs/006-job-acquisition.md`). Pipeline upload accepts priorities in the signed 32-bit range, which the `runnable` index's sort key can order. The free-form string in Q-015-07 is the agent's own registration `priority`, which matters only to dispatch; Thresh dispatches nothing and ignores it. This resolves Q-006-11 for Thresh.

## Rejected alternatives

- **Per-job polling admission**, where each runnable job retries its own reservation on a timer. It runs compute while idle, contrary to R17, and contending jobs retry in an arbitrary order that no fairness bound can be stated for.
- **A global scheduler lock.** It serializes every queue behind every other, and a holder that dies holds scheduling until its lease expires. Per-queue serialization plus conditional transactions give the same safety without coupling queues (ADR 0003).
- **Organization-level limits.** The deployment is the tenant (`docs/architecture.md`, decision 9), so the global limit already is the organization's limit; a second one would be a duplicate counter.
- **An RBAC model for limits.** Configuration is not authority. Who may change a limit is decided by the `operate` token scope (R31), and limits themselves grant nothing to anyone.
- **A cluster limit**, for the reasons in "Cluster limit decision".
- **Fair share by executing jobs** rather than environments. It undercounts a pipeline whose environments are still booting, which would let it take more capacity while holding it.

## Consequences

- Every reservation writes the global counter and the month's ledger, so those two items cap throughput at about 250 reservation-and-release cycles per second (`docs/data-model.md`, "Hot keys"); sharding is the documented fallback.
- The reservation transaction gains the pipeline's share item in its queue, and the release decrements it; the queue counter's update also counts the round. `docs/data-model.md` lists both.
- `t-scheduler`'s ordering function takes the share items, not an executing-jobs count, and its aging parameter defaults to 10 rounds.
- A priority class can wait indefinitely while a higher class keeps a queue busy. That is Buildkite's priority semantics, which R15 requires; R16's bound applies within the highest class that can be reserved.
- The spending estimate is approximate between reconciler sweeps and is never a billing guarantee.
