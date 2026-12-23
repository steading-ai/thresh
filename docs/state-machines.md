# State machines

Thresh keeps three lifecycles apart (R2, `docs/architecture.md` decision 1): a build, a job attempt, and the execution environment that runs one job attempt. Each is a pure transition table in `internal/domain/state`: a `(state, event)` pair maps to the next state and the effects the caller carries out. The tables do no I/O. `internal/store` persists the new state with a conditional write on the entity's `Version`, which every accepted event increments, and the reactor, the timers and the edge carry out the effects. An event a state doesn't accept is refused with `ErrIllegalTransition` and dropped, which is how stale and repeated events end.

[ADR 0002](adr/0002-execution-model.md) decides the job and environment lifecycles and [ADR 0003](adr/0003-events-and-deadlines.md) the deadlines; this document shows the tables that implement them.

## How the machines meet

- A job finishes only on an accepted `finish`, or on a server-decided outcome: `canceled`, `timed_out`, `lost` or `expired`. An environment event alone never finishes a job. On an `acquired` or `running` job, `exited`, `terminated` and `lost` make it `lost` (the lost rule); on a `canceling` or `timing_out` job they change nothing, and the termination grace ends it.
- Every terminal job state has the effects `TerminateEnv` and `RevokeJobToken` (R1, R24). `TerminateEnv` is the environment's `job_ended` event, which drains it.
- An environment that ends while its job is still `provisioning` doesn't change the job directly. The reactor counts such environments for the job and sends `requeue`, or `give_up` at the third, as ADR 0002 describes. A ping from an agent whose job is still `provisioning` is handled the same way.
- A terminal state accepts no event but a reopening one. A build that ended `passed` or `failed` is reopened to `running` when one of its jobs is retried by hand, as Buildkite returns such a build to a state that isn't terminal; its lifetime is armed again, due when it was first, counted from the build's creation. A canceled build is never reopened, as Buildkite refuses a retry in one. The same retry reopens each of the build's `skipped` jobs to `pending`, for the build's evaluation to decide again: Buildkite leaves a job a failed dependency stopped `waiting_failed`, not finished, so it runs once a retry of that dependency passes.
- An environment the backend refuses for now stays `requested`: no move arms its `launch_retry`, which the provisioner arms at the refusal's `RetryAfter` and whose firing launches it again, and every move out of `requested`, and every move to `draining` or an ended state, disarms it ([ADR 0005](adr/0005-capacity-and-scheduling.md), check 4). When the retries run out it takes `capacity_exhausted`, as on a refusal that isn't retryable.
- `ArmTimer` effects carry only the deadline's kind. The caller computes when it falls from the step and queue configuration. A job's expiry is armed only the first time it becomes runnable.
- Pipeline semantics, such as dependency readiness, concurrency groups and retry rules, live in `internal/pipeline` and send the events these machines consume. `docs/dependencies.md` gives the readiness and build state rules.
- Only `canceling`, `canceled`, `timing_out` and `timed_out` reach the agent, through `job.state`. Thresh's `runnable`, `provisioning` and `acquired` stand where Buildkite has `scheduled`, `assigned` and `accepted`.

## The tables

The rest of this document is generated from the tables by `go run ./internal/domain/state/cmd/statediagram`; a unit spec fails when it is stale.

<!-- statediagram:begin -->

### Build

```mermaid
stateDiagram-v2
    [*] --> creating
    creating --> scheduled: schedule
    creating --> failed: pipeline_failed
    creating --> not_run: not_run
    scheduled --> skipped: skip
    scheduled --> running: start
    scheduled --> failing: job_failed
    running --> failing: job_failed
    failing --> running: recovered
    scheduled --> blocked: block
    running --> blocked: block
    blocked --> running: unblock
    scheduled --> passed: all_passed
    running --> passed: all_passed
    scheduled --> failed: all_done_with_failures
    running --> failed: all_done_with_failures
    failing --> failed: all_done_with_failures
    blocked --> failed: all_done_with_failures
    creating --> canceled: cancel
    scheduled --> canceling: cancel, lifetime
    running --> canceling: cancel, lifetime
    failing --> canceling: cancel, lifetime
    blocked --> canceling: cancel, lifetime
    canceling --> canceled: jobs_settled
    passed --> running: reopen
    failed --> running: reopen
    passed --> [*]
    failed --> [*]
    canceled --> [*]
    skipped --> [*]
    not_run --> [*]
```

Created in `creating`, with effects: `ArmTimer(build_lifetime)`.

| From | Event | To | Effects |
|---|---|---|---|
| `creating` | `schedule` | `scheduled` | none |
| `creating` | `pipeline_failed` | `failed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `creating` | `not_run` | `not_run` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `scheduled` | `skip` | `skipped` | `CancelJobs`, `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `scheduled` | `start` | `running` | none |
| `scheduled` | `job_failed` | `failing` | none |
| `running` | `job_failed` | `failing` | none |
| `failing` | `recovered` | `running` | none |
| `scheduled` | `block` | `blocked` | none |
| `running` | `block` | `blocked` | none |
| `blocked` | `unblock` | `running` | none |
| `scheduled` | `all_passed` | `passed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `running` | `all_passed` | `passed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `scheduled` | `all_done_with_failures` | `failed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `running` | `all_done_with_failures` | `failed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `failing` | `all_done_with_failures` | `failed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `blocked` | `all_done_with_failures` | `failed` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `creating` | `cancel` | `canceled` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `scheduled` | `cancel` | `canceling` | `CancelJobs` |
| `running` | `cancel` | `canceling` | `CancelJobs` |
| `failing` | `cancel` | `canceling` | `CancelJobs` |
| `blocked` | `cancel` | `canceling` | `CancelJobs` |
| `canceling` | `jobs_settled` | `canceled` | `PublishBuildFinished`, `DisarmTimer(build_lifetime)` |
| `scheduled` | `lifetime` | `canceling` | `CancelJobs` |
| `running` | `lifetime` | `canceling` | `CancelJobs` |
| `failing` | `lifetime` | `canceling` | `CancelJobs` |
| `blocked` | `lifetime` | `canceling` | `CancelJobs` |
| `passed` | `reopen` | `running` | `ArmTimer(build_lifetime)` |
| `failed` | `reopen` | `running` | `ArmTimer(build_lifetime)` |

### Job

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> waiting: wait
    pending --> runnable: dependencies_met
    waiting --> runnable: dependencies_met
    pending --> limiting: limit
    waiting --> limiting: limit
    limiting --> limited: slot_unavailable
    limiting --> runnable: slot_acquired
    limited --> runnable: slot_acquired
    pending --> blocked: block
    waiting --> blocked: block
    blocked --> unblocked: unblock
    pending --> broken: invalid
    pending --> triggering: trigger
    waiting --> triggering: trigger
    triggering --> triggered: child_created
    triggering --> finished: child_created_async, trigger_failed
    triggered --> finished: child_ended
    pending --> skipped: dependency_failed
    waiting --> skipped: dependency_failed
    skipped --> pending: reopen
    pending --> canceled: cancel
    waiting --> canceled: cancel
    blocked --> canceled: cancel
    limiting --> canceled: cancel
    limited --> canceled: cancel
    runnable --> canceled: cancel
    provisioning --> canceled: cancel
    triggering --> canceled: cancel
    triggered --> canceled: cancel
    acquired --> canceling: cancel
    running --> canceling: cancel
    runnable --> expired: expire
    runnable --> provisioning: reserve
    runnable --> waiting: unplace
    provisioning --> runnable: requeue
    provisioning --> lost: give_up
    provisioning --> acquired: acquire
    acquired --> running: start
    running --> finished: finish
    canceling --> canceled: finish, start_refused, termination_grace, ping
    timing_out --> timed_out: finish, termination_grace, ping
    running --> timing_out: timeout
    acquired --> lost: accepted_not_started, heartbeat_loss, ping, exited, terminated, lost
    running --> lost: heartbeat_loss, ping, exited, terminated, lost
    unblocked --> [*]
    finished --> [*]
    canceled --> [*]
    timed_out --> [*]
    lost --> [*]
    expired --> [*]
    skipped --> [*]
    broken --> [*]
```

Created in `pending`, with effects: none.

| From | Event | To | Effects |
|---|---|---|---|
| `pending` | `wait` | `waiting` | none |
| `pending` | `dependencies_met` | `runnable` | `ArmTimer(job_expiry)` |
| `waiting` | `dependencies_met` | `runnable` | `ArmTimer(job_expiry)` |
| `pending` | `limit` | `limiting` | none |
| `waiting` | `limit` | `limiting` | none |
| `limiting` | `slot_unavailable` | `limited` | none |
| `limiting` | `slot_acquired` | `runnable` | `ArmTimer(job_expiry)` |
| `limited` | `slot_acquired` | `runnable` | `ArmTimer(job_expiry)` |
| `pending` | `block` | `blocked` | none |
| `waiting` | `block` | `blocked` | none |
| `blocked` | `unblock` | `unblocked` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `pending` | `invalid` | `broken` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `pending` | `trigger` | `triggering` | none |
| `waiting` | `trigger` | `triggering` | none |
| `triggering` | `child_created` | `triggered` | none |
| `triggering` | `child_created_async` | `finished` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `triggering` | `trigger_failed` | `finished` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `triggered` | `child_ended` | `finished` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `pending` | `dependency_failed` | `skipped` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `waiting` | `dependency_failed` | `skipped` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `skipped` | `reopen` | `pending` | none |
| `pending` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `waiting` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `blocked` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `limiting` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `limited` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `runnable` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `provisioning` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `triggering` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `triggered` | `cancel` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `acquired` | `cancel` | `canceling` | `ArmTimer(termination_grace)` |
| `running` | `cancel` | `canceling` | `ArmTimer(termination_grace)` |
| `runnable` | `expire` | `expired` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `runnable` | `reserve` | `provisioning` | none |
| `runnable` | `unplace` | `waiting` | `DisarmTimer(job_expiry)` |
| `provisioning` | `requeue` | `runnable` | `ArmTimer(job_expiry)` |
| `provisioning` | `give_up` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `provisioning` | `acquire` | `acquired` | `DisarmTimer(job_expiry)`, `DisarmTimer(acquire_window)`, `ArmTimer(accepted_not_started)` |
| `acquired` | `start` | `running` | `DisarmTimer(accepted_not_started)`, `ArmTimer(job_timeout)` |
| `running` | `finish` | `finished` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `canceling` | `finish` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `canceling` | `start_refused` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `timing_out` | `finish` | `timed_out` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `timeout` | `timing_out` | `ArmTimer(termination_grace)` |
| `canceling` | `termination_grace` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `timing_out` | `termination_grace` | `timed_out` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `accepted_not_started` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `heartbeat_loss` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `heartbeat_loss` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `ping` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `ping` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `canceling` | `ping` | `canceled` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)` |
| `timing_out` | `ping` | `timed_out` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `exited` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `exited` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `terminated` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `terminated` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `acquired` | `lost` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |
| `running` | `lost` | `lost` | `TerminateEnv`, `RevokeJobToken`, `ReleaseConcurrency`, `NotifyBuild`, `DisarmTimer(accepted_not_started)`, `DisarmTimer(termination_grace)`, `DisarmTimer(job_timeout)`, `DisarmTimer(job_expiry)`, `ArmRetryEvaluation` |

### Environment

```mermaid
stateDiagram-v2
    [*] --> requested
    requested --> provisioning: provision_accepted
    requested --> failed: capacity_exhausted
    provisioning --> booting: launched, running
    provisioning --> failed: failed
    booting --> failed: failed
    requested --> bound: registered
    provisioning --> bound: registered
    booting --> bound: registered
    bound --> bound: provision_accepted, interrupted
    provisioning --> draining: exited, lost, job_ended, stop_requested, acquire_window, lifetime
    booting --> draining: exited, lost, job_ended, stop_requested, acquire_window, lifetime
    bound --> draining: exited, lost, job_ended, stop_requested, acquire_window, lifetime, ping, heartbeat_loss
    provisioning --> provisioning: interrupted
    booting --> booting: interrupted
    draining --> draining: interrupted, teardown_grace
    requested --> draining: job_ended, stop_requested, acquire_window, lifetime
    draining --> terminated: terminate_confirmed
    terminated --> [*]
    failed --> [*]
```

Created in `requested`, with effects: `ArmTimer(acquire_window)`, `ArmTimer(env_lifetime)`.

| From | Event | To | Effects |
|---|---|---|---|
| `requested` | `provision_accepted` | `provisioning` | `DisarmTimer(launch_retry)` |
| `requested` | `capacity_exhausted` | `failed` | `CallTerminate`, `ReleaseCapacity`, `RevokeAgentToken`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(teardown_grace)`, `DisarmTimer(env_lifetime)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `launched` | `booting` | none |
| `provisioning` | `running` | `booting` | none |
| `provisioning` | `failed` | `failed` | `CallTerminate`, `ReleaseCapacity`, `RevokeAgentToken`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(teardown_grace)`, `DisarmTimer(env_lifetime)`, `DisarmTimer(launch_retry)` |
| `booting` | `failed` | `failed` | `CallTerminate`, `ReleaseCapacity`, `RevokeAgentToken`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(teardown_grace)`, `DisarmTimer(env_lifetime)`, `DisarmTimer(launch_retry)` |
| `requested` | `registered` | `bound` | `ArmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `registered` | `bound` | `ArmTimer(heartbeat_loss)` |
| `booting` | `registered` | `bound` | `ArmTimer(heartbeat_loss)` |
| `bound` | `provision_accepted` | `bound` | none |
| `provisioning` | `exited` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `exited` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `exited` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `lost` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `lost` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `lost` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `interrupted` | `provisioning` | `RecordInterruption` |
| `booting` | `interrupted` | `booting` | `RecordInterruption` |
| `bound` | `interrupted` | `bound` | `RecordInterruption` |
| `draining` | `interrupted` | `draining` | `RecordInterruption` |
| `requested` | `job_ended` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `job_ended` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `job_ended` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `job_ended` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `requested` | `stop_requested` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `stop_requested` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `stop_requested` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `stop_requested` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `requested` | `acquire_window` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `acquire_window` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `acquire_window` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `acquire_window` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `requested` | `lifetime` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `provisioning` | `lifetime` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `booting` | `lifetime` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `lifetime` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `ping` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `bound` | `heartbeat_loss` | `draining` | `ArmTimer(teardown_grace)`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(launch_retry)` |
| `draining` | `teardown_grace` | `draining` | `CallTerminate` |
| `draining` | `terminate_confirmed` | `terminated` | `ReleaseCapacity`, `RevokeAgentToken`, `DisarmTimer(acquire_window)`, `DisarmTimer(heartbeat_loss)`, `DisarmTimer(teardown_grace)`, `DisarmTimer(env_lifetime)`, `DisarmTimer(launch_retry)` |

<!-- statediagram:end -->
