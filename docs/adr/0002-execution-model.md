# ADR 0002: Execution model

Status: accepted

## Context

Thresh runs every job attempt in its own disposable execution environment, with the unmodified `buildkite-agent` v4.15.0 in acquire-job mode, behind a backend-neutral execution contract (`docs/architecture.md` decisions 1 and 2). This ADR fixes that contract, the two state machines every execution, edge and provisioning component implements, how the agent is started, and how the environment is torn down. It serves R1–R5, R9, R19 and R21 in `docs/requirements.md`.

The protocol facts it rests on come from `docs/specs/`:

- **Acquire-job mode.** `buildkite-agent start --acquire-job <id>` registers with `ignore_in_dispatches: true` and the `acquire-job` feature, requires `--spawn 1`, and acquires the job before any ping while heartbeats already run (`docs/specs/003-agent-lifecycle.md` "Run modes", `docs/specs/006-job-acquisition.md` "Acquire-job mode end to end"). The ping loop starts only after the job, and its only purpose is to detect `pause`: the first action that is not `pause` makes the worker exit (`docs/specs/004-dispatch-polling.md`).
- **Registration with an acquisition token.** The registration token may be a job acquisition token. A register `422` whose message is exactly `Job is not eligible for job acquisition registration` makes the agent exit 27 (`docs/specs/002-authentication-and-credentials.md` "Registration token", `docs/specs/003-agent-lifecycle.md` agent.register).
- **Acquire retries.** `job.acquire` makes up to 7 attempts within 330 s. `423` means the job waits for a dependency and honours `Retry-After` in plain decimal seconds; `422` rejects (exit 27); `429` and `5xx` are retried; other `4xx` give up (`docs/specs/006-job-acquisition.md` job.acquire).
- **Ping failures end the loop.** A recoverable ping failure (`429`, `5xx`, a transport error, an undecodable body) is forwarded as action `""`, which is not `pause` and so also ends the post-job loop (Q-004-06). A non-retryable `4xx` ends it through the unrecoverable-error path, and in `poll-only` mode the worker stops with an error; a `disconnect` is honoured only in a `2xx` (`docs/specs/004-dispatch-polling.md` "Ping failures").
- **Heartbeat failures.** A heartbeat answered with a `4xx` other than `429` stops the worker and cancels its job; a server that doesn't want that must not answer heartbeats so (`docs/specs/003-agent-lifecycle.md` agent.heartbeat).
- **No signal for stranded jobs.** Nothing tells the server that a job was accepted or acquired but never started, or started but never finished (`docs/specs/006-job-acquisition.md` "State machines", Q-006-05, Q-007-01, Q-007-02).
- **Intervals.** `heartbeat_interval`, `ping_interval` and `job_status_interval` must be positive integers, or the agent panics (`docs/specs/003-agent-lifecycle.md` "Zero or invalid intervals").

## The execution contract

```go
type Backend interface {
	// Provision starts the environment spec describes. Idempotent by spec.ID:
	// a repeat for an environment already provisioning or running succeeds
	// without starting a second one.
	Provision(ctx context.Context, spec EnvSpec) error
	// Terminate stops an environment. Idempotent: it succeeds for an
	// environment already terminating, terminated or unknown.
	Terminate(ctx context.Context, envID string) error
}
```

`Provision` returns once the backend has accepted the request, not once the environment runs. A backend that has no capacity returns `*CapacityError{Retryable: true, RetryAfter: d, Reason: ...}`; a backend that is throttled returns the same type with the throttle's delay. Neither panics, and the scheduler treats both as "try again later", not as a failed attempt.

Every `Provision` call passes through the backend's limiter first: a token bucket sized to the backend's documented rate limits, with jittered exponential backoff on throttling and capacity errors (R19). The limiter's state is per backend and per region.

The backend reports lifecycle events to the control plane, which records them as environment transitions:

| Event | Meaning |
|---|---|
| `launched` | the backend created the environment (an instance ID, a task ARN) |
| `running` | the environment is running the agent's entry point |
| `exited{code}` | the agent process or the environment exited with `code` |
| `lost` | the backend no longer knows the environment (its host vanished) |
| `interrupted{notice}` | the backend will reclaim the environment, with the notice it gave (Spot's two minutes) |
| `failed{reason}` | the environment could not be started (image pull, launch error) |

Events can arrive late, twice or out of order. Each transition is a conditional write on the environment's state, so a stale event fails its condition and is dropped.

### `EnvSpec`

| Field | Meaning |
|---|---|
| `ID` | the environment ID, a ULID; also the backend's idempotency key |
| `JobID` | the job attempt the environment exists for |
| `Queue` | the queue whose template the environment came from |
| `Resources` | CPU, memory, disk and architecture, from the queue template |
| `Image` | a container image digest or an AMI ID |
| `BootstrapCredential` | a reference to the acquisition token (a secret ARN or parameter name), never the token itself, so it never appears in logs or backend APIs |
| `Endpoint` | the edge's `/v3` URL |
| `Deadline` | when the environment must be gone whatever happens, the job's timeout plus grace |

## Environment states

```mermaid
stateDiagram-v2
    [*] --> requested: scheduler reserves capacity
    requested --> provisioning: Provision accepted
    requested --> failed: capacity error, retries exhausted
    provisioning --> booting: launched
    provisioning --> failed: failed{reason}
    booting --> bound: agent registers with the acquisition token
    booting --> draining: acquire window expires
    bound --> draining: finish accepted, or job ends server-side
    bound --> draining: exited, lost or interrupted
    draining --> terminated: backend confirms exit
    failed --> [*]
    terminated --> [*]
```

`bound` means an agent has registered with this environment's acquisition token; from then on the edge knows which agent owns the job. `draining` means the control plane has called `Terminate` and waits for the backend to confirm. An environment in `failed` never ran the job: its job returns to `runnable` without spending a retry attempt.

## Job states

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> waiting: has unmet dependencies
    pending --> runnable: control plane
    waiting --> runnable: control plane, dependencies met
    waiting --> skipped: control plane, dependency failed
    runnable --> provisioning: control plane reserves an environment
    runnable --> expired: control plane, expiry deadline
    provisioning --> runnable: control plane, environment failed
    provisioning --> acquired: agent, job.acquire
    acquired --> running: agent, job.start
    running --> finished: agent, job.finish
    acquired --> lost: control plane, accepted-not-started deadline
    running --> lost: control plane, environment gone or heartbeat lost
    running --> timing_out: control plane, job timeout
    timing_out --> timed_out: agent finish, or termination grace
    provisioning --> canceled: control plane, cancel before acquire
    acquired --> canceling: control plane, cancel
    running --> canceling: control plane, cancel
    canceling --> canceled: agent finish, or termination grace
    runnable --> broken: control plane, invalid step
    finished --> [*]
    lost --> [*]
    canceled --> [*]
    timed_out --> [*]
    expired --> [*]
    skipped --> [*]
    broken --> [*]
```

The agent drives three transitions: `job.acquire`, `job.start` and `job.finish`. `finished` carries the outcome: `passed`, `failed` or `soft_failed`, from the exit status and the step's soft-fail rules. Every other transition is the control plane's, driven by the scheduler, the reactor or a deadline (ADR 0003).

**The lost rule (R2).** If the agent exits or the environment is terminated before the edge accepts a `finish`, the job becomes `lost` with exit status −1, and the retry rules decide whether a new attempt (with a new environment) is created. The same holds when the agent stops because a heartbeat or ping failed: the heartbeat-loss deadline finds it.

## Agent bootstrap

The environment runs exactly:

```sh
buildkite-agent start \
  --acquire-job "$JOB" \
  --ping-mode poll-only \
  --endpoint "$EDGE/v3" \
  --token "$ACQ_TOKEN" \
  --name "thresh-$ENV" \
  --spawn 1 \
  --tags "queue=$QUEUE"
```

`$ACQ_TOKEN` is a job acquisition token scoped to this environment and job. The edge refuses registration with it (the exact exit-27 message) for any job other than the one it names, or once the environment has left `booting`. `poll-only` keeps the agent off streaming dispatch, which Thresh doesn't implement. The register response always carries positive `heartbeat_interval`, `ping_interval` and `job_status_interval`.

Configuration reaches the agent through the backend: environment variables for container backends, user data for EC2. Either way the token arrives as a reference the environment resolves with its own short-lived role, so it never sits in a task definition or user data; ADR 0004 (planned) fixes the credential mechanics.

## Teardown

Teardown is the control plane's, whatever the agent does after `finish`:

- **Post-job ping.** Because the agent pings only after its job, any ping from a `bound` environment means the agent has finished running the job. The edge answers it with a `2xx` and `{"action":"disconnect"}`, a non-`pause` action that ends the loop cleanly. The edge never answers `pause` to an environment's agent, and never answers a ping or heartbeat from an environment's own agent with a non-retryable `4xx` unless it means the worker to stop (its credentials were revoked, or the job was canceled and its grace expired).
- **Termination.** When the job's `finish` is accepted, or the job reaches a server-side outcome, the environment moves to `draining` and the control plane calls `Terminate` after a grace period, armed as a deadline (ADR 0003). It doesn't wait for the agent to disconnect: an agent that hangs is killed with its environment, and an agent that exits early (on `disconnect`, on `""` after a `5xx`, on an unrecoverable error) only shortens the wait.
- **Mid-job loss.** An agent that stops mid-job, because a heartbeat failed or the process died, sends nothing more. The heartbeat-loss deadline makes the job `lost`, and the environment drains.

## Acquire semantics

- `423` with `Retry-After` when the job exists but isn't `provisioning` yet. Thresh provisions only runnable jobs, so this arises only when a job went back to waiting after its environment was requested; the agent's 7 attempts within 330 s bound the wait, and the acquire-window deadline drains an environment that never acquires.
- `422` when the job is canceled, terminal, or owned by another environment.
- A repeated acquire by the environment that already owns the job returns the job, not `422`, so a response lost in transit doesn't strand it (Q-014-09, Q-006-04).

`core`-library clients send `start`, chunks and `finish` with the agent access token instead of the job token (`docs/specs/002-authentication-and-credentials.md` "Job token"). Thresh runs only `buildkite-agent start`, which uses the job token, but the edge accepts the agent token for those calls only from the agent registered for the environment that owns the job. Exit 28 for a locked job is unreachable at the agent baseline (Q-006-06), so nothing depends on it.

## EC2 Fleet backend (designed, not implemented)

This section designs the EC2 backend so the contract is known to fit it; no implementation or Moto tests are in scope, since Moto models neither capacity errors, Spot interruption nor a booting agent.

- **One instant fleet per environment.** `CreateFleet` with `Type=instant` is a synchronous request that makes one attempt and returns the instances it launched with the errors for the rest (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instant-fleet.html>). One fleet per environment maps a fleet's errors to one `EnvSpec` and makes `ClientToken = EnvSpec.ID` the idempotency key. Batching one fleet per scheduling pass would save API calls but force the backend to split a partial result across environments and retry the shortfall itself; the per-environment fleet is chosen until API rate limits say otherwise.
- **Allocation.** `price-capacity-optimized`, which AWS calls "the best choice for most Spot workloads" (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-fleet-allocation-strategy.html>), with attribute-based `InstanceRequirements` built from the queue template's resources (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-fleet-attribute-based-instance-type-selection.html>).
- **On-Demand fallback.** There is no automatic Spot-to-On-Demand fallback: `OnDemandTargetCapacity` and `SpotTargetCapacity` are a fixed split (<https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_TargetCapacitySpecificationRequest.html>). When a queue allows it, a Spot request that launches nothing is followed by a second instant request for On-Demand; otherwise the backend returns a retryable `CapacityError`.
- **Interruption.** Spot gives a two-minute notice through EventBridge and instance metadata (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html>). An EventBridge rule maps the warning to `interrupted{notice}`; the job runs on, and if the instance goes before `finish`, the job is `lost` and retried.
- **Instance settings.** IMDSv2 required (`HttpTokens=required`) and `InstanceInitiatedShutdownBehavior=terminate`, so an agent that shuts its instance down ends it.
- **Rate limits.** RunInstances draws on a resource token bucket of 1,000 instances refilling at 2 per second (<https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html>). Whether `CreateFleet` draws on the same bucket is **unverified**: the page doesn't mention CreateFleet. The limiter assumes it does.
- **Quota preflight.** Spot and On-Demand vCPU quotas default to 5 vCPUs for the standard families and 0 for others, adjustable (<https://docs.aws.amazon.com/ec2/latest/instancetypes/ec2-instance-quotas.html>). The backend reads the quota from Service Quotas and refuses a template that can never fit, rather than failing every launch.
- **User data.** It is limited to 16 KB before base64 encoding (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/user-data.html>), and carries only the bootstrap script and the credential reference.
- **Termination.** `TerminateInstances` is idempotent: terminating an instance more than once succeeds each time (<https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_TerminateInstances.html>), which matches `Terminate`'s contract.
- **Launch latency** from `CreateFleet` to a running agent is **unverified**: AWS documents none, so the acquire window starts from measurements made when the backend is built.

## Rejected alternatives

- **Dispatch with `accept`** (long-lived agents pinging for work): it needs a standing poller fleet that costs money while idle and agent tokens that outlive their jobs.
- **`--disconnect-after-job` with agent-driven teardown**: the agent can't be trusted to exit, a hung process never does, and a ping failure makes it exit early anyway (Q-004-06), so teardown keyed to its exit would be both unreliable and racy. Thresh terminates environments itself and never passes `--disconnect-after-job`.
- **A Step Functions execution per job**: it duplicates the job's state outside DynamoDB, and Standard executions cap history at 25,000 events (<https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html>).

## Consequences

- Every backend implements `Provision`, `Terminate`, the six events and the limiter; the container backend is the first.
- The edge enforces token scoping (acquisition token per environment and job; agent token for job calls only from the owning environment) and the ping and heartbeat answers above.
- Deadlines from ADR 0003 (acquire window, accepted-not-started, heartbeat loss, termination grace) are what turn the protocol's silent failures into `lost` jobs.
