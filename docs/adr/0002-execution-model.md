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

The contract is [`internal/exec`](../../internal/exec/backend.go), and [`internal/exec/contract`](../../internal/exec/contract/suite.go) is its normative test: a Ginkgo suite every backend's specs run, so every backend keeps the same promises (R5).

```go
type Backend interface {
	// Provision starts the environment spec describes. Idempotent by spec.ID:
	// a repeat for an environment the backend already knows returns the same
	// Handle without starting a second one.
	Provision(ctx context.Context, spec EnvSpec) (Handle, error)
	// Terminate stops an environment. Idempotent: it succeeds for an
	// environment already terminating, terminated or unknown.
	Terminate(ctx context.Context, envID string) error
	// Describe returns the environment's handle, or ErrUnknown.
	Describe(ctx context.Context, envID string) (Handle, error)
	// Limits is the backend's rate-limit hint.
	Limits() Limits
}
```

`Provision` returns once the backend has accepted the request, not once the environment runs. A backend that has no capacity returns `*CapacityError{Retryable: true, RetryAfter: d, Reason: ...}`; a backend that is throttled returns the same type with the throttle's delay. Neither panics, and the scheduler treats both as "try again later", not as a failed attempt. An environment the backend accepts but can't start is reported as `failed{reason}`; `Provision` returns any other error only for a spec it can never accept.

`Limits` is a token bucket of `Burst` requests refilling at `Rate` per second, sized to the backend's documented rate limits (R19). The backend refuses a `Provision` beyond it with a retryable `CapacityError` whose `RetryAfter` is the time to the next token, and a repeat for an environment it already has is answered without spending one. The provisioner backs off on that error with jittered exponential backoff. The limiter's state is per backend and per region.

The backend reports lifecycle events to the control plane through the `Sink` it is built with, not through return values, and the control plane records them as environment transitions:

| Event | Meaning |
|---|---|
| `launched` | the backend created the environment (an instance ID, a task ARN) |
| `running` | the environment is running the agent's entry point |
| `exited{code}` | the agent process or the environment exited with `code` |
| `lost{reason}` | the backend no longer knows the environment (its host vanished) |
| `interrupted{notice}` | the backend will reclaim the environment, with the notice it gave (Spot's two minutes) |
| `failed{reason}` | the environment could not be started (image pull, launch error) |
| `terminated` | the environment is gone after `Terminate`; the domain's `terminate_confirmed` |

A backend emits one environment's events in a legal order: `launched` at most once, `running` and `interrupted` only after it, `exited` and `lost` before it too when an environment ends before the backend names it, `failed` never after `running`, nothing but `terminated` after `exited`, `lost` or `failed`, and nothing after `terminated` (`contract.CheckOrder`). Events can still arrive late, twice or out of order at the control plane. Each transition is a conditional write on the environment's state, so a stale event fails its condition and is dropped.

### `EnvSpec`

| Field | Meaning |
|---|---|
| `ID` | the environment ID, a ULID; also the backend's idempotency key |
| `JobID` | the job attempt the environment exists for |
| `Queue` | the queue whose template the environment came from |
| `Template` | the queue's environment template: the `Backend` it names, an `Image` (a container image digest or an AMI ID) and `Resources` (CPU, memory, ephemeral disk and architecture) |
| `BootstrapCredential` | a reference to the acquisition token (a secret ARN or parameter name), never the token itself, so it never appears in logs or backend APIs |
| `Endpoint` | the edge's `/v3` URL |
| `Env` | extra environment variables for the agent |
| `Deadline` | when the environment must be gone whatever happens: the job's timeout plus grace, or the queue's maximum job duration (default 24 hours) for a step with no timeout |

### Backends per queue

A deployment runs one default backend, and may run others by name. A queue's template names the backend its environments run on, or none for the default, and [`exec.Router`](../../internal/exec/router.go) provisions each environment on the one its spec's template names, refusing a name the deployment doesn't run. `Terminate` and `Describe` carry only an environment's ID, so the router looks up the backend that runs it in the control plane's own records, the one its queue's template names, rather than asking the backends, so a backend that can't be reached holds up only its own environments' teardown. It reads the queue's current template: an environment whose queue was deleted, or moved to another backend, while it ran is terminated on the default, and its own backend's agent runs until its heartbeat-loss or lifetime deadline drains it. Recording the backend on the environment would close that. A template naming a backend the deployment doesn't run is refused for good, as a non-retryable `CapacityError`, which fails the environment. The name is configuration; the domain passes it through and depends on no backend (R4). The local stack routes its `synthetic` queue to the synthetic backend ([`internal/exec/synthetic`](../../internal/exec/synthetic/doc.go)), whose agents run in the load driver, `cmd/thresh-load`, and every other queue to its default.

## Environment states

```mermaid
stateDiagram-v2
    [*] --> requested: scheduler reserves capacity
    requested --> provisioning: Provision accepted
    requested --> failed: capacity retries exhausted
    requested --> draining: job canceled, acquire window, lifetime
    requested --> bound: agent registers before Provision's acceptance is recorded
    provisioning --> booting: launched
    provisioning --> failed: failed{reason}
    provisioning --> bound: agent registers before launched arrives
    provisioning --> draining: exited, lost, job canceled, acquire window, lifetime
    booting --> bound: agent registers with the acquisition token
    booting --> failed: failed{reason}
    booting --> draining: exited, lost, job canceled, acquire window, lifetime
    bound --> draining: job outcome, exited, lost, ping, heartbeat loss, acquire window, lifetime
    draining --> terminated: teardown grace fires, Terminate confirmed
    failed --> [*]
    terminated --> [*]
```

- `requested`: the scheduler reserved capacity for one job attempt, and `Provision` hasn't been accepted yet. A fast backend's agent can register before the provisioner records the acceptance, since the provisioner publishes the acquisition token before calling `Provision`; the environment is then `bound`, and the late acceptance only records the backend's ref.
- `booting`: the backend launched the environment, and its agent hasn't registered yet.
- `bound`: an agent registered with this environment's acquisition token, so the edge knows which agent belongs to the job. The job may or may not have been acquired yet.
- `draining`: teardown is decided and the teardown-grace deadline is armed (ADR 0003); `Terminate` is called when it fires. The grace is zero when the job never started, and a few seconds after a job outcome, so the agent can disconnect on its own.
- `failed`: the environment could not be started. Entering `failed` calls `Terminate` at once, so anything half-created is reclaimed.

Three deadlines guard an environment. The **acquire window** is armed at `requested` and disarmed when its job is acquired, so it covers every state before acquire. **Heartbeat loss** is armed by each heartbeat once `bound` and disarmed on entering `draining`. The **environment lifetime**, `EnvSpec.Deadline`, is armed at `requested` and drains the environment whatever state it is in.

`interrupted{notice}` is recorded on the environment but changes no state: the job runs on, and the environment drains when the job reaches an outcome or the backend reports `exited` or `lost`.

**An environment that ends before its job is acquired.** When an environment leaves for `draining` or `failed` while its job is still `provisioning`, the job never ran: the edge never committed an acquire for it. The job returns to `runnable` without spending a retry attempt. Only environments that reached `provisioning` count toward a cap, including one the backend fails after accepting it, such as a launch EC2 refuses: after 3 consecutive environments for the same job end this way, the job becomes `lost` with exit status −1 and signal reason `stack_error` instead, so a template that can never boot can't loop forever. An environment whose agent never registers, or never acquires its job, is drained by its acquire window and ends this way. A capacity shortage (`requested → failed`) never counts: the job waits for capacity instead. Its expiry keeps the due time it got on first becoming runnable, so a return to `runnable` never extends it.

## Job states

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> waiting: control plane, unmet dependencies
    pending --> runnable: control plane
    pending --> broken: control plane, invalid step
    pending --> canceled: control plane, cancel
    waiting --> runnable: control plane, dependencies met
    waiting --> skipped: control plane, dependency failed
    waiting --> canceled: control plane, cancel
    runnable --> provisioning: control plane, environment reserved
    runnable --> canceled: control plane, cancel
    runnable --> expired: control plane, expiry deadline
    provisioning --> runnable: control plane, environment ended before acquire
    provisioning --> lost: control plane, third environment ended before acquire
    provisioning --> canceled: control plane, cancel before acquire
    provisioning --> acquired: agent, job.acquire
    acquired --> running: agent, job.start
    acquired --> canceling: control plane, cancel
    acquired --> lost: control plane, accepted-not-started, heartbeat loss, ping, environment gone
    running --> finished: agent, job.finish
    running --> canceling: control plane, cancel
    running --> timing_out: control plane, job timeout
    running --> lost: control plane, heartbeat loss, ping, environment gone
    canceling --> canceled: agent finish, or termination grace
    timing_out --> timed_out: agent finish, or termination grace
    finished --> [*]
    lost --> [*]
    canceled --> [*]
    timed_out --> [*]
    expired --> [*]
    skipped --> [*]
    broken --> [*]
```

The agent drives three transitions: `job.acquire`, `job.start` and `job.finish`. `finished` carries the outcome, `passed`, `failed` or `soft_failed`, from the exit status and the step's soft-fail rules. Every other transition is the control plane's, driven by the scheduler, the reactor or a deadline (ADR 0003).

**Cancel.** A job that hasn't been acquired is canceled at once, and its environment, if any, drains. A job in `acquired` or `running` enters `canceling`, which reaches a started job's agent through `job.state` (R22). An agent that hasn't started the job yet learns of it from `job.start`, which the edge answers with a `422`; the agent then drops the job without running it (`docs/specs/007-job-execution-lifecycle.md`, Q-007-01). `canceling` and `timing_out` both arm the termination-grace deadline, which ends them as `canceled` or `timed_out` if the agent's `finish` doesn't arrive first.

**The lost rule (R2).** If the agent exits or the environment is terminated before the edge accepts a `finish`, the job becomes `lost` with exit status −1 and no signal reason, and the retry rules decide whether a new attempt, with a new environment, is created. The same holds when the agent stops because a heartbeat or ping failed: the heartbeat-loss deadline finds it. Once a job has an outcome, its environment is `draining` and heartbeat loss is disarmed, so a heartbeat gap after `finish` changes nothing.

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
  --queue "$QUEUE"
```

`--queue` sets the agent's `queue=` tag. `--tags` must never carry `queue=`, because the agent exits fatally when it does (`docs/specs/003-agent-lifecycle.md` agent.register).

`$ACQ_TOKEN` is a job acquisition token scoped to this environment and job. The image passes it as `--token fd://3`, a pipe the agent reads once, so it never sits on a command line or in an environment a job can read (`docs/specs/002-authentication-and-credentials.md` "Registration token"). The edge refuses registration with it, with the exact exit-27 message, for any other job, and once the environment is `draining` or its job has an outcome. Register is retried after transport errors and `5xx`, so a repeated register with the same token before the job is acquired doesn't refuse. It returns the same agent with a freshly minted access token, and revokes the token whose response was lost. Once the job is acquired the token is spent, and a further register answers `401` ([ADR 0004](0004-credentials-and-isolation.md)). `poll-only` keeps the agent off streaming dispatch, which Thresh doesn't implement. The register response always carries positive `heartbeat_interval`, `ping_interval` and `job_status_interval`.

Configuration reaches the agent through the backend: environment variables for container backends; for EC2, the deployment's endpoint in the launch template's user data and the job in the instance's tags, which the instance reads from its metadata service. Either way the token arrives as a reference the environment resolves with its own short-lived role, so it never sits in a task definition or user data; [ADR 0004](0004-credentials-and-isolation.md) and `docs/security.md` fix the credential mechanics.

## Teardown

Teardown is the control plane's, whatever the agent does after `finish`:

- **The ping answer.** In acquire-job mode the agent pings only after its acquire-and-run step returns. That happens after it ran the job, or after an acquire that failed for any reason other than `422`: retries exhausted, another `4xx`, or the 330-second deadline. In the second case it never ran the job and exits 0 after its first non-`pause` action (`docs/specs/006-job-acquisition.md` "Acquire-job mode end to end"). Either way, a ping proves the agent is no longer running the job. The edge always answers an environment's agent with a `2xx` and `{"action":"disconnect"}`, never `pause`, and acts on the job's state:
  - a job still `provisioning` returns to `runnable`, as for an environment that ended before acquire;
  - a job `acquired` or `running` becomes `lost`;
  - a job in `canceling` or `timing_out` becomes `canceled` or `timed_out`, because the agent has dropped or abandoned it (an unstarted job canceled by the `422` on `job.start` ends here);
  - a job with an outcome is left alone.

  The environment then drains.
- **No accidental 4xx.** The edge never answers a ping or heartbeat from an environment's own agent with a non-retryable `4xx` unless it means the worker to stop: its credentials were revoked, or its job was canceled and the termination grace expired.
- **Termination.** When the job reaches an outcome, an accepted `finish` or a server-side one, the environment enters `draining`, and the teardown-grace deadline calls `Terminate` when it fires. The control plane doesn't wait for the agent to disconnect. An agent that hangs is killed with its environment. An agent that exits early (on `disconnect`, on `""` after a `5xx`, or on an unrecoverable error) only means the environment reports `exited` first. `Terminate` is called either way, so nothing is left running.
- **A job ending before its environment is launched.** A job's cancellation reaches its environment through the job's own records, and a build's cancellation reaches its jobs one record later still, so `Launch` can run first. Just before calling `Provision`, `Launch` reads the job and its build, and calls nothing when the job has ended or its build is canceling or has ended. The environment stays `requested`, holding its slot, until the job's end drains it, or its acquire window does if no end comes. A cancellation that lands between that read and `Provision`'s answer is the case below.
- **An environment drained before the backend accepted it.** Its job ended while it was `requested`. It keeps its slot until teardown, which runs after `Launch` has returned, because both react to the environment's own records in order. A `Launch` that created it meanwhile records the backend's ref on it, and teardown then calls `Terminate`, whose event ends it. Without a ref, teardown asks `Describe`. An environment the backend reports unknown was never created and no `terminated` event will come, so teardown ends it at once. This trusts `Describe` to know an environment as soon as `Provision` has created it, which matters only for a `Provision` that failed after creating it.
- **Mid-job loss.** An agent that stops mid-job, because a heartbeat failed or the process died, sends nothing more. The heartbeat-loss deadline makes the job `lost`, and the environment drains.

## Acquire semantics

- `423` with `Retry-After` when the job exists but is not yet provisioned for this environment. Thresh provisions only runnable jobs, so this arises only when a job went back to waiting after its environment was requested; the agent's 7 attempts within 330 s bound the wait, and the acquire-window deadline drains an environment that never acquires.
- `422` when the job is canceled, terminal, or owned by another environment.
- A repeated acquire by the environment that already owns the job returns the job, not `422`, so a response lost in transit doesn't strand it (Q-014-09, Q-006-04).

`core`-library clients send `start`, chunks and `finish` with the agent access token instead of the job token (`docs/specs/002-authentication-and-credentials.md` "Job token"). Thresh runs only `buildkite-agent start`, which uses the job token, but the edge accepts the agent token for those calls only from the agent registered for the environment that owns the job. Exit 28 for a locked job is unreachable at the agent baseline (Q-006-06), so nothing depends on it.

## EC2 Fleet backend

`internal/exec/ec2` implements the contract over an interface that `internal/adapters/fleet` implements with the AWS SDK. The reactor runs it when `THRESH_BACKEND` is `ec2` (`cmd/reactor/ec2.go`). The backend keeps no state of its own: EC2's tags are its record.

- **One instant fleet per environment.** `CreateFleet` with `Type=instant` is a synchronous request that makes one attempt and returns the instances it launched with the errors for the rest (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instant-fleet.html>). One fleet per environment maps a fleet's errors to one `EnvSpec`, and its `ClientToken` is the environment's ID, so a repeated `Provision` launches nothing new. Batching one fleet per scheduling pass would save API calls but force the backend to split a partial result across environments and retry the shortfall itself.
- **Finding an instance.** Every instance carries `thresh:deployment`, `thresh:env-id`, `thresh:job-id`, `thresh:queue` and `thresh:bootstrap-credential`. `Provision` first looks for an instance tagged with the environment's ID, in whatever state, and adopts it, so a `Provision` retried after a lost answer finds what the first one launched. `Describe` and `Terminate` find instances the same way, and never see another deployment's.
- **Allocation.** One Spot instance, `price-capacity-optimized`, which AWS calls "the best choice for most Spot workloads" (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-fleet-allocation-strategy.html>), across every subnet and every instance type that fits the queue template. The types come from a fixed list of Graviton and Intel compute- and general-purpose types (`ec2.InstanceTypes`): those of the template's architecture with its vCPUs and memory, up to twice the smallest fitting vCPU count, so the fleet has several pools to choose from without paying far more than the job asked. Burstable types are left out, since CPU credits make a job's duration erratic. Attribute-based selection would choose from every family, including ones whose AMI architecture or price the list rules out.
- **Capacity.** A fleet reports an error for each pool it tried. One that launches nothing, with any pool short of capacity or quota (`InsufficientInstanceCapacity`, `MaxSpotInstanceCountExceeded`, `VcpuLimitExceeded` and their kin), is a retryable `CapacityError` after 30 seconds. A queue naming the newest image before one is built for its architecture waits the same way. A fleet whose every error is another, a queue's AMI ID that doesn't exist, or a request EC2 refuses as the client's fault (a 4xx other than throttling, such as an `UnauthorizedOperation` a policy denies) fails the environment with EC2's code, which then reports `terminated`, since nothing was launched. There is no On-Demand fallback: `OnDemandTargetCapacity` and `SpotTargetCapacity` are a fixed split (<https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_TargetCapacitySpecificationRequest.html>), and nothing yet needs a second request. A template too large for the Spot vCPU quota waits in the same way, since quotas are read from no API.
- **Launch template.** The deployment makes one per digest of its settings and of a version the code gives what it fixes, named for the deployment and the digest, so the deployment's name is at most 47 characters. It holds the security group, the instance profile, IMDSv2 required with a hop limit of 2 and instance tags in metadata, `InstanceInitiatedShutdownBehavior=terminate` (so an agent that powers its instance off ends it), and user data that is only `THRESH_ENDPOINT`, the edge's URL. The fleet's overrides carry the image, the instance type and subnet, and an encrypted gp3 volume of the template's disk on the image's own root device.
- **Image.** A queue template's `Image` is an AMI ID, launched as named, or any other name, such as `latest`, for the newest image the account built for the template's architecture with the pinned agent ([ADR 0009](0009-packaging-and-deployment.md), "The EC2 environment image").
- **Credential.** The acquisition token's parameter is tagged with the instance's ARN after the fleet answers, and the environments' role may read only a parameter so tagged for its own instance ([ADR 0004](0004-credentials-and-isolation.md), `docs/security.md`). The boot script tries the read 18 times, 5 seconds apart, while the tag lands. A failure to tag fails `Provision`, whose retry finds the instance by its tags and tags the parameter then; an instance never tagged powers itself off.
- **Events.** An EventBridge rule sends EC2's instance state changes and Spot interruption warnings to the `thresh-ec2-events` queue, which the reactor reads. `running` reports `running`. `terminated` reports `exited` and then `terminated`. The warning reports `interrupted` with a notice two minutes after the event (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html>): the job runs on, and if the instance goes before `finish`, the job is `lost` and retried. Events for instances the deployment doesn't own are dropped; the rule can't filter by tag, so every instance state change in the account and Region costs the reactor an invocation and a `DescribeInstances`. One whose instance EC2 doesn't describe yet, or whose event the reactor fails to record, is delivered again, five times at most, then left on a dead-letter queue; the environment's deadlines and `Describe` recover what such a loss leaves.
- **Price.** Spot is the default and only capacity type. These are Spot prices in us-east-1 at 2026-12-18T14:04Z, the lowest and highest across its five zones, from `describe-spot-price-history` for Linux/UNIX (<https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-spot-price-history.html>), beside On-Demand from the Price List API for Linux, shared tenancy (<https://docs.aws.amazon.com/cli/latest/reference/pricing/get-products.html>), in USD an hour. Spot prices move: a queue's `hourly_price_micros` is the operator's assumption (`docs/capacity.md`, "Spending").

  | Type | Spot, lowest to highest | On-Demand | Spot's discount at its lowest |
  |---|---|---|---|
  | c7g.large | 0.0273 to 0.0335 | 0.0725 | 62% |
  | m7g.large | 0.0357 to 0.0494 | 0.0816 | 56% |
  | c7g.xlarge | 0.0711 to 0.0800 | 0.1450 | 51% |
  | m7g.xlarge | 0.0735 to 0.0807 | 0.1632 | 55% |
  | c7i.large | 0.0296 to 0.0360 | 0.08925 | 67% |
  | c7i.xlarge | 0.0656 to 0.0778 | 0.1785 | 63% |
  | c7i.2xlarge | 0.1560 to 0.1879 | 0.3570 | 56% |
  | m7i.xlarge | 0.0797 to 0.0958 | 0.2016 | 60% |
- **Rate limits.** The backend's hint is a burst of 20 environments refilling at 2 a second. EC2's throttling page lists `CreateFleet` among neither the resource-intensive nor the uncategorized actions, so it has its own request bucket of the size the page gives mutating actions, a burst of 50 refilling at 5 a second (<https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html>, "Request token bucket sizes and refill rates"). The page gives resource buckets only for `RunInstances`, `StartInstances`, `StopInstances` and `TerminateInstances`; `RunInstances`' is 1,000 instances refilling at 2 a second. Whether `CreateFleet` draws on that bucket is **unverified**, and the hint assumes it does, so it stays inside both. A launch over the hint, or one EC2 throttles, is a retryable `CapacityError`, the throttled one after a second.
- **Termination.** `TerminateInstances` is idempotent: terminating an instance more than once succeeds each time (<https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_TerminateInstances.html>), which matches `Terminate`'s contract. An instance already gone is not an error.
- **Tests.** The contract suite runs against a fake of the backend's interface. The adapter's integration specs run against Moto, which models neither capacity errors, Spot interruption nor a booting agent, so those rest on the fake. That an instance boots, binds, registers, runs a job and terminates is verified by the `aws && ec2` spec (`test/aws/ec2_test.go`), which passed on arm64 (`c7g.large`) and amd64 (`c7i.large`) in the production deployment on 2026-12-18. That a fleet's client token makes a repeated launch return its instance, and that the override resizes the image's root device beyond its snapshot, are **unverified**: the spec launches once, at the image's own size.
- **Launch latency** is measured, since AWS documents none. The `aws && ec2` spec, run with `-v` in the production deployment on 2026-12-18 at b481c46, one job each:

  | Arch, type | Submission to launched | Environment created to job started | Submission to registered | Job finished to environment ended |
  |---|---|---|---|---|
  | arm64, `c7g.large` | 5 s | 45 s | 47 s | 29 s |
  | amd64, `c7i.large` | 5 s | 51 s | 51 s | 18 s |

  Columns 1 and 3 are the spec's polls every two seconds, each late by up to one poll, and "launched" is the first poll that saw the environment booting; columns 2 and 4 are the deployment's timestamps. The first three intervals start before `CreateFleet` is called, so a launch takes at most 47 seconds (arm64) and 51 seconds (amd64) from submission to a registered agent on these images. From the environment's creation to its end took 75 seconds (arm64) and 70 seconds (amd64) around a 1-second job, an upper bound on the instance time an environment adds to its job, since the instance exists only after `CreateFleet`. One run per arch is a sample, not a distribution.

## Rejected alternatives

- **Dispatch with `accept`** (long-lived agents pinging for work): it needs a standing poller fleet that costs money while idle and agent tokens that outlive their jobs.
- **`--disconnect-after-job` with agent-driven teardown**: the agent can't be trusted to exit, a hung process never does, and a ping failure makes it exit early anyway (Q-004-06), so teardown keyed to its exit would be both unreliable and racy. Thresh terminates environments itself and never passes `--disconnect-after-job`.
- **A Step Functions execution per job**: it duplicates the job's state outside DynamoDB, and Standard executions cap history at 25,000 events (<https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html>).

## Consequences

- Every backend implements `Provision`, `Terminate`, `Describe`, `Limits` and the seven events, and passes `internal/exec/contract`; the container backend is the first.
- The edge enforces token scoping (acquisition token per environment and job; agent token for job calls only from the owning environment) and the ping and heartbeat answers above.
- Deadlines from ADR 0003 (acquire window, accepted-not-started, heartbeat loss, termination grace, teardown grace, environment lifetime) turn the protocol's silent failures into outcomes and make sure every environment is terminated.
