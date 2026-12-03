---
id: BK-AGENT-006
title: Job Acquisition, Acceptance and the Job Payload
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/jobs.go
    - api/agents.go
    - api/client.go
    - api/retryable.go
    - api/pings.go
    - agent/agent_worker.go
    - agent/agent_worker_action.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_debouncer.go
    - agent/agent_worker_test.go
    - agent/agent_worker_stop_test.go
    - agent/fake_api_server_test.go
    - agent/job_runner.go
    - agent/run_job.go
    - agent/log_streamer.go
    - agent/verify_job.go
    - agent/verify_job_case_test.go
    - agent/integration/job_verification_integration_test.go
    - agent/job_executor_docker.go
    - agent/json_job_logger.go
    - agent/job_logger.go
    - core/client.go
    - core/api_client.go
    - core/controller.go
    - core/job_controller.go
    - core/doc.go
    - clicommand/agent_start.go
    - clicommand/agent_start_test.go
    - clicommand/pipeline_upload.go
    - clicommand/tool_sign.go
    - clicommand/bootstrap.go
    - cliconfig/loader.go
    - internal/dockerexec/execution.go
    - internal/job/tracing.go
    - go.mod
    # Dependencies pinned by go.mod at the baseline (module@version/path):
    - github.com/buildkite/roko@v1.4.0/retrier.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command_matrix.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command_cache.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command_checkout.go
    - github.com/buildkite/go-pipeline@v0.19.1/secret.go
    - github.com/buildkite/go-pipeline@v0.19.1/secrets.go
    - github.com/buildkite/go-pipeline@v0.19.1/plugin.go
    - github.com/buildkite/go-pipeline@v0.19.1/plugins.go
    - github.com/buildkite/go-pipeline@v0.19.1/interpolate_matrix.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/steps.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/sign.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/pipeline_invariants.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-004
  - BK-AGENT-005
  - BK-AGENT-007
  - BK-AGENT-008
  - BK-AGENT-012
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-006: Job Acquisition, Acceptance and the Job Payload

## Summary

An agent takes ownership of a job in one of two ways, and both end with the server returning the same document, the job payload (`api.Job`):

- **Acceptance (`job.accept`)** is the normal dispatch path. The server names a job in a ping ([BK-AGENT-004](004-dispatch-polling.md)) or a streaming `JobAssigned` message ([BK-AGENT-005](005-dispatch-streaming.md)). The agent then calls `PUT /jobs/{id}/accept` to claim it and fetch the full payload. Every agent that is not in acquire-job mode uses this path, and it is unconditional for them.
- **Direct acquisition (`job.acquire`)** is optional. The agent names the job itself and calls `PUT /jobs/{id}/acquire`. Two clients use it: `buildkite-agent start --acquire-job <id>`, and the `core` library package. Both register with `ignore_in_dispatches: true`, so the server never dispatches work to them.

Once the agent has the payload, it runs the job: start, logs, finish ([BK-AGENT-007](007-job-execution-lifecycle.md), [BK-AGENT-008](008-job-logs.md)). This document also defines the job payload as a wire contract. That covers the embedded `step` (a go-pipeline `CommandStep`), the `BUILDKITE_*` environment the agent reads, and the signed-step integrity rules that limit how a server may alter a signed job.

**Client:** the ping and streaming paths read only the job ID from a dispatch. The ping response's `job` object has the same Go type as the accept payload ([`api/pings.go` L9](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L9)), but the agent reads only its `id` ([`agent/agent_worker_ping.go` L268-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L268-L274), [`agent/agent_worker_streaming.go` L269-L272](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L269-L272)). The accept response is the only payload the agent executes.

## Interaction sequences

### Dispatch, then accept

```mermaid
sequenceDiagram
    participant A as Agent (action loop)
    participant S as Server
    A->>S: GET /ping (or stream)
    S-->>A: job {id} dispatched
    A->>S: PUT /jobs/{id}/accept (no body, agent access token)
    alt 2xx with decodable job
        S-->>A: 200 api.Job (env, step, token, ...)
        A->>A: NewJobRunner (env normalisation, executor, env files)
        A->>S: PUT /jobs/{id}/start (job token) — BK-AGENT-007
    else network-level error or undecodable 2xx
        S--xA: connection reset / timeout / non-JSON body
        Note over A: retry every 5 s, up to 30 attempts
        A->>S: PUT /jobs/{id}/accept
    else any HTTP error status (4xx or 5xx)
        S-->>A: 422 / 500 / ...
        Note over A: no retry, log "rejected the call to accept", return to ping loop
    end
```

### Direct acquisition with 423 back-off

```mermaid
sequenceDiagram
    participant A as Agent (--acquire-job J)
    participant S as Server
    A->>S: POST /register (ignore_in_dispatches: true, features += acquire-job) — BK-AGENT-003
    alt 422 "Job is not eligible for job acquisition registration"
        S-->>A: 422
        Note over A: exit 27
    end
    S-->>A: 200 registration
    A->>S: POST /connect
    loop up to 7 attempts within 330 s
        A->>S: PUT /jobs/J/acquire<br/>X-Buildkite-Lock-Acquire-Job: 1<br/>X-Buildkite-Backoff-Sequence: n (0-based)
        alt 423 Locked (waiting on dependencies)
            S-->>A: 423, Retry-After: s
            Note over A: sleep s seconds (or default backoff)
        else 429 or 5xx or transport error
            S-->>A: 429 / 5xx
            Note over A: sleep Retry-After or default backoff
        else 422
            S-->>A: 422
            Note over A: ErrJobAcquisitionRejected, disconnect, exit 27
        else other 4xx
            S-->>A: 4xx
            Note over A: stop retrying, log, fall through to ping loop, exit 0
        else 2xx
            S-->>A: 200 api.Job
        end
    end
    A->>S: start / chunks / finish (job token) — BK-AGENT-007, BK-AGENT-008
    A->>S: GET /ping (only to learn whether the agent is paused)
    A->>S: POST /disconnect
```

### `core` package call order

```mermaid
sequenceDiagram
    participant C as core.Controller user
    participant S as Server
    C->>S: POST /register (registration token, ignore_in_dispatches: true, features: [agent-core])
    C->>S: POST /connect (10 × 5 s)
    C->>S: PUT /jobs/{id}/acquire (same retry loop as --acquire-job)
    S-->>C: api.Job
    C->>S: PUT /jobs/{id}/start (agent access token, not job token)
    loop caller writes logs
        C->>S: POST /jobs/{id}/chunks (sequence from 0)
    end
    C->>S: PUT /jobs/{id}/finish
    C->>S: POST /disconnect
```

## State machines

Job ownership as the agent sees it. "Stranded" marks states where the agent has stopped working on the job without telling the server.

```mermaid
stateDiagram-v2
    [*] --> Idle: dispatch mode
    [*] --> Acquiring: --acquire-job / core
    Idle --> Accepting: job ID from ping or stream
    Accepting --> Accepting: transport error / undecodable 2xx (≤30 × 5 s)
    Accepting --> Idle: any HTTP error status, or retries exhausted
    Accepting --> Owned: 2xx, payload decoded
    Acquiring --> Acquiring: 423 / 429 / 5xx / transport error (≤7, ≤330 s)
    Acquiring --> Rejected: 422 (exit 27)
    Acquiring --> GaveUp: other 4xx, attempts or deadline exhausted
    Acquiring --> Owned: 2xx, payload decoded
    Owned --> StrandedAccepted: NewJobRunner fails, or runner already cancelled
    Owned --> Starting
    Starting --> StrandedAccepted: start rejected or exhausted
    Starting --> Started: start 2xx
    Started --> StrandedStarted: log streamer refuses (chunks_max_size_bytes = 0)
    Started --> Finishing: refused (env, signature, allowlist, pre-bootstrap) or ran
    Finishing --> Idle: finish (BK-AGENT-007)
    Rejected --> [*]
    GaveUp --> [*]
    StrandedAccepted --> Idle
    StrandedStarted --> Idle
```

**Client:** the stranded transitions:

- `RunJob` returns `failed to initialize job` when `NewJobRunner` fails, for example because of a bad executor name, an invalid verification behaviour, a failure creating the env files, or a failure creating the executor. It makes no further API call for the job ([`agent/agent_worker.go` L570-L586](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L570-L586), [`agent/job_runner.go` L208-L281](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L208-L281)).
- `Run` returns `job already cancelled before running` if the runner was cancelled between creation and `Run`, for example by an agent stop. It sends neither start nor finish ([`agent/run_job.go` L85-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L85-L87)).
- `Run` calls start first. If start fails, it returns before the deferred cleanup that sends finish has been installed ([`agent/run_job.go` L96-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L96-L101)).
- `logStreamer.Start` refuses a zero `MaxChunkSizeBytes`. It runs after start succeeds and before the finish-sending defer is installed, so the job stays started on the server with no finish ([`agent/run_job.go` L114-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L114-L139), [`agent/log_streamer.go` L86-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L86-L93)).

**Server (inferred):** a compatible server needs some way to recover jobs that were accepted or acquired but never started, and jobs that were started but never finished. The agent sends no signal in either case. How the server recovers them is open (Q-006-05).

## Operations

### `job.accept`

| Aspect | Value |
|--------|-------|
| Method and path | `PUT /jobs/{id}/accept`, relative to the agent's current endpoint ([BK-AGENT-001](001-transport-and-conventions.md)) |
| Credential | Agent access token from registration ([BK-AGENT-002](002-authentication-and-credentials.md)) |
| Request body | None. No `Content-Type` header is sent |
| Response | `api.Job` JSON ([Wire format](#wire-format)) |
| Client symbol | `api.(*Client).AcceptJob` ([`api/jobs.go` L102-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L102-L120)) |
| Call site | `AgentWorker.AcceptAndRunJob` ([`agent/agent_worker_action.go` L196-L239](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L196-L239)) |

**Request.** `newRequest` is called with a nil body, so the request body is empty and there is no `Content-Type` header. The usual `User-Agent`, `Accept: application/json`, `Authorization`, and server-specified request headers are sent. `Buildkite-Timeout-Milliseconds` is sent only when the context has a deadline, and the worker context used for accept normally has none ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)). The job ID is escaped by `railsPathEscape`: URL path-escaping, then `.` becomes `%2E` ([`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). Header definitions are owned by [BK-AGENT-001](001-transport-and-conventions.md).

**Semantics.** The client comment says that on accept, "the agents environment is applied to the job", and that the response holds the job "with its finalized set of environment variables" ([`api/jobs.go` L102-L104](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L102-L104)).

- **Server (inferred):** the accept response is where agent-specific job environment, such as the agent's name and meta-data, is merged into `env`. The agent never sets `BUILDKITE_AGENT_NAME` in the bootstrap environment itself ([`agent/job_runner.go` L407-L893](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L407-L893)), yet the bootstrap requires it ([`clicommand/bootstrap.go` L51-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/bootstrap.go#L51-L72)). Exactly which variables the server merges is open (Q-006-09).
- **Server (required):** a 2xx response MUST carry a JSON `api.Job` that decodes as described in [Wire format](#wire-format). The payload's `id` MUST be the job's ID, because every later call (start, chunks, finish, job state) builds its path from the payload `id`, not from the dispatched ID ([`agent/run_job.go` L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L99), [`api/jobs.go` L122-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L122-L153)). The agent does not check that the two IDs match.

**Retry.**

- **Client:** `roko.NewRetrier(WithMaxAttempts(30), WithStrategy(Constant(5s)))` with no jitter. A failed attempt is retried only when `api.IsRetryableError(err)` is true. Otherwise the loop calls `r.Break()` and logs `Buildkite rejected the call to accept the job` ([`agent/agent_worker_action.go` L207-L223](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L207-L223)). The worst case is 29 sleeps of 5 s (145 s), plus the time the requests take. There is no overall deadline beyond the worker context.
- **Client:** `IsRetryableError` returns true for:
  - an `UndecodableResponseError`, meaning a 2xx response whose body failed to decode
  - a `net.Error` whose `Timeout()` is true
  - a `*url.Error` containing "use of closed network connection"
  - any error whose text contains "request canceled while waiting for connection"
  - any error whose text ends in one of: `connection refused`, `connection reset by peer`, the text of `syscall.ETIMEDOUT` (`connection timed out` on Linux, `operation timed out` on macOS), `no such host`, `remote error: handshake failure`, `unexpected EOF`, `EOF`, `http2: client connection lost`

  ([`api/retryable.go` L15-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L15-L85))

  It does not look at the HTTP status at all. Every non-2xx response, 5xx and 429 included, therefore ends the accept loop after one attempt. The code comment says so: "if Buildkite returns a 422 or 500 for example, we'll just bail out, re-ping, and try the whole process again" ([`agent/agent_worker_action.go` L204-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L204-L206)).
- **Client (suffix match on HTTP errors):** a non-2xx response becomes an `*api.ErrorResponse`. Its text is `"<METHOD> <URL>: <status line>"`, followed by `": <message>"` when the JSON body has a non-empty `message`. For a non-JSON body it is followed instead by `: non-JSON body (content-type "...") starting with "..."` ([`api/client.go` L389-L414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L389-L414), [`api/client.go` L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523)).
  - No standard status line ends in a listed suffix.
  - The non-JSON form always ends in a quote character, so it never matches.
  - A server-chosen JSON `message` that ends in a suffix (for example `"unexpected EOF"` or `"read: connection reset by peer"`) does make that HTTP error retryable. The timeout suffix differs by the agent's operating system, as noted above.

  **Client (observed in a local experiment):** the retry probe in [Local experiments](#local-experiments) gave these results:
  - 500 `{"message":"boom"}`: not retryable
  - 502 `text/html` body: not retryable
  - 503 with an empty body: not retryable
  - 422 `{"message":"unexpected EOF"}`: retryable
  - 422 `{"message":"read: connection reset by peer"}`: retryable
  - 200 `not json`: retryable (undecodable)

  **Server (inferred):** an error `message` that ends in one of those suffixes makes the agent retry the accept. Any other message ends the accept loop after one attempt.
- **Client:** a 2xx response whose body fails to decode is retried. This includes a body that fails `api.Job` field typing, or one whose `step` fails `CommandStep` decoding (for example `"secrets": null`). If every attempt fails, the job is never accepted ([`api/client.go` L367-L384](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L367-L384)).

**Error reaction.**

- **Client:** if no attempt produced a job, `AcceptAndRunJob` returns `failed to accept job: ...`. The action loop logs it and sends it on the dispatching message's error channel ([`agent/agent_worker_action.go` L176-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L189)). On an error, the ping loop goes back to waiting for its normal interval, without the immediate re-ping it does after a successful job ([`agent/agent_worker_ping.go` L164-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L164-L192)). The job is not run and no further API call is made for it. `TestAgentWorker_StartReturnsWhenAcceptFailsAfterStop` exercises a 422 accept in polling, streaming and auto modes ([`agent/agent_worker_stop_test.go` L246](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_stop_test.go#L246)).
- **Server (inferred):** a job that was dispatched but never accepted stays with the server. Because the agent re-pings, a server can dispatch the same job again, to this agent or another one. Whether and when it re-dispatches is up to the server.

**Preconditions and postconditions.**

- **Server (inferred):** precondition: the job has been dispatched to the agent that owns the access token. Postcondition: the job is owned by that agent, which will next call start with the payload's job token.
- **Server (inferred):** the upstream test fake moves `assigned → accepted` and answers 422 from any other state ([`agent/fake_api_server_test.go` L244-L281](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L244-L281)). It is a test double, not a reference server.

**Configuration.**

- **Client:** acquire-job mode never accepts. If a ping dispatches a job to such an agent anyway, the agent logs an error, ignores the job, and disconnects ([`agent/agent_worker_action.go` L145-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L145-L153)).
- **Client:** disconnect-after-job behaves the same way once a job has run ([`agent/agent_worker_action.go` L155-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L155-L163)).
- **Server (inferred):** a job dispatched to an agent registered with `ignore_in_dispatches: true`, or to one that has finished with `ignore_agent_in_dispatches: true` ([BK-AGENT-003](003-agent-lifecycle.md), [BK-AGENT-007](007-job-execution-lifecycle.md)) is logged and dropped by that agent, so it never runs there.

### `job.acquire`

| Aspect | Value |
|--------|-------|
| Method and path | `PUT /jobs/{id}/acquire` |
| Credential | Agent access token from a registration made with `ignore_in_dispatches: true` ([BK-AGENT-002](002-authentication-and-credentials.md), [BK-AGENT-003](003-agent-lifecycle.md)) |
| Extra request headers | `X-Buildkite-Lock-Acquire-Job: 1`; `X-Buildkite-Backoff-Sequence: <n>` |
| Request body | None |
| Response | `api.Job` JSON, identical in schema to accept |
| Client symbols | `api.(*Client).AcquireJob` ([`api/jobs.go` L84-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L84-L100)); retry wrapper `core.(*Client).AcquireJob` ([`core/client.go` L53-L137](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L53-L137)) |
| Call sites | `AgentWorker.AcquireAndRunJob` ([`agent/agent_worker.go` L519-L545](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L519-L545)); `core.(*Controller).AcquireJob` ([`core/controller.go` L82-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L82-L86)) |

**Headers.**

- **Client:** `X-Buildkite-Lock-Acquire-Job` is always `1`.
- **Client:** `X-Buildkite-Backoff-Sequence` is `r.AttemptCount()` when the attempt is made. That is the 0-based number of earlier failed attempts, so the values are `0` through `6` ([`core/client.go` L83-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L83-L87), [`roko/retrier.go` L265-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L265-L300)).
- **Client:** the 330 s timeout context is passed to the request, so each acquire also carries `Buildkite-Timeout-Milliseconds` with the time left ([`api/client.go` L277-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L277-L284)).
- **Server (inferred):** the lock header opts the agent into "waiting" semantics, where the server answers 423 while the job's dependencies are unmet. The test server rejects requests without it ([`agent/agent_worker_test.go` L206-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L206-L209)).
- **Server (inferred):** `X-Buildkite-Backoff-Sequence` gives a server what it needs to choose `Retry-After` per attempt. The upstream test returns `Retry-After: 2^n` ([`agent/agent_worker_test.go` L211-L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L211-L218)).
- Exact server semantics of both headers are open (Q-006-01, Q-006-02).

**Status handling.** **Client** ([`core/client.go` L88-L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L88-L132)):

| Response | Agent reaction | Error returned if this is the last attempt |
|----------|----------------|-------------------------------------------|
| 2xx, decodable | Success | — |
| No response (any transport error, whatever `IsRetryableError` says) | Warn, retry | the transport error |
| 423 Locked | Warn "The job is waiting for a dependency", honour `Retry-After`, retry | wraps `core.ErrJobLocked` |
| 429 | Warn "Rate limited by the backend", honour `Retry-After`, retry | plain error |
| ≥ 500 | Warn "Server error", honour `Retry-After`, retry | plain error |
| 422 | Log "Buildkite rejected the call to acquire the job", break | wraps `core.ErrJobAcquisitionRejected` |
| Other 4xx | Log, break | plain error |
| Other statuses with an error (for example an undecodable 2xx) | Warn, retry with default backoff | plain error |

**Client:** unlike accept, acquire retries every transport error, and it retries 429 and 5xx.

**Back-off schedule.**

- **Client:** `roko.Exponential(2s, 0)` computes `adjustment + base^attemptCount` seconds, plus jitter, where `base` is in whole seconds ([`roko/retrier.go` L53-L67](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L53-L67)).
- **Client:** the interval is computed before each attempt, from the number of attempts already failed ([`roko/retrier.go` L277-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L300)). The sleep after failed attempt *k* (1-based, k = 1..6) is therefore 2^(k−1) s plus jitter. There is no sleep after the seventh attempt.
- **Client:** `WithJitterRange(-1s, 5s)` adds a uniformly random jitter in [−1 s, +5 s) to every interval ([`roko/retrier.go` L129-L146](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L129-L146), [`roko/retrier.go` L195-L205](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L195-L205)).

| After attempt | Base sleep | With jitter |
|---------------|-----------|-------------|
| 1 | 1 s | 0 – 6 s |
| 2 | 2 s | 1 – 7 s |
| 3 | 4 s | 3 – 9 s |
| 4 | 8 s | 7 – 13 s |
| 5 | 16 s | 15 – 21 s |
| 6 | 32 s | 31 – 37 s |
| Total | 63 s | 57 – 93 s |

`TestAcquireAndRunJobWaiting` confirms the six sleeps of 1, 2, 4, 8, 16 and 32 s. It does so with a server `Retry-After` equal to 2^n, which replaces the strategy's value ([`agent/agent_worker_test.go` L202-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L202-L268)).

The source comment's schedule ("t = 0, 1, 2, 4, ..., 128s ... at least 255s") does not match the code. Without server direction, the 330 s timeout only matters when `Retry-After` values or slow requests stretch the loop ([`core/client.go` L59-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L59-L68)).

**Retry-After.**

- **Client:** on 423, 429 and 5xx only, `Retry-After` is parsed with `time.ParseDuration(value + "s")` ([`core/client.go` L139-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L139-L161)). As a result:
  - a value is used only when `value + "s"` is a valid Go duration
  - plain decimals are seconds (`"1.5"`, `"2.000000"`)
  - a value ending in `m`, `u` or `n` is read as milliseconds, microseconds or nanoseconds (`"10m"` becomes 10 ms)
  - values ending in `s` or `h`, exponent forms (`"1e3"`), leading whitespace, the empty string and HTTP-dates fail to parse, and the default backoff applies
  - `"0"`, or a negative value such as `"-1"`, makes the next retry immediate
  - a parsed value replaces the whole next interval, jitter included (`SetNextInterval`) ([`roko/retrier.go` L218-L221](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L218-L221))
- **Server (inferred):** to set the wait reliably, a server would send `Retry-After` as plain non-negative decimal seconds. Any other form is ignored or misread, as listed above. The client works without the header, falling back to its default backoff.
- If the deadline expires during a sleep or a request, the loop returns the context error (`context deadline exceeded`), not `ErrJobLocked`.

**Cancellation.** **Client:** in `AcquireAndRunJob`, the acquire context is also cancelled when the agent is told to stop. The run itself keeps the parent context, so that finish can still be sent ([`agent/agent_worker.go` L523-L544](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L523-L544)).

**Semantics.**

- **Server (inferred):** a 2xx assigns the job to the calling agent and moves it to the same owned state that accept does. The agent proceeds straight to start. The test fake assigns the job and marks it `accepted` from `scheduled` ([`agent/fake_api_server_test.go` L201-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L201-L242)).
- **Server (inferred):** 422 means the job cannot be acquired. The code comment gives examples: "already running on another agent, or has been cancelled, or has already run" ([`core/client.go` L113-L119](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L113-L119)). 423 means it is waiting for a dependency. Which job states map to which code is open (Q-006-12).
- **Server (inferred):** the client decodes the acquire response into the same `api.Job` and runs it exactly as an accepted job. Whether the server merges the same agent-specific environment into `env` on acquire as it does on accept is open (Q-006-10).

#### Acquire-job mode end to end

- **Client (flags):** `--acquire-job` / `BUILDKITE_AGENT_ACQUIRE_JOB` sets the job. `--reflect-exit-status` / `BUILDKITE_AGENT_REFLECT_EXIT_STATUS` makes the agent exit with the job's status ([`clicommand/agent_start.go` L404-L414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L404-L414)).
- **Client (feature):** the mode adds `acquire-job` to the registration `features` list ([`clicommand/agent_start.go` L260-L262](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L260-L262), [BK-AGENT-015](015-compatibility-and-capabilities.md)).
- **Client (registration):** the mode sets `ignore_in_dispatches` to true ([`clicommand/agent_start.go` L1352-L1358](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1352-L1358)).
- **Client (spawn):** `--spawn` must be 1 ([`clicommand/agent_start.go` L1370-L1373](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1370-L1373)).
- **Client (registration rejection):** if register returns 422 with the exact `message` `"Job is not eligible for job acquisition registration"`, `core.Client.Register` wraps the error in `ErrJobAcquisitionRejected` ([`core/client.go` L301-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L301-L307)), and `agent start` exits with code 27 ([`clicommand/agent_start.go` L1472-L1474](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1472-L1474)). Any other 422 or 401 at register exits 1. Every one of these is a single request with no retry ([`clicommand/agent_start_test.go` L351-L427](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_test.go#L351-L427)). The register operation and the job acquisition token it may use are owned by [BK-AGENT-003](003-agent-lifecycle.md) and [BK-AGENT-002](002-authentication-and-credentials.md).
- **Client (worker start):** `AgentWorker.Start` starts heartbeats, then acquires and runs the job before any ping or streaming loop starts ([`agent/agent_worker.go` L295-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L318)).
  - On `ErrJobAcquisitionRejected`, `Start` returns the error. The worker disconnects, and `agent start` exits 27 (`acquisitionFailedExitCode`) ([`clicommand/agent_start.go` L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L70), [`clicommand/agent_start.go` L1514-L1520](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1514-L1520), [`agent/agent_worker_test.go` L270-L342](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L270-L342)).
  - On any other acquire failure, `Start` logs "Failed to acquire and run job" and carries on into the ping loop. Other failures include `ErrJobLocked`, 429, 5xx, other 4xx, transport errors and the deadline.
  - In acquire-job mode, the action loop returns on its first action that is not `pause`. The agent therefore disconnects, and exits 0, as soon as it learns it is not paused ([`agent/agent_worker_action.go` L145-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L145-L153)).
- **Client (exit 28):** `agent start` maps `ErrJobLocked` to exit 28 ([`clicommand/agent_start.go` L1521-L1526](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1521-L1526)). `Start` never returns `ErrJobLocked`, though, so at the baseline that branch is unreachable from `agent start`. The test for exit 28 only exercises the mapping in isolation ([`clicommand/agent_start_test.go` L429-L449](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_test.go#L429-L449)). See Q-006-06.
- **Client (job exit status):** if the job runs and exits non-zero, `Run` returns a `core.ProcessExit` error ([`agent/run_job.go` L128-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L128-L139)). `agent start` exits with that status under `--reflect-exit-status`, and 0 otherwise ([`clicommand/agent_start.go` L1528-L1536](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1528-L1536)).

| Outcome in acquire-job mode | Process exit |
|-----------------------------|--------------|
| Register 422 "Job is not eligible for job acquisition registration" | 27 |
| Acquire 422 | 27 |
| Acquire exhausted, timed out, or broken by another 4xx | 0 (after a ping shows the agent is not paused) |
| Job ran, exit 0 | 0 |
| Job ran, non-zero exit, `--reflect-exit-status` | job's exit status |
| Job ran, non-zero exit, no reflect | 0 |
| `ErrJobLocked` | 28 is mapped but unreachable at the baseline |

#### The `core` package as a second client

**Client:** `core.Client` drives only the seven methods of its `APIClient` interface: acquire, connect, disconnect, finish, register, start and upload chunk ([`core/api_client.go` L9-L18](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/api_client.go#L9-L18)). `core` describes itself as an unstable library ([`core/doc.go` L1-L4](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/doc.go#L1-L4)). Nothing in the agent repository calls `NewController`. The call order is:

1. `NewController` registers using the registration token, with `ignore_in_dispatches: true` and `features: ["agent-core"]`. It sends the name, tags, priority and `script_eval_enabled` supplied by the caller. The default endpoint is `https://agent-edge.buildkite.com/v3`. It then switches to the access token and endpoint from the registration, and calls connect (10 attempts, 5 s apart) ([`core/controller.go` L19-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L19-L75), [`core/client.go` L163-L179](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L163-L179)).
2. `Controller.AcquireJob` runs the same `core.Client.AcquireJob` loop described above.
3. `NewJobController(job)`, then `Start`. `Start` sends `PUT /jobs/{id}/start` with up to 7 attempts, exponential from 2 s, no jitter, retrying 429, 5xx and retryable transport errors ([`core/client.go` L331-L360](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L331-L360)).
4. `WriteLog`, any number of times. Each call uploads one chunk immediately. `sequence` starts at **0** and `offset` accumulates the byte count ([`core/job_controller.go` L31-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L31-L53)). The main agent's log streamer starts at sequence 1 ([BK-AGENT-008](008-job-logs.md)).
5. `Finish(exit, ignoreAgentInDispatches)` sends finish with `chunks_failed_count` 0 ([`core/job_controller.go` L61-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L61-L64), [`core/client.go` L210-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L210-L242)).
6. `Close` sends disconnect (4 attempts, 1 s apart).

**Client:** unlike the agent's job runner, `JobController` never switches to the payload's job `token`. Start, chunks and finish all go out with the controller's agent access token ([`core/controller.go` L48-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L48-L68), [`core/job_controller.go` L24-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L24-L29)). **Server (required):** to support `core` clients, the server MUST accept the acquiring agent's access token on start, chunks and finish for a job that agent acquired. Credential rules are owned by [BK-AGENT-002](002-authentication-and-credentials.md).

### Concurrency and races

Two agents acquiring the same job:

- **Client:** each agent independently sends `PUT /jobs/{id}/acquire`. The loser exits 27 only if it receives 422. Any other response leaves it retrying (429, 5xx, 423) or giving up with exit 0 (other 4xx).
- **Server (inferred):** the client assumes at most one acquirer wins. A server that granted a job to two agents would have both run it. Every other acquirer stops at once only on a 422; on 423, 429 or 5xx it keeps retrying. This rests on the 422 comment in [`core/client.go` L113-L119](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L113-L119), and on the test fake's state check made under a mutex.

Accept after cancellation:

- **Client:** the agent treats every HTTP error status the same way: no retry, back to the ping loop.
- **Server (inferred):** a 4xx status (the fake and the comment use 422) is enough. A 5xx would have the same effect on the agent, but would read as a server fault. Q-006-03.

Accept of a job dispatched to another agent:

- **Client:** the agent cannot tell this apart from any other rejection.
- **Server (inferred):** a refusal with any HTTP error status stops the agent. A 4xx says the request was the problem, which fits this case better than a 5xx. The upstream fake checks only the job's state, not which agent it was assigned to, so the evidence does not fix the status code. Q-006-03.

Acquire while locked:

- **Client:** 423 is retried, honouring `Retry-After`, within 7 attempts and 330 s.
- **Server (inferred):** if the job is still locked when attempts run out, a server sees no further request. The agent exits 0 (see [Acquire-job mode end to end](#acquire-job-mode-end-to-end)), and whatever launched it has to retry.

Lost success response (retry after a request that actually succeeded):

- **Client:** accept retries after transport errors, and acquire retries after transport errors, 429 and 5xx. If the first request committed on the server but its response was lost, the retry reaches a job this agent already owns.
- **Server (inferred):** if that retry gets a 422, an accept leaves the job stranded in the accepted state, and an acquire exits 27. A server that treats a repeated accept or acquire from the agent that already owns the job as success, returning the payload again, avoids both outcomes. PUT is idempotent by definition, which fits that treatment. Q-006-04.

Dispatch to an agent already running a job:

- **Client:** `RunJob` refuses a second concurrent job on the same worker with `agent worker already has a job running` ([`agent/agent_worker.go` L587-L589](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L587-L589)). The action loop handles one action at a time, so in practice this guard is defensive.

Duplicate dispatch of the same job:

- **Client:** the streaming debouncer appends every `JobAssigned` job ID to `pendingJobs` without deduplicating, so a repeated `JobAssigned` for the same job is queued again ([`agent/agent_worker_debouncer.go` L52-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L52-L55), [`agent/agent_worker_debouncer.go` L108-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L108-L144)). Streaming dedup is owned by [BK-AGENT-005](005-dispatch-streaming.md).
- **Client:** the debouncer sends the next action only after the previous one has finished ([`agent/agent_worker_debouncer.go` L186-L211](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L186-L211)). The second `PUT /jobs/{id}/accept` is therefore sent after the first job's run has returned. Normally finish has been sent by then; if the job was stranded, it hasn't.
- **Client:** the second accept follows the ordinary accept rules:
  - An HTTP error status: one attempt, then "Buildkite rejected the call to accept the job", and the agent moves to the next action.
  - A transport error or undecodable 2xx: retried, up to 30 attempts 5 s apart.
  - A 2xx with a payload: the agent runs the job again from the start. Nothing on the client side detects the repeat.
- **Server (inferred):** a 2xx to an accept for a job that has already been started or finished makes the agent run it a second time. Only an HTTP error status prevents that. This limits the idempotent treatment discussed under Q-006-04 to jobs that are accepted and not yet started. Q-006-13.

## Wire format

### `api.Job`

Defined at [`api/jobs.go` L12-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L12-L36). It is decoded with `encoding/json` into a zero-value struct ([`api/client.go` L367-L384](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L367-L384)), which means:

- unknown top-level fields are ignored
- a missing field, or JSON `null`, leaves the Go zero value
- a type mismatch (for example a string for `priority`, a negative `chunks_max_size_bytes`, or a non-string value in `env`) fails the whole decode, which accept and acquire then retry as an undecodable response

**Client (observed in a local experiment):** the decoding probe in [Local experiments](#local-experiments) confirmed each of these behaviours.

| JSON name | Type | Presence | Default when absent | Agent use |
|-----------|------|----------|---------------------|-----------|
| `id` | string | required | `""` | Path of start, chunks, finish and job-state calls; logs; env-file names. **Server (required)** |
| `endpoint` | string | optional | `""` | Decoded, never read by the agent. Q-006-07 |
| `state` | string | optional | `""` | Decoded, never read by the agent. Q-006-07 |
| `env` | object of string → string | required in practice | empty map | Job environment ([below](#env-the-job-environment)) |
| `step` | object (`CommandStep`) | optional | zero step | Signature verification; `cache.paths`; `secrets`; `signature` ([below](#step-pipelinecommandstep)) |
| `image` | string | omitted when empty | `""` | Docker executor bootstrap image ([below](#other-fields)) |
| `matrix_permutation` | object of string → string | optional | empty | Only in signature verification |
| `chunks_max_size_bytes` | unsigned integer | required, > 0 | 0 | Maximum log chunk size. 0 strands the started job. **Server (required)** |
| `chunks_interval_seconds` | integer | optional | 0 → 1 s | Log upload interval ([`agent/run_job.go` L651-L654](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L651-L654)); BK-AGENT-008 |
| `log_max_size_bytes` | unsigned integer | optional | 0 → 1 GiB | Log size warning threshold ([`agent/log_streamer.go` L91-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L91-L93)); BK-AGENT-008 |
| `token` | string | expected | `""` | Job token ([below](#other-fields)); BK-AGENT-002 |
| `exit_status` | string | ignored inbound | — | Overwritten before finish |
| `signal` | string | ignored inbound | — | Overwritten before finish |
| `signal_reason` | string | ignored inbound | — | Overwritten before finish |
| `started_at` | string | ignored inbound | — | Overwritten before start |
| `finished_at` | string | ignored inbound | — | Overwritten before finish |
| `runnable_at` | string (RFC 3339, nanosecond precision allowed) | optional | `""` | `queue.duration` metric only |
| `chunks_failed_count` | integer | ignored inbound | — | Overwritten before finish |
| `traceparent` | string (W3C) | optional | `""` | Passed to the bootstrap when tracing is enabled |
| `tracestate` | string (W3C) | optional | `""` | Passed alongside `traceparent` |
| `priority` | integer | optional | 0 | Prometheus label `priority` only ([`agent/agent_worker.go` L551-L559](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L551-L559)). Q-006-11 |
| `warnings` | array of `{"message": string}` | omitted when empty | none | Printed to the job log |

**Outbound-only fields.** `exit_status`, `signal`, `signal_reason`, `started_at`, `finished_at` and `chunks_failed_count` exist on the struct because the agent reuses it for its own requests. They are not round-tripped:

- `core.Client.StartJob` sets `StartedAt` before sending `{"started_at": ...}`.
- `core.Client.FinishJob` sets the finish fields before building `JobFinishRequest` ([`core/client.go` L212-L217](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L212-L217), [`core/client.go` L335-L336](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L335-L336)).

Whatever the server sends in these fields is discarded. The start and finish request bodies are defined in [BK-AGENT-007](007-job-execution-lifecycle.md).

### Other fields

**`token`.**

- **Client:** if `token` is non-empty, `NewJobRunner` clones the API client with the job token. Start, chunks, finish, job-state polling and every other per-job call then use the job token ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)).
- **Client:** the same token is exported to the job as `BUILDKITE_AGENT_ACCESS_TOKEN`, together with `BUILDKITE_AGENT_ENDPOINT` and `BUILDKITE_NO_HTTP2` ([`agent/job_runner.go` L636-L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L640)).
- **Client:** if `token` is empty, the agent's own session access token is used for those calls and is exposed to the job.
- **Server (inferred):** without a job-scoped `token`, the agent's session token is used for job calls and is exported to the job. Issuing a job token in every accept and acquire response avoids that. Token semantics are owned by [BK-AGENT-002](002-authentication-and-credentials.md).

**`image`.**

- **Client:** `image` is handed to the executor ([`agent/job_runner.go` L338-L344](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L338-L344), [`agent/job_executor_docker.go` L15-L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_executor_docker.go#L15-L24)). Only the Docker executor reads it. That executor needs `--experiment docker-executor` ([`clicommand/agent_start.go` L928-L931](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L928-L931)). With an empty `image` it falls back to the operator's `--executor-docker-image` when it is empty ([`internal/dockerexec/execution.go` L287-L294](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/dockerexec/execution.go#L287-L294)).
- **Client:** a non-empty `image` causes the job to be refused only when three conditions hold together: the Docker executor, a verification key, and `block` mode. Under the exec and Kubernetes executors, `image` is ignored and does not affect verification. When it is refused, the job is refused with `signature_rejected`, because the step signature does not cover it ([`agent/run_job.go` L216-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L216-L225)).

**`warnings`.**

- **Client:** each `warnings[].message` is printed to the job log under `+++ ⚠️ Warnings from Buildkite`, after start succeeds ([`agent/run_job.go` L143-L148](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L143-L148)). The element type is `api.Warning` ([`api/agents.go` L38-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L38-L42)).

**`runnable_at`.**

- **Client:** after start succeeds, `runnable_at` is parsed as `time.RFC3339Nano`, and `queue.duration = startedAt − runnable_at` is recorded. A parse failure is only logged ([`agent/run_job.go` L103-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L103-L112)).

**`traceparent` and `tracestate`.**

- **Client:** when job logs go to the agent's stdout in JSON format, the JSON job logger splits `traceparent` and adds its `trace_id` and `span_id` to every line, whatever the tracing setting ([`agent/json_job_logger.go` L35-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/json_job_logger.go#L35-L45)).
- **Client:** only when the agent runs with OpenTelemetry tracing enabled, `traceparent` and `tracestate` are exported to the bootstrap as `BUILDKITE_TRACING_TRACEPARENT` and `BUILDKITE_TRACING_TRACESTATE` ([`agent/job_runner.go` L819-L837](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L819-L837)).
- **Client:** the bootstrap uses them as the parent span context. That use has a further opt-in gate ([`internal/job/tracing.go` L172-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/tracing.go#L172-L189)).

### `env`: the job environment

The `env` object is the main execution contract. For an unsigned job, the agent executes from `env`, not from `step`: the command, repository, plugins and artifact paths reach the bootstrap as `BUILDKITE_*` variables.

**Normalisation.**

- **Client:** `NewJobRunner` keeps the env exactly as sent (`signedJobEnv`) for signature checks and the env-name allowlist, and builds a normalised copy for everything else ([`agent/job_runner.go` L182-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L182-L206)).
- **Client:** on Windows, names are upper-cased. If two names collide case-insensitively, `normalizeJobEnv` returns an error (`jobEnvError`). On other systems the map is cloned unchanged ([`agent/job_runner.go` L895-L915](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L895-L915)).
- **Client:** `Run` refuses a job with `jobEnvError` after start, with exit status −1 and signal reason `agent_refused`, before verification or allowlists run ([`agent/run_job.go` L150-L160](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L150-L160)). Reporting that refusal is owned by [BK-AGENT-007](007-job-execution-lifecycle.md).
- **Server (required):** a server sending jobs to Windows agents MUST NOT include two env names that differ only in case.

**Variables the bootstrap requires.**

- **Server (required):** for executors that run `buildkite-agent bootstrap`, the following MUST be present and non-empty. The bootstrap marks them `validate:"required"`, and on an empty value the config loader prints `Missing <label>.` and exits 1 ([`clicommand/bootstrap.go` L51-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/bootstrap.go#L51-L72), [`cliconfig/loader.go` L320-L331](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/cliconfig/loader.go#L320-L331)). The agent sets none of them in the bootstrap's environment. It does set `BUILDKITE_JOB_ID`, from the payload `id`, but only in the environment of the agent-side pre-bootstrap and post-bootstrap hooks ([`agent/job_runner.go` L1043-L1066](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1043-L1066)):
  - `BUILDKITE_JOB_ID`
  - `BUILDKITE_REPO`
  - `BUILDKITE_COMMIT`
  - `BUILDKITE_BRANCH`
  - `BUILDKITE_AGENT_NAME`
  - `BUILDKITE_ORGANIZATION_SLUG`
  - `BUILDKITE_PIPELINE_SLUG`
  - `BUILDKITE_PIPELINE_PROVIDER`

**Variables the bootstrap reads but does not require.** The bootstrap's full flag set also reads the following from the job env. Their behaviour belongs to the bootstrap, not to this protocol:

- `BUILDKITE_COMMAND`, `BUILDKITE_TAG`, `BUILDKITE_REFSPEC`
- `BUILDKITE_PLUGINS`
- `BUILDKITE_PULL_REQUEST`, `BUILDKITE_PULL_REQUEST_HEAD_COMMIT`, `BUILDKITE_PULL_REQUEST_USING_MERGE_REFSPEC`
- `BUILDKITE_AGENT_META_DATA_QUEUE`
- `BUILDKITE_ARTIFACT_PATHS`, `BUILDKITE_ARTIFACT_UPLOAD_DESTINATION`
- `BUILDKITE_CLEAN_CHECKOUT`
- `BUILDKITE_GIT_SSH_KEY`, `BUILDKITE_GIT_REMOTE_MIRROR_URL`, `BUILDKITE_GIT_SUBMODULES`, `BUILDKITE_GIT_LFS_ENABLED`

**Variables the agent process reads.** **Client:**

| Variable | Read at | Effect |
|----------|---------|--------|
| `BUILDKITE_BUILD_URL` | [`api/jobs.go` L44-L47](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L44-L47) | Job URL in agent logs |
| `BUILDKITE_AGENT_META_DATA_QUEUE`, `BUILDKITE_PIPELINE_SLUG`, `BUILDKITE_ORGANIZATION_SLUG`, `BUILDKITE_BRANCH`, `BUILDKITE_SOURCE` | [`agent/agent_worker.go` L551-L567](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L551-L567) | Metric labels and tags |
| `BUILDKITE_ORGANIZATION_SLUG`, `BUILDKITE_PIPELINE_SLUG`, `BUILDKITE_BRANCH`, `BUILDKITE_AGENT_META_DATA_QUEUE`, `BUILDKITE_BUILD_ID`, `BUILDKITE_BUILD_NUMBER`, `BUILDKITE_BUILD_URL`, `BUILDKITE_STEP_KEY` | [`agent/json_job_logger.go` L18-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/json_job_logger.go#L18-L45), [`agent/job_logger.go` L14-L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_logger.go#L14-L19) | Structured fields on job output written to the agent's stdout, when `--write-job-logs-to-stdout` and `--log-format json` are both set |
| `BUILDKITE_AGENT_TOKEN` | [`agent/job_runner.go` L431-L432](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L431-L432) | Deleted from the job env |
| `BUILDKITE_PROTECTED_ENVIRONMENT_VARIABLES`, `BUILDKITE_PROTECT_DANGEROUS_GIT_ENVIRONMENT_VARIABLES`, and any name matching the operator's protected patterns | [`agent/job_runner.go` L434-L447](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L434-L447) | Removed from the job env and listed in `BUILDKITE_IGNORED_ENV` |
| `BUILDKITE_GIT_REMOTE_MIRROR_URL` | [`agent/job_runner.go` L461-L472](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L461-L472) | Kept only if `--allowed-repositories` permits it |
| `BUILDKITE_ALLOWED_REPOSITORIES`, in any case | [`agent/job_runner.go` L478-L483](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L478-L483) | Always replaced by the agent's value |
| `BUILDKITE_PLUGINS` | [`agent/job_runner.go` L485-L499](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L485-L499), [`agent/run_job.go` L410-L420](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L410-L420) | Kubernetes plugin stripped under the Kubernetes executor; checked against `--allowed-plugins`; compared during signature verification |
| `BUILDKITE_PROGRAM_STATUS` | [`agent/job_runner.go` L748-L753](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L748-L753) | A job value wins over the experiment default |
| `BUILDKITE_PLUGIN_VALIDATION` | [`agent/job_runner.go` L806-L817](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L806-L817) | `true`, `1` or `on` enables plugin validation |
| `OTEL_EXPORTER_OTLP_*` destinations | [`agent/job_runner.go` L449-L459](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L449-L459) | Suppress delivery of the control-plane OTLP exporter |
| `BUILDKITE_MESSAGE` | [`agent/job_runner.go` L35-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L35-L52), [`agent/job_runner.go` L874-L878](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L874-L878) | Truncated so that `BUILDKITE_MESSAGE=…\0` fits in 64 KiB, with a `[value truncated …]` suffix |
| `BUILDKITE_REPO` | [`agent/run_job.go` L343-L350](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L343-L350), [`agent/verify_job.go` L45-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L45-L53) | Checked against `--allowed-repositories`; `repository_url` in signature verification |
| every name (as sent) | [`agent/run_job.go` L351-L381](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L351-L381) | Checked against `--allowed-environment-variables` when that is set |
| `BUILDKITE_COMMAND`, `BUILDKITE_ARTIFACT_PATHS` | [`agent/verify_job.go` L63-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L63-L130) | Compared with the signed step |
| `BUILDKITE_COMPUTE_TYPE` | [`agent/run_job.go` L227-L234](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L227-L234) | When `self-hosted` and the step has a `cache` config, a notice in the job log |

**Precedence.** **Client:** about seventy variables are then set or overridden from agent configuration ([`agent/job_runner.go` L501-L872](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L501-L872)). Any server-sent value that is overwritten this way is listed in `BUILDKITE_IGNORED_ENV`. The exceptions are checkout-scoped variables set through `setCheckoutEnv`, where the job value wins unless the checkout-override mode locks it. A server cannot rely on delivering values for agent-owned names. The exact precedence matrix belongs to the agent's checkout-override configuration ([BK-AGENT-015](015-compatibility-and-capabilities.md)).

### `step` (`pipeline.CommandStep`)

`step` is decoded by `github.com/buildkite/go-pipeline` v0.19.1, the version pinned in [`go.mod` L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L26). The decoder (`CommandStep.UnmarshalJSON`) goes through an order-preserving decoder and YAML-style field tags with aliases ([`step_command.go` L24-L129](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command.go#L24-L129)). Unknown keys are kept in `RemainingFields` and do not cause an error. A `step` of `null`, or a missing `step`, gives an empty step. A `step` that is not an object, such as a string, fails the whole payload decode. **Client (observed in a local experiment):** the decoding probe in [Local experiments](#local-experiments) confirmed each of these, and also that `"secrets": null` fails the whole payload decode.

| Key (aliases) | Accepted shapes | Agent use |
|---------------|-----------------|-----------|
| `key` (`id`, `identifier`) | string | None |
| `label` (`name`) | string | None |
| `command` / `commands` | string, or list of strings (joined with `\n`) | Signature only |
| `env` | object string → string | Signature only |
| `plugins` | list of `{source: config}` or `"source"`; legacy single object; `null` | Signature only |
| `secrets` | list of strings; list of `{key, environment_variable}`; object `{ENV_VAR: key}`. `null` is a decode **error** | Re-serialised with `json.Marshal` into `BUILDKITE_SECRETS_CONFIG` as an array of `{"key", "environment_variable"}` objects ([`agent/job_runner.go` L625-L634](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L625-L634), [`secret.go` L16-L25](https://github.com/buildkite/go-pipeline/blob/v0.19.1/secret.go#L16-L25); [BK-AGENT-012](012-secrets-oidc-repository-credentials.md)); signature |
| `signature` | `{algorithm, signed_fields[], value}` | Signature verification |
| `matrix` | list (single anonymous dimension) or `{setup, adjustments}` | Signature (validates `matrix_permutation`) |
| `cache` | `false`; string; list of strings; `{name, paths, size}` | `paths` exported as `BUILDKITE_AGENT_CACHE_PATHS` ([BK-AGENT-013](013-cache.md)); self-hosted notice |
| `checkout` | `{skip, submodules, ssh_secret, commit_verification, depth, lfs, sparse{paths}, flags{clone,fetch,checkout,clean}}` | Signature only; shape defined in [`step_command_checkout.go` L34-L72](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command_checkout.go#L34-L72) (see [Signed steps](#signed-steps-payload-integrity)) |
| `artifact_paths` (`artifacts`) | string, or list of strings. A string has trailing `;` removed and is then split on `;`. A string containing `$` is kept as one element and split only after interpolation. A list keeps its elements as written. If both keys are present, `artifacts` wins ([`step_command.go` L90-L128](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command.go#L90-L128)) | Signature only |

**Shape details.**

- `secrets` from a list of strings sets `environment_variable` equal to `key`. In list-of-objects form, keys other than `key` and `environment_variable` are dropped ([`secrets.go` L20-L90](https://github.com/buildkite/go-pipeline/blob/v0.19.1/secrets.go#L20-L90)).
- `cache: false` means disabled ([`step_command_cache.go` L19-L68](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command_cache.go#L19-L68)).
- Plugin sources are canonicalised when the step is re-marshalled. For example `docker#v1` becomes `github.com/buildkite-plugins/docker-buildkite-plugin#v1` ([`plugin.go` L23-L65](https://github.com/buildkite/go-pipeline/blob/v0.19.1/plugin.go#L23-L65), [`plugins.go` L16-L94](https://github.com/buildkite/go-pipeline/blob/v0.19.1/plugins.go#L16-L94)).
- `matrix_permutation` maps dimension names to values. The single anonymous dimension uses the key `""` ([`interpolate_matrix.go` L42-L55](https://github.com/buildkite/go-pipeline/blob/v0.19.1/interpolate_matrix.go#L42-L55)).

**Required step fields.** **Server (required):** for an unsigned job, the agent needs nothing from `step` to run. `cache.paths` and `secrets` are optional inputs. If present, `step` MUST decode, because a decode failure makes the whole payload undecodable and the job is never accepted.

### Signed steps: payload integrity

When the agent has a verification JWKS (`--verification-jwks-file`), or when the step carries a signature and the agent has none, `Run` verifies the step after start and before any job code runs ([`agent/run_job.go` L162-L214](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L214)). On failure in `block` mode the job is finished with exit −1 and signal reason `signature_rejected`, and a `buildkite.job_signature_rejected` error is captured. That reporting is owned by [BK-AGENT-007](007-job-execution-lifecycle.md). In `warn` mode the job runs anyway.

**Client verification steps** ([`agent/verify_job.go` L39-L248](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L39-L248)):

1. `signature.VerifyStep` rebuilds the signed payload from the decoded step and checks the detached JWS in `signature.value` against the agent's keys ([`signature/steps.go` L72-L88](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/steps.go#L72-L88), [`signature/sign.go` L184-L258](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/sign.go#L184-L258)).
   - The payload is the RFC 8785 (JCS) canonical form of `{"alg": signature.algorithm, "values": {...}}`, where `values` holds one entry per name in `signed_fields` ([`signature/sign.go` L300-L320](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/sign.go#L300-L320)).
   - `command`, `env`, `plugins`, `matrix`, `secrets`, `checkout` and `artifact_paths` come from the decoded step. Empty values are canonicalised to `null`.
   - `repository_url` comes from the job's `BUILDKITE_REPO`.
   - Each `env::NAME` comes from the job env exactly as sent ([`signature/pipeline_invariants.go` L79-L162](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L79-L162)).
   - `command`, `env`, `plugins`, `matrix` and `repository_url` must always be in `signed_fields`. So must `secrets` when the step has secrets, and `checkout` when the step has a checkout config.
2. If `artifact_paths` is signed, `strings.Join(step.artifact_paths, ";")` must equal `BUILDKITE_ARTIFACT_PATHS` exactly. This is compared before matrix interpolation.
3. `matrix_permutation` must be a valid selection from `step.matrix`, honouring adjustments and skips. It is then interpolated into the step ([`step_command_matrix.go` L136-L211](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command_matrix.go#L136-L211)).
4. Each signed field is compared with the job:
   - `command` must equal `BUILDKITE_COMMAND` from the normalised env, after interpolation.
   - Every interpolated `step.env` entry must exist in the job env (as sent) with an equal value.
   - `plugins` must be JCS-equal to `BUILDKITE_PLUGINS`. Both empty counts as equal, where empty is `""`, `null` or `[]`.
   - `secrets` must match by index on `key` and `environment_variable`. Both sides of this check are `r.conf.Job.Step.Secrets` (`step` is `&r.conf.Job.Step`), so it always passes. The payload's `step.secrets` is checked only through the signature ([`agent/verify_job.go` L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L40), [`agent/verify_job.go` L200-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L200-L225)).
   - Each `env::NAME` must exist in the job env.
   - `matrix` and `repository_url` need no further check.
   - Any other field name is rejected as a "mystery signed field".

**What a server must preserve.** These are **Server (required)** for signed jobs that verifying agents are to run:

- `step.signature` MUST be delivered unchanged: `algorithm`, `signed_fields` and `value`.
- For agents with `--verification-jwks-file`, every step MUST carry a `signature`. Without one, `verifyJob` returns `ErrNoSignature` ([`agent/verify_job.go` L50-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L50-L56)). The job is then refused with `signature_rejected` in `block` mode ([`agent/run_job.go` L177-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L177-L197)), and `block` is the default when the behaviour is unset ([`agent/job_runner.go` L395-L404](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L395-L404)). In `warn` mode the job runs.
- The step fields named in `signed_fields` MUST decode to the same values that were signed. Byte-for-byte JSON is not required, because both sides canonicalise. Key order, whitespace, and the choice between equivalent shapes may change. Examples of equivalent shapes: a `commands` list versus a `\n`-joined `command`, or a single `plugins` object versus a list of one-item objects, since both decode the same way. Values may not change.
- `BUILDKITE_REPO` MUST equal the repository URL used at signing.
- For every `env::NAME` in `signed_fields`, `env[NAME]` MUST be present, spelled exactly as signed (case included), with the signed value.
- Every signed step env variable MUST appear in `env`, with its post-matrix value.
- `BUILDKITE_COMMAND` MUST equal the post-matrix `step.command`.
- `BUILDKITE_PLUGINS` MUST be JSON that is JCS-equal to the post-matrix `step.plugins` as go-pipeline re-marshals them, with canonical plugin sources.
- `BUILDKITE_ARTIFACT_PATHS` MUST equal the signed paths joined with `;`, without matrix interpolation.
- `matrix_permutation` MUST name a valid, non-skipped permutation of `step.matrix`.
- The server MAY add env variables that were not signed. Verification only checks presence and equality for signed names.

**How the signer builds the signed values.** Two upload-side behaviours decide what the job payload has to carry:

- **Client (secrets are merged before signing):** both `pipeline upload` and `tool sign` merge the pipeline-level `secrets` into every command step before signing. Step-level secrets come first, then pipeline-level secrets in declaration order. Duplicates are removed by `environment_variable`, keeping the first, and entries with an empty `environment_variable` are dropped. After signing, each step's own secrets are put back, so the upload carries pipeline-level secrets only at the top level ([`clicommand/pipeline_upload.go` L414-L435](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L414-L435), [`clicommand/tool_sign.go` L231-L299](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L231-L299)).
- **Client (verification reads the payload):** `verifyJob` rebuilds the signed values from the job payload alone. It takes `secrets` and `env` from the payload's `step`, and each `env::NAME` from the job's `env` as sent. It never sees the upload's top-level secrets or env ([`agent/verify_job.go` L39-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L39-L53), [`signature/pipeline_invariants.go` L79-L162](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L79-L162)).
- **Server (required):** for steps signed by this agent's signer, the job payload's `step.secrets` MUST be the step-first merged list described above, in that order. In general, it MUST equal whatever value was signed. The secrets semantics themselves are owned by [BK-AGENT-012](012-secrets-oidc-repository-credentials.md). The signature covers the JCS form of that array, so a different order or a missing inherited secret fails verification.
- **Client (pipeline env is not merged into the step):** pipeline-level `env` is never merged into `step.env`. The signer records each pipeline env variable that the step env does not override as a separate `env::NAME` field, valued from the upload's top-level `env` ([`signature/pipeline_invariants.go` L32-L76](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L32-L76)). At verification those values are read from the job's `env`.
- **Server (required):** for steps signed by this agent's signer, `step.env` MUST exclude pipeline env, and each pipeline variable the step does not override MUST arrive as a job `env` entry with its signed value. In general, `step.env` MUST equal the signed `env` value, and every `env::NAME` MUST be present in job `env`. Adding them to `step.env` changes the signed value and fails verification.
- **Client (`artifact_paths` signing):** this agent's `pipeline upload` and `tool sign` always sign with `artifact_paths` ([`clicommand/pipeline_upload.go` L426](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L426), [`clicommand/tool_sign.go` L395](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L395), [`clicommand/tool_sign.go` L467](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L467)). The signed value is `strings.Join(step.artifact_paths, ";")`, which is `""` when the step has none ([`signature/pipeline_invariants.go` L164-L171](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L164-L171)).
- **Client (older signatures):** a signature that does not list `artifact_paths` still verifies, and `BUILDKITE_ARTIFACT_PATHS` is then unchecked (the "old signature remains valid" case in [`agent/verify_job_case_test.go` L144-L210](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job_case_test.go#L144-L210)). So `artifact_paths` is signed by current signers, not by every signer.
- **Server (required):** when `artifact_paths` is signed, `step.artifact_paths` MUST carry the original, un-interpolated paths. `BUILDKITE_ARTIFACT_PATHS` MUST equal their `;` join, and must be empty or absent when the signed value is `""`. The join uses the decoded list, so the server's `BUILDKITE_ARTIFACT_PATHS` must not keep a trailing `;` that decoding removed: for a scalar `"a;b;"`, the join is `"a;b"`, and `"a;b;"` fails verification. The "upload source added" case rejects a job that adds paths ([`agent/verify_job_case_test.go` L144-L210](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job_case_test.go#L144-L210)).

**Behaviour confirmed by tests.** The upstream tests cover mixed-case env names that survive Windows normalisation, plugin aliasing, artifact-path binding, invalid matrix permutations, env mismatches, and missing pipeline env ([`agent/verify_job_case_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job_case_test.go), [`agent/integration/job_verification_integration_test.go` L354-L690](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_verification_integration_test.go#L354-L690)).

**Signed steps with `checkout` (client limitation).**

- **Client:** the rejection happens whenever `signed_fields` contains `checkout`. The agent's field-comparison switch has no `checkout` case, and `checkout` has no `env::` prefix, so the default branch rejects it as a mystery signed field (`ErrInvalidJob`). That includes a signer that lists `checkout` for an empty config. For a non-empty `checkout`, go-pipeline itself requires `checkout` in `signed_fields`, so such a step can never verify.
- **Client:** at the baseline, therefore, a verifying agent in `block` mode refuses every signed step that has checkout configuration ([`agent/verify_job.go` L122-L245](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L122-L245), [`signature/pipeline_invariants.go` L79-L110](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L79-L110)). Q-006-08.

### Example payload

```json
{
  "id": "0190abcd-0000-4000-8000-000000000001",
  "endpoint": "https://agent.example.test/v3",
  "state": "accepted",
  "env": {
    "BUILDKITE_JOB_ID": "0190abcd-0000-4000-8000-000000000001",
    "BUILDKITE_BUILD_URL": "https://ci.example.test/acme/app/builds/42",
    "BUILDKITE_REPO": "https://git.example.test/acme/app.git",
    "BUILDKITE_COMMIT": "4f1c2e0",
    "BUILDKITE_BRANCH": "main",
    "BUILDKITE_AGENT_NAME": "agent-1",
    "BUILDKITE_ORGANIZATION_SLUG": "acme",
    "BUILDKITE_PIPELINE_SLUG": "app",
    "BUILDKITE_PIPELINE_PROVIDER": "git",
    "BUILDKITE_COMMAND": "make test",
    "BUILDKITE_PLUGINS": "[]",
    "BUILDKITE_ARTIFACT_PATHS": "",
    "BUILDKITE_AGENT_META_DATA_QUEUE": "default"
  },
  "step": {
    "key": "test",
    "label": "Test",
    "command": "make test",
    "secrets": [{"key": "api_key", "environment_variable": "API_KEY"}],
    "cache": {"paths": ["node_modules"]}
  },
  "matrix_permutation": {},
  "chunks_max_size_bytes": 1048576,
  "chunks_interval_seconds": 1,
  "log_max_size_bytes": 1073741824,
  "token": "job-scoped-token",
  "runnable_at": "2026-01-01T00:00:00.000Z",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "tracestate": "",
  "priority": 0,
  "warnings": [{"message": "Example notice from the server"}]
}
```

## Local experiments

These probes ran against the baseline checkout with Go 1.27.4. They are reproducible, but they are not part of the upstream test suite. The probe is a separate Go module whose `go.mod` has `require github.com/buildkite/agent/v4 v4.0.0` and `replace github.com/buildkite/agent/v4 => <path to the baseline checkout>`, built with `GOFLAGS=-mod=mod`. It resolves `go-pipeline` v0.19.1 and `roko` v1.4.0 through the agent's `go.mod`.

**Decoding probe.** `json.Unmarshal` of each input into an `api.Job`:

| Input | Result |
|-------|--------|
| `{}` | ok; zero values, empty step |
| `{"step":null}` | ok; empty step |
| `{"step":{"commands":["a","b"],"unknown_x":1}}` | ok; `Command` = `"a\nb"`, `unknown_x` kept in `RemainingFields` |
| `{"step":"echo"}` | error: `unmarshalling CommandStep: incompatible types` |
| `{"step":{"secrets":null}}` | error: `unmarshaling secrets: secrets cannot be null` |
| `{"step":{"secrets":{"FOO":"bar"}}}` | ok; re-marshals as `[{"environment_variable":"FOO","key":"bar"}]` |
| `{"step":{"cache":false}}` / `{"step":{"cache":"node_modules"}}` | ok; disabled / `{"paths":["node_modules"]}` |
| `{"step":{"plugins":{"docker#v1":{"image":"x"}}}}` | ok; re-marshals as `[{"github.com/buildkite-plugins/docker-buildkite-plugin#v1":{"image":"x"}}]` |
| `{"step":{"matrix":["a","b"]}}` | ok |
| `{"id":"x","bogus":1}` | ok; unknown field ignored |
| `{"priority":"5"}` | error: cannot unmarshal string into `Job.priority` of type int |
| `{"env":{"A":1}}` | error: cannot unmarshal number into `Job.env.A` of type string |
| `{"env":null}` | ok; empty env |
| `{"chunks_max_size_bytes":-1}` | error: cannot unmarshal number -1 into uint64 |

**Retry probe.** For each case, an `httptest.Server` replied with the given status and body. A `text/html` `Content-Type` was set for the HTML body. The probe called `api.NewClient(logger.Discard, api.Config{Endpoint: srv.URL, Token: "t"}).AcceptJob(ctx, "abc.def")` and recorded `api.IsRetryableError(err)` and whether `err` was an `*api.UndecodableResponseError`. The request path was `/jobs/abc%2Edef/accept`. Results are listed under [`job.accept`](#jobaccept) retry.

## Configuration and gates

| Gate | Effect on this protocol |
|------|-------------------------|
| `--acquire-job` / `BUILDKITE_AGENT_ACQUIRE_JOB` | Registers with `ignore_in_dispatches: true` and feature `acquire-job`; uses `job.acquire` instead of `job.accept`; spawn must be 1; one job, then disconnect |
| `--reflect-exit-status` | In acquire-job mode, the process exits with the job's status |
| `--disconnect-after-job` | After one accepted job, finish carries `ignore_agent_in_dispatches: true` (BK-AGENT-007); later dispatches are ignored |
| `--verification-jwks-file`, verification failure behaviour (`block`/`warn`) | Enables [signed-step verification](#signed-steps-payload-integrity); `block` turns a per-job `image` under the Docker executor into a refusal |
| `--executor` (`docker`, `kubernetes`) | Docker reads `image`; Kubernetes strips the Kubernetes plugin from `BUILDKITE_PLUGINS` |
| `--allowed-repositories`, `--allowed-environment-variables`, `--allowed-plugins` | Validate `BUILDKITE_REPO`, env names and `BUILDKITE_PLUGINS`; refusal after start (BK-AGENT-007) |
| OpenTelemetry tracing | Gates use of `traceparent` and `tracestate` |
| `core` package | Second client of acquire, start, chunks and finish; uses the agent access token throughout |

## Open questions

- **Q-006-01.** What does the server do with `X-Buildkite-Lock-Acquire-Job: 1`, and how does it answer an acquire without that header? The only evidence is that the test fake requires it and that 423 is handled.
- **Q-006-02.** Is `X-Buildkite-Backoff-Sequence` only informational, or does the server use it to compute `Retry-After` or to limit waiting?
- **Q-006-03.** Which status does the server return to accept for a job that was cancelled, already accepted by another agent, or dispatched to a different agent? The agent treats every HTTP error status the same way.
- **Q-006-04.** Are accept and acquire idempotent for the agent that already owns the job? The client retries both after transport errors, and acquire also after 429 and 5xx, so a lost success response followed by a 422 strands the job or exits 27.
- **Q-006-05.** How does the server recover a job that was accepted or acquired but never started, for example after a `NewJobRunner` failure or a failed start? And a job that was started but never finished, for example with `chunks_max_size_bytes` 0? The agent sends no signal in either case.
- **Q-006-06.** `agent start` maps `core.ErrJobLocked` to exit 28, but `AgentWorker.Start` never returns that error. A job still locked after the acquire loop leads to exit 0. Is the intended contract exit 28?
- **Q-006-07.** What do the payload's `endpoint` and `state` fields mean? The agent decodes them and never reads them.
- **Q-006-08.** Signed steps with non-empty `checkout` cannot pass verification on a baseline agent, because the agent has no `checkout` comparison case. Is this an intended gap pending agent support? Should a server avoid sending signed `checkout` configuration to such agents?
- **Q-006-09.** Exactly which variables does accept merge into `env` from the agent's registration ("the agents environment is applied to the job")? `BUILDKITE_AGENT_NAME` is one, since the bootstrap requires it and the agent never sets it. Are `BUILDKITE_AGENT_ID` and `BUILDKITE_AGENT_META_DATA_*` others?
- **Q-006-10.** Does the acquire response's `env` carry the same agent-specific merge as accept? The client comment documents it only for accept.
- **Q-006-11.** What do the server's `priority` values mean, and what is their range? The agent uses `priority` only as a metric label.
- **Q-006-12.** Which job states produce 422 and which produce 423 on acquire? Is 423 used for anything other than unmet dependencies?
- **Q-006-13.** The agent does not deduplicate job IDs dispatched more than once, so it can accept the same job a second time after the first run. What does the server return for that second accept, especially when the job is finished, or is accepted but stranded? A 2xx makes the agent run the job again.
