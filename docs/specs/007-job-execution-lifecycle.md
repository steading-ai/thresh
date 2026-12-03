---
id: BK-AGENT-007
title: Job Execution Lifecycle
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/jobs.go
    - api/jobs_test.go
    - api/captured_errors.go
    - api/captured_errors_test.go
    - api/retryable.go
    - api/client.go
    - api/agents.go
    - core/client.go
    - core/job_controller.go
    - core/process_exit.go
    - agent/run_job.go
    - agent/run_job_test.go
    - agent/job_runner.go
    - agent/job_runner_test.go
    - agent/job_errors.go
    - agent/job_errors_test.go
    - agent/job_executor.go
    - agent/log_streamer.go
    - agent/agent_worker.go
    - agent/agent_worker_action.go
    - agent/agent_worker_heartbeat.go
    - agent/integration/test_helpers.go
    - agent/job_log_tmpfile_test.go
    - internal/e2e/job_update_timeout_test.go
    - agent/integration/job_runner_integration_test.go
    - clicommand/agent_start.go
    - clicommand/cancel_signal.go
    - clicommand/agent_stop.go
    - clicommand/job_promise_failure.go
    - clicommand/job_capture_error.go
    - clicommand/capture_agent_error.go
    - clicommand/job_update.go
    - internal/job/api.go
    - internal/job/job_errors.go
    - internal/job/api_test.go
    - internal/job/job_errors_test.go
    - internal/job/executor.go
    - internal/process/signal_notwindows.go
    - internal/process/signal_windows.go
    - internal/experiments/experiments.go
    - jobapi/routes.go
    - jobapi/promise_failure.go
    - jobapi/captured_errors.go
    - jobapi/captured_errors_test.go
    - jobapi/server_test.go
    - core/controller.go
    - internal/job/git_errors.go
    - internal/job/checkout_remote_mirror.go
    - internal/job/plugin.go
    - clicommand/artifact_upload.go
    - clicommand/artifact_download.go
    - clicommand/cache_save.go
    - clicommand/cache_restore.go
    - clicommand/pipeline_upload.go
    - clicommand/oidc_request_token.go
    - clicommand/git_credentials_helper.go
    - clicommand/secret_get.go
    - kubernetes/runner.go
    - internal/dockerexec/execution.go
    - AGENTS.md
    - github.com/buildkite/roko@v1.4.0/retrier.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-004
  - BK-AGENT-006
  - BK-AGENT-008
  - BK-AGENT-011
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-007: Job Execution Lifecycle

## Summary

This specification covers everything the agent sends or reads on the control plane between accepting a job ([BK-AGENT-006](006-job-acquisition.md)) and reporting it finished. It owns six operations:

- [`job.start`](#jobstart): `PUT /jobs/{id}/start`, the first call of every job run.
- [`job.state`](#jobstate): `GET /jobs/{id}`, polled while the job's process runs, to learn that the job was cancelled or timed out.
- [`job.finish`](#jobfinish): `PUT /jobs/{id}/finish`, the exit report, sent once all log chunks have been uploaded.
- [`job.promise_failure`](#jobpromise_failure): `PUT /jobs/{id}/promise_failure`, sent from inside a running job to declare an early non-zero exit status. The job keeps running.
- [`job.errors.capture`](#joberrorscapture): `POST /jobs/{id}/errors`, a best-effort structured error report, sent by the agent when it refuses a job and by the job itself through the Local Job API.
- [`job.update`](#jobupdate): `PUT /jobs/{id}`, sent from inside a job to change a mutable attribute, such as `timeout`.

Who initiates them:

- `job.start`, `job.state` and `job.finish` are sent by the agent's job runner (`agent.JobRunner`) for every job the agent runs, in every run mode (dispatched jobs, `--acquire-job`, `--disconnect-after-job`). They are unconditional. The library entry point `core.JobController` also sends `job.start` and `job.finish` for third-party runners ([`core/job_controller.go` L55-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L55-L64)).
- `job.promise_failure`, `job.update` and the job-side `job.errors.capture` are sent only when the job's own script runs `buildkite-agent job promise-failure`, `buildkite-agent job update` or `buildkite-agent job capture-error`, or when the bootstrap reports an error after the job opted in with `BUILDKITE_CAPTURE_AGENT_ERRORS=true` (automatic bootstrap reports also need the bootstrap's `BUILDKITE_AGENT_JOB_API_CAPTURE_ERROR=true` and stop once the job is cancelled, which the bootstrap marks with `BUILDKITE_JOB_CANCELLED=true`). They are optional.
- The agent-side `job.errors.capture` is sent by the job runner when it refuses or loses a job and the job opted in with `BUILDKITE_CAPTURE_AGENT_ERRORS=true`.

Log chunk upload (`logs.chunk.upload`) belongs to [BK-AGENT-008](008-job-logs.md). Its ordering relative to `job.finish` is described here because the finish body reports the chunk failure count. The credential each call carries is stated per operation; the credential model itself belongs to [BK-AGENT-002](002-authentication-and-credentials.md). URL construction, headers, error bodies and HTTP timeouts belong to [BK-AGENT-001](001-transport-and-conventions.md). Retry vocabulary and the authoritative per-operation retry table belong to [BK-AGENT-014](014-error-handling-and-reliability.md#retry-matrix). Each operation section here summarises its retry behaviour and links its row in that matrix, which is authoritative.

### Credential used by the job runner

**Client:** when the job payload returned by accept or acquire carries a non-empty `token`, the job runner builds a new API client with that token in place of the agent access token ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)). Every call in this specification sent by the job runner (`job.start`, `job.state`, `job.finish`, agent-side `job.errors.capture`) uses that client. Otherwise those calls use the agent access token. The same token is exported to the bootstrap as `BUILDKITE_AGENT_ACCESS_TOKEN` ([`agent/job_runner.go` L1058-L1060](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1058-L1060)), which is how the job-side calls (`job.promise_failure`, `job.update`, job-side `job.errors.capture`) authenticate; the integration test `TestJobRunner_WhenJobHasToken_ItOverridesAccessToken` checks this ([`agent/integration/job_runner_integration_test.go` L709-L748](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L709-L748)). This document calls that credential the job access token (`job-access-token` in the coverage manifest). When the payload carries no `token`, the same calls carry the agent access token instead; the credential model belongs to [BK-AGENT-002](002-authentication-and-credentials.md).

**Client:** the library path is an exception. `core.Controller` registers with a registration token, then switches its client to the agent access token from the register response ([`core/controller.go` L39-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L39-L68)). `Controller.NewJobController` hands that client to the job controller ([`core/controller.go` L88-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L88-L91)), and `JobController` never reads `job.token`, so `job.start` and `job.finish` sent through `core` carry the agent access token (`agent-access-token`), whether or not the payload has a job token ([`core/job_controller.go` L55-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L55-L64)).

## Interaction sequences

### Normal execution

```mermaid
sequenceDiagram
    autonumber
    participant W as Agent worker
    participant R as Job runner
    participant P as Bootstrap process
    participant S as Server
    Note over W,S: job.accept or job.acquire (BK-AGENT-006)
    W->>R: NewJobRunner (switch to job token if present)
    R->>S: PUT /jobs/{id}/start {started_at}
    S-->>R: 2xx (body ignored)
    R->>R: start log streamer workers
    R->>R: refusal checks (env, signature, allowlists, pre-bootstrap hook)
    R->>P: start bootstrap
    par log streaming (BK-AGENT-008)
        loop every chunks_interval_seconds
            R->>S: POST /jobs/{id}/chunks
        end
    and cancellation polling
        loop every job_status_interval plus jitter, until process exits
            R->>S: GET /jobs/{id}
            S-->>R: {"state": "..."}
        end
    end
    P-->>R: exit status / signal
    R->>R: stop helpers, flush final log output
    R->>S: POST /jobs/{id}/chunks (remaining chunks, all complete)
    R->>R: process cleanup, optional post-bootstrap hook, delete env files
    R->>S: PUT /jobs/{id}/finish {exit_status, signal, signal_reason, finished_at, chunks_failed_count}
    S-->>R: 2xx (body ignored)
    R-->>W: return, worker resumes pinging
```

### Start failure

```mermaid
sequenceDiagram
    autonumber
    participant R as Job runner
    participant S as Server
    loop up to 7 attempts, sleeps 1, 2, 4, 8, 16, 32 s
        R->>S: PUT /jobs/{id}/start
        alt 2xx
            S-->>R: ok
        else 429 or 5xx, or retryable network error
            S-->>R: retry
        else any other status or error
            S-->>R: break immediately
        end
    end
    Note over R: on failure Run returns the error before the deferred cleanup is registered
    Note over R,S: no log chunks, no job.state polling, no job.finish: the job is abandoned
```

### Cancellation

```mermaid
sequenceDiagram
    autonumber
    participant C as Cancellation checker
    participant R as Job runner
    participant P as Bootstrap process
    participant S as Server
    C->>S: GET /jobs/{id}
    alt state is canceling or canceled
        S-->>C: {"state":"canceling"}
        C->>R: Cancel(CancelReasonJobState)
    else state is timing_out or timed_out
        S-->>C: {"state":"timing_out"}
        C->>R: Cancel(CancelReasonJobTimeout), write job timeout marker file
    else 401
        S-->>C: 401
        C->>R: Cancel(CancelReasonInvalidToken)
    else any other state, status or error
        S-->>C: ignored, poll again next interval
    end
    R->>P: Interrupt (cancel-signal, default SIGTERM)
    alt exits within cancel-signal-timeout (default 10 s)
        P-->>R: exit
    else still running
        R->>P: Terminate (SIGKILL)
    end
    Note over R: signal_reason = cancel, exit status 0 becomes 1
    R->>S: chunks, then PUT /jobs/{id}/finish
```

A forced agent stop takes the same path from `Cancel` onwards with `CancelReasonAgentStopping`, producing `signal_reason: agent_stop` (see [Other cancellation channels](#other-cancellation-channels)).

### Refusal

```mermaid
sequenceDiagram
    autonumber
    participant R as Job runner
    participant S as Server
    R->>S: PUT /jobs/{id}/start
    S-->>R: 2xx
    R->>R: refusal check fails (env, signature, allowlist, pre-bootstrap hook)
    R->>R: write reason to job log
    opt job opted in with BUILDKITE_CAPTURE_AGENT_ERRORS=true (not for invalid env)
        R->>S: POST /jobs/{id}/errors {code, message, timestamp, idempotency_key} (1 attempt, 2 s)
    end
    Note over R: the bootstrap never starts, no job.state polling
    R->>S: POST /jobs/{id}/chunks (refusal text)
    R->>S: PUT /jobs/{id}/finish {exit_status:"-1", signal_reason:"agent_refused" or "signature_rejected"}
```

### Promised failure

```mermaid
sequenceDiagram
    autonumber
    participant J as Job script
    participant L as Local Job API (in bootstrap)
    participant S as Server
    J->>L: buildkite-agent job promise-failure 1 (POST /api/current-job/v0/promise-failure)
    alt first call for this exit status
        L->>S: PUT /jobs/{id}/promise_failure {exit_status:1, reason}
        S-->>L: 204
        L-->>J: {"outcome":"declared","accepted":true}
    else already declared, or terminal 4xx cached
        L-->>J: {"outcome":"debounced", ...} (no request)
    end
    Note over J,S: the job keeps running and later sends job.finish as usual
    opt Local Job API unavailable or unreachable
        J->>S: PUT /jobs/{id}/promise_failure directly (up to 10 attempts)
    end
```

## State machines

The job as observed by the agent. The server-side states the agent reads through `job.state` appear only as transition guards.

```mermaid
stateDiagram-v2
    [*] --> Accepted: job.accept / job.acquire (BK-AGENT-006)
    Accepted --> Abandoned: job.start fails or job already cancelled locally
    Accepted --> Abandoned: NewJobRunner fails, nothing is sent
    Accepted --> Started: job.start 2xx
    Started --> Abandoned: log streamer fails to start (chunks_max_size_bytes is 0)
    Started --> Refused: env invalid, signature, allowlist or pre-bootstrap hook refusal
    Started --> Running: bootstrap process started
    Started --> Finishing: process failed to run (process_run_error)
    Running --> Canceling: state canceling/canceled/timing_out/timed_out, 401 on job.state, or forced agent stop
    Running --> Finishing: process exited
    Canceling --> Finishing: process exited after interrupt, or killed after grace period
    Refused --> Finishing
    Finishing --> Finished: final chunks uploaded, job.finish 2xx
    Finishing --> FinishUnreported: job.finish exhausted retries or hit a non-retryable status
    Abandoned --> [*]
    Finished --> [*]
    FinishUnreported --> [*]
```

**Client:** `Running` begins when the bootstrap process signals that it has started, not when `job.start` succeeds; polling of `job.state` happens only in `Running` and `Canceling` ([`agent/job_runner.go` L1077-L1081](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1077-L1081)). `Abandoned` is also reached before `job.start` when `NewJobRunner` fails (see [Pre-start failure](#jobstart)). In `Abandoned` the agent sends nothing more for the job and returns to its dispatch loop (or exits, in acquire-job mode). In `FinishUnreported` it logs `Couldn't mark job as finished` and also returns to its dispatch loop ([`agent/run_job.go` L625-L629](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L625-L629)).

## Operations

### job.start

| Field | Value |
|-------|-------|
| Method and path | `PUT /jobs/{id}/start` |
| Credential | `job-access-token` (job runner); `agent-access-token` (`core.JobController`) |
| Client symbol | `api.(*Client).StartJob` ([`api/jobs.go` L122-L134](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L122-L134)), wrapped by `core.(*Client).StartJob` ([`core/client.go` L331-L360](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L331-L360)) |
| Call sites | `agent.(*JobRunner).Run` ([`agent/run_job.go` L94-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L94-L101)); `core.(*JobController).Start` ([`core/job_controller.go` L55-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L55-L59)) |

**Request.** A JSON body `{"started_at": "<timestamp>"}` (see [Wire format](#start-request)). How the server uses it is open ([Q-007-09](#open-questions)). `core.(*Client).StartJob` sets `started_at` to the current time in UTC formatted with Go's `time.RFC3339Nano`, overwriting any `started_at` the job payload carried ([`core/client.go` L335-L336](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L335-L336)). The field is `omitempty` but always non-empty from both call sites.

**Response.** The body is not read (`doRequest(req, nil)`). Any 2xx is success ([`api/client.go` L348-L386](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L386)).

**Preconditions and postconditions.**

- **Client:** start is the first call of `JobRunner.Run`, sent before the log streamer starts, before any refusal check and before the bootstrap starts ([`agent/run_job.go` L94-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L94-L117)). The only thing that can stop it being sent is a local cancellation between creating the runner and running it, in which case `Run` returns `job already cancelled before running` and sends nothing ([`agent/run_job.go` L85-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L85-L87)).
- **Server (inferred):** after a 2xx the server treats the job as running on this agent. The client relies on that only insofar as it next sends log chunks, `job.state` polls and `job.finish` for the same job.

**Retry.** Authoritative row: [BK-AGENT-014 retry matrix](014-error-handling-and-reliability.md#job-acquisition-and-execution), `PUT /jobs/{id}/start`. **Client:** up to 7 attempts with `roko.Exponential(2s, 0)` and no jitter. That strategy's interval is `2^n` seconds, where `n` is the number of attempts that have already failed ([`roko` `retrier.go` L55-L67](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L55-L67)); the retry loop computes it before each attempt and sleeps it after a failure ([`roko` `retrier.go` L277-L298](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L298)). So it sleeps 1, 2, 4, 8, 16 and 32 seconds between attempts (63 s in total) ([`core/client.go` L338-L342](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L338-L342)). An attempt is retried when the response status is 429 or ≥ 500 ([`api/retryable.go` L28-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L28-L39)) or when there is no usable response and the error is a retryable network error, such as connection refused or reset, a timeout, `no such host`, an unexpected EOF or a lost HTTP/2 connection ([`api/retryable.go` L48-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L48-L85)). Any other error, including every other 4xx, logs `Buildkite rejected the call to start the job` and stops retrying ([`core/client.go` L343-L359](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L343-L359)). There is no overall deadline other than the caller's context.

**Failure consequence.** **Client:** when start fails, `Run` returns the error at [`agent/run_job.go` L99-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L99-L101). The deferred function that flushes logs and calls `job.finish` is registered later, at [`agent/run_job.go` L127-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L127-L139), so **`job.finish` is never sent for a job whose start failed**. No log chunks are uploaded and no polling happens. The worker logs `failed to run job` and goes back to pinging ([`agent/agent_worker.go` L593-L596](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L593-L596), [`agent/agent_worker_action.go` L176-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L189)); in acquire-job mode the agent exits with the error.

**Client:** any non-retryable rejection of start (a 4xx other than 429) makes the agent drop the job without running it; a 429 or 5xx makes it retry for about a minute. **Server (inferred):** a non-retryable status is therefore the only way, visible to the client, to stop a job between accept and start. What the server does with an accepted job that is never started is not visible to the client ([Q-007-01](#open-questions)).

**Second abandonment point.** **Client:** after start succeeds, `Run` starts the log streamer, and `LogStreamer.Start` fails when the job payload's `chunks_max_size_bytes` is 0 ([`agent/log_streamer.go` L86-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L86-L100)). That error also returns before the deferred cleanup is registered ([`agent/run_job.go` L114-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L114-L117)), so the job is started on the server but never finished and never runs. **Server (required):** the job payload MUST carry a positive `chunks_max_size_bytes`; the payload is owned by [BK-AGENT-006](006-job-acquisition.md). Every `api.Job` literal in `agent/integration/` sets it, for example [`agent/integration/job_runner_integration_test.go` L672-L679](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L672-L679).

**Pre-start failure.** **Client:** `NewJobRunner` runs before `job.start` and can fail: an unknown executor or an executor that cannot be prepared ([`agent/job_runner.go` L208-L213](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L208-L213)), an invalid verification-failure behaviour ([`agent/job_runner.go` L215-L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L215-L218)), or failing to create the Docker job context directory ([`agent/job_runner.go` L250-L265](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L250-L265)). `RunJob` then returns `failed to initialize job` ([`agent/agent_worker.go` L584-L586](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L584-L586)). The job has been accepted, but nothing more is sent for it, not even `job.start` ([Q-007-01](#open-questions)).

### job.state

| Field | Value |
|-------|-------|
| Method and path | `GET /jobs/{id}` |
| Credential | `job-access-token` |
| Client symbol | `api.(*Client).GetJobState` ([`api/jobs.go` L66-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L66-L82)) |
| Call site | `agent.(*JobRunner).jobCancellationChecker` ([`agent/job_runner.go` L1067-L1141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1067-L1141)), the only caller |

**Request.** No body, no query parameters.

**Response.** A JSON object decoded into `{"state": string}` ([`api/jobs.go` L49-L51](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L49-L51)). Unknown fields are ignored. **Server (required):** a 2xx response MUST carry a JSON body; a body that fails to decode is an error ([`api/client.go` L367-L384](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L367-L384)), which the checker treats like any other failed poll (ignored until the next tick). **Server (inferred):** the response is the server's job representation, of which the agent reads only `state`.

**State values acted on.** **Client:** the checker switches on the exact strings ([`agent/job_runner.go` L1130-L1139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1130-L1139)):

| `state` | Action | Cancel reason |
|---------|--------|---------------|
| `canceling` | Cancel the job | `CancelReasonJobState` ("job cancelled on Buildkite") |
| `canceled` | Cancel the job | `CancelReasonJobState` |
| `timing_out` | Write the job timeout marker file, then cancel | `CancelReasonJobTimeout` ("job timed out on Buildkite") |
| `timed_out` | Write the job timeout marker file, then cancel | `CancelReasonJobTimeout` |
| anything else, including empty | Nothing | — |

**Server (required):** for the agent to cancel a running job, the server MUST either report one of these four strings in `state` or answer this request with 401 (see Error handling below). These are the only server-side signals the agent acts on while a job runs; the other cancellation route is local (see [Other cancellation channels](#other-cancellation-channels)). No upstream test asserts on the poller, `GetJobState` or these strings. Test servers answer `GET /jobs/{id}` with `{"state":"running"}` ([`agent/integration/test_helpers.go` L170-L175](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/test_helpers.go#L170-L175), [`agent/job_log_tmpfile_test.go` L65-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_log_tmpfile_test.go#L65-L67)), so the request runs during those tests, but nothing checks it; this section rests on reading the source. The full vocabulary of `state` is not visible to the client ([Q-007-03](#open-questions)).

**Error handling.** **Client:** a 401 response logs `Invalid access token, cancelling job` and cancels the job with `CancelReasonInvalidToken` ([`agent/job_runner.go` L1118-L1124](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1118-L1124)). Every other error (any other status, network error, undecodable body) logs `Problem with getting job state` and the loop continues to the next tick ([`agent/job_runner.go` L1124-L1128](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1124-L1128)). There is no retry inside a poll and no limit on consecutive failures. **Server (inferred):** a 401 on this endpoint is a way to stop a job whose token the server has revoked; the agent will then report `signal_reason: cancel`.

**Timing.** **Client:**

- Polling starts only when the bootstrap process signals it has started ([`agent/job_runner.go` L1077-L1081](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1077-L1081)); refusal checks and the pre-bootstrap hook run before that, unpolled.
- The interval is `JobStatusInterval`, which the worker sets from the register response's `job_status_interval` in seconds ([`agent/agent_worker.go` L577](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L577), [`api/agents.go` L30](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L30)); registration is owned by [BK-AGENT-003](003-agent-lifecycle.md).
- The first poll fires immediately (a pre-filled channel), and every poll, including the first, waits a uniformly random jitter in `[0, interval)` before sending ([`agent/job_runner.go` L1083-L1114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1083-L1114)). Successive polls are therefore between 0 and 2 intervals apart, 1 interval on average.
- Polling stops when the process exits or the job's helper context is cancelled ([`agent/job_runner.go` L1095-L1111](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1095-L1111)).
- `Cancel` is called synchronously from the loop and blocks until the process exits or is killed, so no polls are sent during the grace period ([`agent/run_job.go` L761-L825](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L761-L825)).

**Zero interval.** **Client:** `NewJobRunner` intends to default a zero `JobStatusInterval` to 1 s, but assigns the default to its local copy of the configuration after that copy has already been stored in the runner ([`agent/job_runner.go` L199-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L199-L222)); `r.conf` is not reassigned afterwards. **Client (observed in a local experiment):** a Go test in a separate module, with `replace github.com/buildkite/agent/v4 => <checkout at the baseline>` and the checkout's `go.sum`, called `agent.NewJobRunner` with `JobStatusInterval: 0`, `Job: &api.Job{ID: "j", ChunksMaxSizeBytes: 1024}`, `AgentConfiguration{BootstrapScript: "/usr/bin/true"}`, a metrics scope and a temporary `JobContextDir`. It then read the unexported field with `reflect.ValueOf(jr).Elem().FieldByName("conf").FieldByName("JobStatusInterval").Int()`, which returned 0. It was run with Go 1.27.3, `GOFLAGS=-mod=mod GOPROXY=off`. The checker then calls `time.NewTicker(0)` ([`agent/job_runner.go` L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1083)), which panics for a non-positive duration, in a goroutine without a recover ([`agent/run_job.go` L316](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L316)), so the agent process crashes once the bootstrap starts and the job is never finished. **Server (required):** the register response's `job_status_interval` MUST be a positive integer. Integration tests always pass a non-zero interval ([`agent/integration/test_helpers.go` L80-L89](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/test_helpers.go#L80-L89)).

### job.finish

| Field | Value |
|-------|-------|
| Method and path | `PUT /jobs/{id}/finish` |
| Credential | `job-access-token` (job runner); `agent-access-token` (`core.JobController`) |
| Client symbol | `api.(*Client).FinishJob` ([`api/jobs.go` L136-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L136-L153)), wrapped by `core.(*Client).FinishJob` ([`core/client.go` L210-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L210-L242)) |
| Call sites | `agent.(*JobRunner).cleanup` ([`agent/run_job.go` L625-L629](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L625-L629)); `core.(*JobController).Finish` ([`core/job_controller.go` L61-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L61-L64)) |

**Request.** A JSON body with `exit_status`, `signal`, `signal_reason`, `finished_at`, `chunks_failed_count` and, in one mode, `ignore_agent_in_dispatches` (see [Wire format](#finish-request)). How the server uses `finished_at` is open ([Q-007-09](#open-questions)). `core.(*Client).FinishJob` fills them from the run's `core.ProcessExit` ([`core/process_exit.go` L10-L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/process_exit.go#L10-L14)) and the arguments ([`core/client.go` L212-L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L212-L218)):

- `exit_status` is `strconv.Itoa(exit.Status)`, a decimal string, so it is always present, including `"0"`. With the default exec executor on Unix, `"-1"` means the job's command did not run or was killed by a signal. The Kubernetes and Docker executors can report other values (see [Exit status derivation](#exit-status-derivation)).
- `signal` is present only when the exec executor's bootstrap process was terminated by a signal. The Kubernetes and Docker executors never report one ([`kubernetes/runner.go` L469-L485](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/kubernetes/runner.go#L469-L485), [`internal/dockerexec/execution.go` L109-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/dockerexec/execution.go#L109-L112)). With the exec executor, on Unix it is the signal name such as `SIGKILL` or `SIGTERM` ([`internal/process/signal_notwindows.go` L66-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/signal_notwindows.go#L66-L72)), on Windows Go's description of the signal ([`internal/process/signal_windows.go` L149](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/signal_windows.go#L149)).
- `signal_reason` is present only when the agent set one; values in [Signal reasons](#signal-reasons).
- `finished_at` is the UTC time formatted with `time.RFC3339Nano`.
- `chunks_failed_count` is always present (no `omitempty`): the number of log chunks the log streamer gave up on. `core.JobController` always sends 0.
- `ignore_agent_in_dispatches` is a pointer: present as `true` only when the agent runs with `--disconnect-after-job` and the job came through dispatch and accept ([`agent/agent_worker_action.go` L230-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L230-L238)); omitted otherwise, including in acquire-job mode, which passes `nil` ([`agent/agent_worker.go` L543-L544](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L543-L544)).

**Response.** The body is not read. Any 2xx is success.

**Server (inferred):** `ignore_agent_in_dispatches: true` asks the server not to dispatch further jobs to this agent; the client comment says it signals the agent is "not interested in jobs after this one", and the action loop logs an error if a job is dispatched anyway ([`agent/agent_worker_action.go` L155-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L155-L163)). Whether the server must honour it is open ([Q-007-08](#open-questions)).

**Ordering.** **Client:** finish is the last thing `cleanup` does, and cleanup runs from a function deferred in `Run` after start and log-streamer start succeed, so it runs on every later return path, including refusals ([`agent/run_job.go` L127-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L127-L139)). Its steps, in order ([`agent/run_job.go` L557-L632](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L557-L632)):

1. Record `finishedAt`.
2. Hand any buffered output to the log streamer, then `logStreamer.Stop()`, which closes the chunk queue and blocks until every worker has finished uploading, including retries ([`agent/log_streamer.go` L163-L175](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L163-L175)). The chunk failure count is final from this point.
3. Wait for the log-streaming and cancellation-checking goroutines.
4. Clean up the job execution, bounded by 30 s ([`agent/job_executor.go` L111](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_executor.go#L111)).
5. When the `post-bootstrap-hook` experiment is enabled and the hook exists, run it and record `finishedAt` again. The hook is looked up only after the bootstrap has run, so it never runs for a refused or abandoned job ([`agent/run_job.go` L314-L321](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L314-L321)). It runs with cancellation detached and is bounded by `--post-bootstrap-timeout` (default 1 s; a value ≤ 0 also means 1 s), which bounds the extra delay before `job.finish`. It receives the exit values as `BUILDKITE_BOOTSTRAP_EXIT_STATUS`, `BUILDKITE_BOOTSTRAP_SIGNAL` and `BUILDKITE_BOOTSTRAP_SIGNAL_REASON`, writes its output to the agent log, and sends nothing to the server ([`agent/job_runner.go` L1003-L1040](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1003-L1040), [`clicommand/agent_start.go` L440-L441](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L440-L441), [`clicommand/agent_start.go` L1157](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1157)) ([`internal/experiments/experiments.go` L30](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L30)).
6. Delete the env files, the job-log temporary file and the job timeout marker file; emit metrics.
7. Send `job.finish` with `r.logStreamer.FailedChunks()`.

So every log chunk upload for the job has completed or been abandoned before finish is sent, and `chunks_failed_count` counts all of them. The comment at [`agent/run_job.go` L625-L626](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L625-L626) gives the reason: "Once we tell the API we're finished it might assign us new work". **Server (inferred):** the server may treat `job.finish` as the end of the job's log stream and as the point at which the agent is free for new work. Cleanup uses the context passed to `Run`, not the job's helper context, so neither `JobRunner.Cancel` nor a forced stop cancels it. It is not detached, though: if the worker's own context is cancelled, the final chunk uploads and `job.finish` are cut short, as the comment at [`agent/agent_worker.go` L523-L530](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L523-L530) notes ([`agent/run_job.go` L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L139)).

**Retry.** Authoritative row: [BK-AGENT-014 retry matrix](014-error-handling-and-reliability.md#job-acquisition-and-execution), `PUT /jobs/{id}/finish`. **Client:** `core.(*Client).FinishJob` wraps the call in a 1-hour context deadline and a retrier of 12 attempts using `roko.ExponentialSubsecond(2s)` with jitter of up to 1 s ([`core/client.go` L222-L230](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L222-L230)). The strategy waits `2000^(n/16+1)` milliseconds after attempt `n` ([`roko` `retrier.go` L83-L93](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L83-L93); jitter [`roko` `retrier.go` L195-L205](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L195-L205)), so the 11 waits are about 2.0, 3.2, 5.2, 8.3, 13.4, 21.5, 34.6, 55.6, 89.4, 143.8 and 231.3 s, about 608 s in total plus jitter, matching the comment "12 attempts ≈ 10 minutes of total sleep". Retries follow `api.BreakOnNonRetryable` ([`api/retryable.go` L87-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L87-L120)): a status of 429 or ≥ 500, an undecodable response or a retryable network error is retried; anything else stops. The comment at [`core/client.go` L232-L236](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L232-L236) states the intended meaning: "Non-retryable responses (e.g. 422, or 401 when job tokens are being used) mean the job has been cancelled or otherwise already finished. We should stop trying and go find more work to do."

**Client:** a non-retryable 4xx stops the agent's finish retries at once; a 429 or 5xx makes it retry for about ten minutes, during which it does not ping. **Server (inferred):** from the comment above, a server that has already finished or cancelled the job answers 422, or 401 once the job token is revoked. A finish whose response was lost will be retried, so the server may see the same finish twice ([Q-007-04](#open-questions)).

**Failure consequence.** **Client:** when finish fails for good, the error is logged and `Run` still returns `nil`, so the worker returns to pinging as if the job had finished. While finish is retrying, the worker does not ping, because the action loop runs the job synchronously ([`agent/agent_worker_action.go` L176-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L192)). In acquire-job mode a non-zero exit status is returned to the caller so the process exits with it ([`agent/run_job.go` L132-L138](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L132-L138)).

**Forced stop budget.** **Client:** on a forced stop, the signal handler exits the process with status 1 after `cancel-signal-timeout + cancel-cleanup-timeout + 1s` (10 s + 5 s + 1 s by default) whether or not the job has been finished ([`clicommand/agent_start.go` L1600-L1613](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1600-L1613), [`clicommand/agent_start.go` L1497](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1497), [`clicommand/cancel_signal.go` L9-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L9-L33)). A slow finish, or slow final chunk uploads, can therefore be cut off. A third SIGINT/SIGTERM exits with status 1 immediately, with no log flush and no `job.finish` ([`clicommand/agent_start.go` L1637-L1639](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1637-L1639)). **Server (inferred):** the server must cope with started jobs that are never finished ([Q-007-02](#open-questions)).

#### Exit status derivation

**Client:** `exit` starts as the zero value and is set in one of the following places. The deferred cleanup reads its final value ([`agent/run_job.go` L119-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L119-L139)).

| Situation | `exit_status` | `signal` | `signal_reason` | Source |
|-----------|---------------|----------|-----------------|--------|
| Job env could not be normalized (case-colliding names on Windows) | `-1` | — | `agent_refused` | [`agent/run_job.go` L150-L160](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L150-L160) |
| Step is signed but the agent has no verification key, with `verification-failure-behavior=block` | `-1` | — | `signature_rejected` | [`agent/run_job.go` L162-L175](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L175) |
| Signature missing or invalid, with `block` | `-1` | — | `signature_rejected` | [`agent/run_job.go` L177-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L177-L197) |
| Signature verification errored | `-1` | — | `signature_rejected` | [`agent/run_job.go` L199-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L199-L206) |
| Docker executor, per-job image, verification enabled with `block` | `-1` | — | `signature_rejected` | [`agent/run_job.go` L216-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L216-L225) |
| Repository, environment-variable or plugin allowlist refused, or plugins JSON invalid | `-1` | — | `agent_refused` | [`agent/run_job.go` L236-L281](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L236-L281) |
| `pre-bootstrap` hook rejected the job or timed out | `-1` | — | `agent_refused` | [`agent/run_job.go` L290-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L290-L312) |
| The bootstrap process could not be run | `-1` | — | `process_run_error` | [`agent/run_job.go` L470-L486](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L470-L486) |
| Docker executor, process could not be run, agent stopping or job cancelled | `-1` | — | `agent_stop` or `cancel` | [`agent/run_job.go` L485-L494](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L485-L494) |
| Bootstrap exited with exactly 125 (`ExitCodeSetupFailure`, which the bootstrap returns for setup failures other than hook exit codes) | `-1` | — | `process_run_error` | [`agent/run_job.go` L522-L531](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L522-L531), [`internal/job/executor.go` L145-L150](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L145-L150) |
| Bootstrap exited normally | its exit code | — | — | [`agent/run_job.go` L519-L520](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L519-L520) |
| Bootstrap killed by a signal (Unix) | `-1` | signal name | — | [`agent/run_job.go` L533-L535](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L533-L535) |
| Any of the last three while the agent is stopping | as above | as above | `agent_stop` | [`agent/run_job.go` L537-L541](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L537-L541) |
| Any of the last three after a cancellation | as above, but `0` becomes `1` | as above | `cancel` | [`agent/run_job.go` L543-L551](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L543-L551) |

Notes:

- The 125 mapping applies to any bootstrap exit status of 125. The bootstrap returns 125 for setup failures that are not hook exit codes; a failing hook during setup returns the hook's own code ([`internal/job/executor.go` L284-L296](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L284-L296)). **Open:** a hook or command that itself exits with 125 is probably passed through and then reported as `-1` / `process_run_error`, but this was not traced end to end ([Q-007-11](#open-questions)).
- Executor-dependent values. **Client:** with the Kubernetes executor, `WaitStatus` reports the first container's non-zero exit code, `-7` if a container was lost, `-10` if one never connected, or `137` for any other unfinished state ([`kubernetes/runner.go` L254-L280](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/kubernetes/runner.go#L254-L280), [`kubernetes/runner.go` L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/kubernetes/runner.go#L37)); it never reports a signal. With the Docker executor, the exit code is the container's, and a container killed on cancel reports its code (typically 137) with no `signal` ([`internal/dockerexec/execution.go` L109-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/dockerexec/execution.go#L109-L112), [`internal/dockerexec/execution.go` L488-L493](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/dockerexec/execution.go#L488-L493)). So `exit_status` can be `-7`, `-10` or `137` as well as `-1`, `0` and positive codes; the `agent_stop`, `cancel` and `0` → `1` rules above still apply.
- On Unix a signalled process has no exit code, and Go's `WaitStatus.ExitStatus()` returns -1, so a killed job reports `exit_status: "-1"` plus `signal`. The `0` → `1` rewrite exists because "On Windows, a signalled process exits 0 rather than non-zero" ([`agent/run_job.go` L547-L551](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L547-L551)).
- `agent_stop` takes precedence over `cancel`, and the stopping branch does not rewrite `0`, so `{"exit_status":"0","signal_reason":"agent_stop"}` is possible when the job exits cleanly during a forced stop.
- Every refusal happens after `job.start` succeeded and before the bootstrap starts. Refusals never trigger `job.state` polling, because the checker goroutine is launched after them ([`agent/run_job.go` L314-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L314-L318)).
- Integration tests check `exit_status` for exits 0 to 3 ([`agent/integration/job_runner_integration_test.go` L663-L707](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L663-L707)) and `{-1, agent_refused}` for a refusing pre-bootstrap hook ([`agent/integration/job_runner_integration_test.go` L519-L585](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L519-L585)); `TestRunJob_ExecutionErrorSignalReason` checks the Docker process-run cases ([`agent/run_job_test.go` L12-L41](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job_test.go#L12-L41)).

#### Signal reasons

**Client:** the constants at [`agent/run_job.go` L31-L66](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L31-L66), with the upstream comment: "If you must add a new signal reason, it must also be added to the Job::Event::SignalReason enum in the rails app", and a preference for future `not_run_reason` / `not_run_details` fields over new reasons, because customers match these values in retry rules.

| Value | Produced by the agent when |
|-------|----------------------------|
| `agent_refused` | The job env is invalid, an allowlist refuses the job, the plugins JSON is invalid, or the `pre-bootstrap` hook rejects it or times out |
| `agent_stop` | The agent is stopping ungracefully (`CancelReasonAgentStopping`) |
| `cancel` | The job was cancelled through `job.state` (`canceling`, `canceled`, `timing_out`, `timed_out`) or `job.state` returned 401 |
| `signature_rejected` | Signature verification failed or could not run, with `verification-failure-behavior=block` |
| `process_run_error` | The bootstrap could not be run, or exited with exactly 125 |
| `stack_error` | Never produced by this agent. The constant's comment says agent-stack-k8s uses it "to signal that the job was not run due to a stack error" |

Job timeouts are reported as `cancel`: the runner has no timeout-specific reason; `CancelReasonJobTimeout` only adds the marker file read by the bootstrap's hooks ([`agent/run_job.go` L786-L796](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L786-L796)). The upstream retry documentation agrees: <https://buildkite.com/docs/pipelines/configure/retry> lists `cancel` as also covering timeouts, and lists an `agent_incompatible` reason that this agent never sends. **Server (inferred):** the server accepts at least the five values the agent produces, plus an absent `signal_reason`. This rests on the upstream comment that a new reason "must also be added to the Job::Event::SignalReason enum in the rails app" ([`agent/run_job.go` L31-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L31-L33)); the client ignores the response body and does not depend on it. Whether `stack_error` arrives through this endpoint or is generated by the server from the stacks API is open ([Q-007-05](#open-questions)).

#### Other cancellation channels

**Client:** `JobRunner.Cancel` has exactly two kinds of caller ([`agent/run_job.go` L761](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L761)):

1. The `job.state` checker, described above.
2. `AgentWorker.StopUngracefully`, which cancels the running job with `CancelReasonAgentStopping` ([`agent/agent_worker.go` L453-L471](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L453-L471)). It runs on SIGQUIT, on the second SIGINT/SIGTERM, or on the first SIGINT/SIGTERM under the Kubernetes executor, where the graceful step is skipped ([`clicommand/agent_start.go` L1493-L1500](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1493-L1500), [`clicommand/agent_start.go` L1595-L1598](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1595-L1598)) ([`clicommand/agent_start.go` L1615-L1640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1615-L1640)), and when a heartbeat fails with an unrecoverable error ([`agent/agent_worker_heartbeat.go` L23-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L23-L29)).

There is no other path from the control plane to a running job. While a job runs, the action loop is busy inside `AcceptAndRunJob` and the polling ping loop waits for it ([`agent/agent_worker_action.go` L176-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L192)), so dispatch actions are not processed mid-job; dispatch is owned by [BK-AGENT-004](004-dispatch-polling.md) and [BK-AGENT-005](005-dispatch-streaming.md). `buildkite-agent stop --force` sends `agent.stop` with `force: true` to the server and does not signal the local agent ([`clicommand/agent_stop.go` L59-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop.go#L59-L72)); its help text says it will "Cancel any currently running job". **Server (inferred):** to make a forced stop, a step cancel or a build cancel ([BK-AGENT-011](011-build-metadata-annotations-steps.md)) take effect on a running job, the server has to move the job to `canceling` or `canceled` in `job.state`.

A graceful stop (first SIGINT/SIGTERM) does not cancel the running job; the agent waits for it to finish ([`agent/agent_worker.go` L426-L451](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L426-L451)). Running out of log space does not cancel the job either: the streamer closes the output buffer, which typically SIGPIPEs the process ([`agent/run_job.go` L712-L723](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L712-L723)); see [BK-AGENT-008](008-job-logs.md).

#### Cancel flow

**Client:** `Cancel` ([`agent/run_job.go` L751-L825](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L751-L825)):

1. Takes a mutex. Sets `agentStopping` if the reason is `CancelReasonAgentStopping` (and never clears it).
2. Returns at once if the job was already cancelled, so repeated `canceling` polls and a later forced stop do nothing more, except that a forced stop after a UI cancel still switches the reason to `agent_stop`.
3. For `CancelReasonJobTimeout`, writes `true` to the job timeout marker file, whose path the bootstrap receives as `BUILDKITE_AGENT_JOB_TIMEOUT_FILE`.
4. Sends the process an interrupt with the configured `--cancel-signal` (default `SIGTERM`) ([`clicommand/cancel_signal.go` L21-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L21-L26)).
5. Waits `--cancel-signal-timeout` (default 10 s) for the process to exit, then terminates it (SIGKILL, or closing the Kubernetes socket).

None of this sends anything to the server. The reasons have the log strings tested in `TestCancelReasonString` ([`agent/job_runner_test.go` L141-L160](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner_test.go#L141-L160)).

### job.promise_failure

| Field | Value |
|-------|-------|
| Method and path | `PUT /jobs/{id}/promise_failure` |
| Credential | `job-access-token`, read from `BUILDKITE_AGENT_ACCESS_TOKEN` in the job's environment |
| Client symbols | `api.(*Client).PromiseFailure` ([`api/jobs.go` L163-L176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L163-L176)), `api.(*Client).PromiseFailureWithRetry` ([`api/jobs.go` L178-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L178-L203)) |
| Call sites | `job.(*Executor).declarePromiseFailure`, behind the Local Job API ([`internal/job/api.go` L131-L152](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L131-L152)); `clicommand.declarePromiseFailureDirectly` ([`clicommand/job_promise_failure.go` L160-L178](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L160-L178)) |

**Trigger.** **Client:** only the `buildkite-agent job promise-failure <exit-status> [--reason ...]` command, run from the job's own script or hooks ([`clicommand/job_promise_failure.go` L59-L135](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L59-L135)). No agent or bootstrap code path declares a promised failure on its own. Buildkite's Test Engine Client is documented as one caller (<https://buildkite.com/docs/pipelines/configure/promise-job-failure>).

**Request.** `{"exit_status": <int>, "reason": "<string>"}`; `reason` is omitted when empty ([`api/jobs.go` L155-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L155-L161)). The tests pin the exact bytes, `{"exit_status":1}` and `{"exit_status":42,"reason":"detected failing tests"}` ([`api/jobs_test.go` L34-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs_test.go#L34-L57)). **Client:** the command rejects a non-integer or a value ≤ 0 before sending ([`clicommand/job_promise_failure.go` L75-L83](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L75-L83)), and so does the Local Job API ([`jobapi/promise_failure.go` L144-L151](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/promise_failure.go#L144-L151)). The job ID always comes from `BUILDKITE_JOB_ID`; there is no `--job` flag ([`clicommand/job_promise_failure.go` L85-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L85-L91)). Values of `reason` that match the job's redacted environment variables are redacted before sending ([`clicommand/job_promise_failure.go` L93-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L93-L101)).

**Response.** Success is 204 No Content with no body; the body is not read in any case ([`api/jobs.go` L163-L166](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L163-L166), [`api/jobs_test.go` L83-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs_test.go#L83-L87)).

**Status codes the client interprets.** **Client:** 409 is reported as "a different promised exit status has already been declared for this job" and 422 as "the job is no longer running" ([`clicommand/job_promise_failure.go` L145-L158](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L145-L158)). The API tests also model 404 as "feature disabled" ([`api/jobs_test.go` L58-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs_test.go#L58-L64)). A command comment says the API "requires a job token and rejects (403) any other job" ([`clicommand/job_promise_failure.go` L85-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L85-L87)). The other statuses are open ([Q-007-10](#open-questions)).

**Server (inferred), from the help text** ([`clicommand/job_promise_failure.go` L19-L48](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L19-L48)) **and the `api` doc comment** ([`api/jobs.go` L155-L157](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L155-L157)):

- The server rejects zero, non-integer and out-of-range values.
- Repeating the same exit status is idempotent; declaring a different one after a status is recorded is rejected (409).
- A promise is rejected once the job is no longer running (422).
- The promise sets a floor on the outcome: if the job later finishes with exit 0, the promised status is recorded instead; a hard-failure promise outranks a later soft-failure status.
- The job is not affected: it keeps running and sends `job.finish` as usual.

**Debouncing and retry.** Authoritative row: [BK-AGENT-014 retry matrix](014-error-handling-and-reliability.md#job-acquisition-and-execution), `PUT /jobs/{id}/promise_failure`. **Client:**

- `PromiseFailureWithRetry` makes up to 10 attempts with `roko.ExponentialSubsecond(2s)` ([`roko` `retrier.go` L83-L93](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L83-L93)) and no jitter (waits of about 2.0, 3.2, 5.2, 8.3, 13.4, 21.5, 34.6, 55.6 and 89.4 s, 233 s in total), retrying per `BreakOnNonRetryable` and returning the last HTTP status ([`api/jobs.go` L183-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L183-L203)).
- The command prefers the Local Job API (`POST /api/current-job/v0/promise-failure` on the job's Unix socket, [`jobapi/routes.go` L28-L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/routes.go#L28-L40)). Its coordinator lets only the first caller for a given exit status reach the server; concurrent and later callers get the shared result with `outcome: "debounced"` ([`jobapi/promise_failure.go` L45-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/promise_failure.go#L45-L131)). Successes and 4xx results other than 429 are cached for the life of the job; transient failures (5xx, 429, network) are evicted so a later call retries. The upstream call runs on `context.Background()` ([`jobapi/promise_failure.go` L81-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/promise_failure.go#L81-L107)), so a caller hanging up does not abort it, and nothing bounds it except the retrier's 10 attempts: about 233 s of sleep plus each request's own timeout ([BK-AGENT-001](001-transport-and-conventions.md)). Tests: `TestPromiseFailure*` in [`jobapi/server_test.go` L851-L1075](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/server_test.go#L851-L1075).
- When the Local Job API cannot be used or reached, the command calls the endpoint directly, with no debouncing ([`clicommand/job_promise_failure.go` L103-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L103-L121)). The comment relies on server idempotency: "the endpoint is idempotent for the same exit status, so a duplicate is safe". **Server (inferred):** repeating a promised failure with the same exit status is not treated as a conflict, as the comment relies on and the help text states. The direct fallback and a retry after a lost 204 both repeat it; if the server answered 409, the command would exit non-zero with a misleading message, but nothing else would break.

### job.errors.capture

| Field | Value |
|-------|-------|
| Method and path | `POST /jobs/{id}/errors` |
| Credential | `job-access-token` (agent side: the job runner's client; job side: `BUILDKITE_AGENT_ACCESS_TOKEN`) |
| Client symbol | `api.(*Client).CaptureJobError` ([`api/captured_errors.go` L17-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/captured_errors.go#L17-L25)) |
| Call sites | `agent.(*JobRunner).reportJobError` ([`agent/job_errors.go` L33-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L33-L55)); `job.(*Executor).reportCapturedError`, behind the Local Job API ([`internal/job/api.go` L114-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L114-L129)) |

**Request.** `{"code", "message", "timestamp", "idempotency_key"}` (see [Wire format](#captured-error-request)). `timestamp` is a Go `time.Time` (RFC 3339 with fractional seconds; trailing zeros dropped) and is always present. `idempotency_key` is `omitempty` but always set by both callers.

**Response.** Success is any 2xx; the test server answers 201 ([`api/captured_errors_test.go` L16-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/captured_errors_test.go#L16-L59)). The body is not read. The test's response body `{"uuid":"occurrence-id","message":"result"}` suggests the server returns an occurrence identifier, which the client ignores.

**Retry.** Authoritative rows: [BK-AGENT-014 retry matrix](014-error-handling-and-reliability.md#job-acquisition-and-execution), the two `POST /jobs/{id}/errors` rows. **Client:** a single attempt, never retried; the test checks one call for each of 201, 400, 401, 404, 409, 410, 413, 422, 429 and 503, even with `Retry-After` set ([`api/captured_errors_test.go` L16-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/captured_errors_test.go#L16-L59)). Delivery is best-effort and never changes the job's outcome ([`agent/job_errors.go` L16-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L16-L23)).

**Agent-side reports.** **Client:**

- Sent by the job runner when it refuses a job for signature or allowlist reasons or because of the `pre-bootstrap` hook, and when a Kubernetes container never connects or is lost ([`agent/run_job.go` L162-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L312), [`agent/run_job.go` L474-L516](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L474-L516)). The invalid-env refusal sends no report. Codes used: `buildkite.job_signature_rejected`, `buildkite.job_rejected`, `buildkite.kubernetes_container_not_connected`, `buildkite.kubernetes_container_lost`.
- Sent only if `BUILDKITE_CAPTURE_AGENT_ERRORS` is `true`, read from the job env unless the name is protected, else from the agent's environment ([`agent/job_errors.go` L57-L73](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L57-L73)).
- URL credentials and query strings in the message are masked; messages longer than 900 code points (`jobapi.MaxCapturedErrorDetail`) are cut and end with `…[truncated]` ([`agent/job_errors.go` L35-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L35-L42), [`jobapi/captured_errors.go` L20-L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/captured_errors.go#L20-L44)).
- `timestamp` is `time.Now()` in the agent's local time zone, so it may carry a non-UTC offset. `idempotency_key` is `crypto/rand.Text()`, a fresh 26-character base32 string per report.
- The request has a 2 s timeout and ignores the job's cancellation, so a report still goes out while the agent is stopping ([`agent/job_errors.go` L43-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L43-L45)).
- Test: `TestKubernetesStartTimeoutIsCaptured` ([`agent/job_errors_test.go` L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors_test.go#L31)).

**Job-side reports.** **Client:** the job reaches the endpoint only through the Local Job API's `POST /api/current-job/v0/errors` ([`jobapi/routes.go` L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/routes.go#L39)), served inside the bootstrap ([`internal/job/api.go` L38-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L38-L68)). Senders are `buildkite-agent job capture-error <code> --message <message>` (hidden, marked experimental; it refuses to fall back to a direct call without the Local Job API, [`clicommand/job_capture_error.go` L66-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_capture_error.go#L66-L107)), the bootstrap's own reports of failed hooks, commands, checkouts and so on when the job opted in ([`internal/job/job_errors.go` L21-L43](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L21-L43), [`internal/job/job_errors.go` L195-L210](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L195-L210)), and other agent subcommands run inside the job ([`clicommand/capture_agent_error.go` L15-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L15-L35)). Before forwarding, the Local Job API ([`jobapi/captured_errors.go` L46-L187](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/captured_errors.go#L46-L187)):

- caps the local request at 32 KiB and rejects unknown fields and trailing JSON;
- requires a non-blank `code` of at most 255 bytes without NUL, a non-blank `message` without NUL, and a timestamp year between 1 and 9999; rejects a caller-supplied `idempotency_key`;
- redacts registered secrets and anything that looks like a Buildkite token from `code` and `message`, and masks URL credentials and query strings in `message`; rejects the report if redaction makes the code invalid;
- shortens `message` to 1000 code points, ending with `…[truncated]`;
- converts `timestamp` to UTC, or sets it to the current UTC time if absent;
- assigns `idempotency_key = crypto/rand.Text()`.

Tests: [`jobapi/captured_errors_test.go` L254-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/captured_errors_test.go#L254-L300) (normalization and key assignment) and the other `TestCapturedError*` tests in that file. Also, after the server answers 422 or 404 to one job-side report, the bootstrap stops forwarding further reports for that job; other failures, including 429, do not stop it ([`internal/job/api.go` L41-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L41-L67)); `TestCapturedErrorRequestLimit` checks this with the statuses 201, 503, 429, 201, 422 (later reports not sent) and 404 (none sent after the first) ([`internal/job/api_test.go` L245-L309](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api_test.go#L245-L309)). `TestCapturedErrorAvailable` checks that the forwarded request goes to `POST /jobs/{id}/errors` with the job token, a timestamp and an idempotency key ([`internal/job/api_test.go` L185-L243](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api_test.go#L185-L243)), and `TestCapturedErrorRedactsJobSecrets` checks redaction of the job's secrets before forwarding ([`internal/job/api_test.go` L25-L106](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api_test.go#L25-L106)). Reports are not sent once the job is cancelled ([`internal/job/job_errors.go` L33-L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L33-L40)); an in-flight upstream request is cancelled with the job ([`internal/job/api_test.go` L108-L183](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api_test.go#L108-L183), [`internal/job/job_errors_test.go` L60-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors_test.go#L60-L85)).

**Server (inferred):** from the comment at [`internal/job/api.go` L60-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L60-L62), 422 means the job's or build's error quota is full and 404 means error capture is not available for the job, and neither changes during the job. The help text says the server also validates reports and shortens overlong messages ([`clicommand/job_capture_error.go` L50-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_capture_error.go#L50-L52)). Neither the agent nor the bootstrap ever resends a report with the same `idempotency_key`, so its server-side role is open ([Q-007-06](#open-questions)).

**Code naming.** **Client (convention, not enforced on the wire):** codes are `<subject>_<outcome>` in lowercase snake_case, preferring the outcomes `failed`, `timed_out`, `invalid`, `not_found`, `rejected` and `lost`; the `buildkite.` prefix is reserved for the agent, official plugins and Buildkite; codes are never renamed once released ([AGENTS.md L51-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/AGENTS.md#L51-L64), [`clicommand/job_capture_error.go` L22-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_capture_error.go#L22-L33)). The CLI warns about, but still sends, a customer code starting with `buildkite.` ([`clicommand/job_capture_error.go` L87-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_capture_error.go#L87-L91)). **Server (inferred):** the server accepts arbitrary codes; the set is open-ended. The 255-byte limit is validated by the client only on the job-side path ([`jobapi/captured_errors.go` L173-L176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/captured_errors.go#L173-L176)); the agent-side path does not check codes, and nothing on the client depends on how the server treats other codes.

**Agent-emitted codes.** **Client:** the `buildkite.*` codes this agent sends at the baseline, grouped by sender. Only the job runner calls the endpoint directly. Every other sender goes through the Local Job API, and only when the job has set `BUILDKITE_CAPTURE_AGENT_ERRORS=true` and the bootstrap has exported `BUILDKITE_AGENT_JOB_API_CAPTURE_ERROR=true` ([`internal/job/job_errors.go` L21-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L21-L26), [`clicommand/capture_agent_error.go` L19-L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L19-L24)). Bootstrap reports are also suppressed once the job is cancelled. `TestCaptureJobErrorOptIn` checks that both variables are needed ([`internal/job/job_errors_test.go` L28-L58](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors_test.go#L28-L58)).

| Code | Produced when | Source |
|------|---------------|--------|
| `buildkite.job_signature_rejected` | Job runner refuses a job on signature verification | [`agent/run_job.go` L162-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L225) |
| `buildkite.job_rejected` | Job runner refuses a job by allowlist, invalid plugins JSON or `pre-bootstrap` hook | [`agent/run_job.go` L236-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L236-L312) |
| `buildkite.kubernetes_container_not_connected` | Kubernetes container never connected (start timeout, or cancelled before connecting) | [`agent/run_job.go` L474-L509](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L474-L509) |
| `buildkite.kubernetes_container_lost` | Kubernetes container stopped communicating without an exit status | [`agent/run_job.go` L510-L515](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L510-L515) |
| `buildkite.hook_failed` | A hook failed or could not be run (bootstrap) | [`internal/job/job_errors.go` L45-L73](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L45-L73) |
| `buildkite.command_failed`, `buildkite.command_hook_failed`, `buildkite.command_not_configured`, `buildkite.command_eval_rejected`, `buildkite.command_start_failed` | The command phase failed, was refused or could not start (bootstrap) | [`internal/job/job_errors.go` L117-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L117-L161) |
| `buildkite.local_hook_rejected` | A repository hook was refused by agent configuration (bootstrap) | [`internal/job/executor.go` L1051](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1051) |
| `buildkite.secrets_fetch_failed` | Fetching secrets failed (bootstrap, and `buildkite-agent secret get`) | [`internal/job/executor.go` L1226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1226), [`clicommand/secret_get.go` L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/secret_get.go#L117) |
| `buildkite.secret_environment_variable_rejected` | A secret's environment-variable name was refused (bootstrap) | [`internal/job/executor.go` L1255](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1255) |
| `buildkite.checkout_phase_failed` and `buildkite.git_*` (`git_authentication_failed`, `git_bad_object`, `git_checkout_failed`, `git_checkout_lock_timed_out`, `git_checkout_timed_out`, `git_clean_failed`, `git_clone_failed`, `git_clone_timed_out`, `git_commit_not_found`, `git_commit_verification_failed`, `git_commit_verification_unavailable`, `git_fetch_base_branch_mode_invalid`, `git_fetch_failed`, `git_lfs_failed`, `git_lfs_preflight_failed`, `git_network_failed`, `git_ref_invalid`, `git_ref_not_a_tree`, `git_ref_not_found`, `git_repack_failed`, `git_sparse_checkout_mode_invalid`, `git_submodule_clean_failed`) | Checkout failures, classified from the Git error (bootstrap) | [`internal/job/git_errors.go` L218-L305](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/git_errors.go#L218-L305) |
| `buildkite.git_remote_mirror_timed_out` | The remote Git mirror timed out (bootstrap) | [`internal/job/checkout_remote_mirror.go` L322-L340](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_remote_mirror.go#L322-L340) |
| `buildkite.plugins_rejected`, `buildkite.plugin_definition_invalid`, `buildkite.plugin_definition_file_invalid`, `buildkite.plugin_checkout_failed`, `buildkite.plugin_requirement_not_found`, `buildkite.plugin_configuration_invalid`, `buildkite.vendored_plugin_invalid` | Plugin refusal, parsing, checkout or validation failures (bootstrap) | [`internal/job/plugin.go` L79-L306](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/plugin.go#L79-L306) |
| `buildkite.artifact_upload_failed` | `buildkite-agent artifact upload` failed | [`clicommand/artifact_upload.go` L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L189) |
| `buildkite.artifact_download_failed`, `buildkite.artifact_not_found` | `buildkite-agent artifact download` failed or found nothing | [`clicommand/artifact_download.go` L132-L134](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L132-L134) |
| `buildkite.cache_save_failed` | `buildkite-agent cache save` failed | [`clicommand/cache_save.go` L123-L126](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L123-L126) |
| `buildkite.cache_restore_failed` | `buildkite-agent cache restore` failed | [`clicommand/cache_restore.go` L162-L165](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L162-L165) |
| `buildkite.pipeline_upload_failed` | `buildkite-agent pipeline upload` failed | [`clicommand/pipeline_upload.go` L529](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L529) |
| `buildkite.oidc_token_request_failed` | `buildkite-agent oidc request-token` failed | [`clicommand/oidc_request_token.go` L188](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L188) |
| `buildkite.repository_credentials_failed` | The Git credential helper could not get repository credentials | [`clicommand/git_credentials_helper.go` L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L156) |

The list is derived from string literals at the baseline and is not a closed set.

### job.update

| Field | Value |
|-------|-------|
| Method and path | `PUT /jobs/{id}` |
| Credential | `job-access-token`, read from `BUILDKITE_AGENT_ACCESS_TOKEN` (`--agent-access-token`) |
| Client symbol | `api.(*Client).UpdateJob` ([`api/jobs.go` L205-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L205-L226)) |
| Call site | `buildkite-agent job update` ([`clicommand/job_update.go` L42-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L42-L101)), the only caller |

**Request.** A JSON object with exactly one string-valued member, `{"<attribute>": "<value>"}` ([`clicommand/job_update.go` L80](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L80)). **Client:** the attribute name is not validated, so any non-empty string is sent. The value is the second argument or, when absent, all of standard input, unmodified, so `echo 20 | buildkite-agent job update timeout` sends `"20\n"` ([`clicommand/job_update.go` L59-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L59-L67)). Values matching redacted environment variables are redacted ([`clicommand/job_update.go` L71-L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L71-L78)). `--job` defaults to `BUILDKITE_JOB_ID` but may name any job ([`clicommand/job_update.go` L47-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L47-L52)).

**Attributes.** The only attribute the agent documents is `timeout` ([`clicommand/job_update.go` L17-L30](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L17-L30)). Upstream documentation says the value is in minutes, relative to the job's start time, and needs agent 3.118.0 or later (<https://buildkite.com/docs/pipelines/configure/build-timeouts>). The help text says only command jobs can be updated, and only before they finish. **Server (inferred):** the server validates the attribute name and value and rejects others with a non-retryable 4xx. The full attribute set and value grammar are open ([Q-007-07](#open-questions)).

**Response.** A JSON object `{"id": "<job id>"}` ([`api/jobs.go` L205-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L205-L208)); the command decodes it but uses nothing from it. **Server (required):** a 2xx response MUST have a JSON body, since an undecodable body is an error and is retried ([`api/retryable.go` L41-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L41-L57)).

**Retry.** Authoritative row: [BK-AGENT-014 retry matrix](014-error-handling-and-reliability.md#job-acquisition-and-execution), `PUT /jobs/{id}` (job update). **Client:** 10 attempts, `roko.ExponentialSubsecond(2s)` ([`roko` `retrier.go` L83-L93](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L83-L93)), no jitter, the same schedule as `job.promise_failure`, using `BreakOnNonRetryable` ([`clicommand/job_update.go` L82-L97](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L82-L97)). The command exits non-zero on final failure. The end-to-end test `TestJobUpdateTimeout` (build tag `e2e`, run against a live Buildkite organization) lowers a job's timeout to 1 minute with `job update timeout` and expects the build to fail ([`internal/e2e/job_update_timeout_test.go` L9-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/job_update_timeout_test.go#L9-L23)).

**Server (inferred):** changing `timeout` changes when the server moves the job to `timing_out`, which the agent observes through `job.state`.

## Wire format

### Start request

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `started_at` | string | Always (`omitempty`, but always set) | UTC, Go `time.RFC3339Nano`: up to 9 fractional digits, trailing zeros dropped, fraction absent if zero |

```json
{"started_at":"2026-09-09T10:30:00.123456789Z"}
```

### Job state response

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `state` | string | Optional; missing is treated as no action | Acted on only for `canceling`, `canceled`, `timing_out`, `timed_out` |

Other members are ignored.

```json
{"state":"canceling"}
```

### Finish request

Struct `api.JobFinishRequest` ([`api/jobs.go` L57-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L57-L64)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `exit_status` | string (decimal integer) | Always in practice (`omitempty`, but `"0"` is non-empty) | `"-1"` when the command did not run or was killed by a signal (exec executor); `-7`, `-10` and `137` are also possible (Kubernetes and Docker executors) |
| `signal` | string | Omitted when empty | Unix signal name such as `SIGKILL`; never sent by the Kubernetes or Docker executors |
| `signal_reason` | string | Omitted when empty | See [Signal reasons](#signal-reasons) |
| `finished_at` | string | Always | UTC, `time.RFC3339Nano` |
| `chunks_failed_count` | integer | Always, including `0` | Value field without `omitempty` |
| `ignore_agent_in_dispatches` | boolean | Only `true`, only with `--disconnect-after-job` | Pointer with `omitempty`: never sent as `false` |

```json
{"exit_status":"0","finished_at":"2026-09-09T10:35:12.5Z","chunks_failed_count":0}
```

```json
{"exit_status":"1","signal_reason":"cancel","finished_at":"2026-09-09T10:35:12.5Z","chunks_failed_count":0}
```

```json
{"exit_status":"-1","signal":"SIGKILL","signal_reason":"cancel","finished_at":"2026-09-09T10:35:12.5Z","chunks_failed_count":2,"ignore_agent_in_dispatches":true}
```

```json
{"exit_status":"-1","signal_reason":"agent_refused","finished_at":"2026-09-09T10:30:01Z","chunks_failed_count":0}
```

### Promise failure request

Struct `api.JobPromiseFailureRequest` ([`api/jobs.go` L155-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L155-L161)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `exit_status` | integer | Always | Positive (client-validated) |
| `reason` | string | Omitted when empty | Redacted against the job's secret variables |

```json
{"exit_status":42,"reason":"detected failing tests"}
```

### Captured error request

Struct `api.JobCapturedError` ([`api/captured_errors.go` L9-L15](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/captured_errors.go#L9-L15)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `code` | string | Always | Non-blank, ≤ 255 bytes, no NUL (validated on the job-side path only) |
| `message` | string | Always | Non-blank, no NUL; ≤ 1000 code points job side, ≤ 900 agent side, with a `…[truncated]` suffix when cut |
| `timestamp` | string (RFC 3339) | Always | UTC job side; local offset agent side |
| `idempotency_key` | string | Always in practice (`omitempty`) | `crypto/rand.Text()`, 26 base32 characters, new per report |

```json
{"code":"image_pull_failed","message":"Failed to pull image","timestamp":"2026-09-09T10:30:00.123456Z","idempotency_key":"example-idempotency-key"}
```

### Job update request and response

```json
{"timeout":"20"}
```

```json
{"id":"0190abcd-0000-0000-0000-000000000000"}
```

## Configuration and gates

| Setting | Effect on this protocol | Source |
|---------|-------------------------|--------|
| Register `job_status_interval` | Interval of `job.state` polling; must be positive | [`agent/agent_worker.go` L577](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L577) |
| Job payload `token` | Switches every job-lifecycle call to the job token | [`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197) |
| Job payload `chunks_max_size_bytes` | Zero abandons the job after `job.start` | [`agent/log_streamer.go` L86-L89](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L86-L89) |
| `--disconnect-after-job` | Sends `ignore_agent_in_dispatches: true` on finish | [`agent/agent_worker_action.go` L230-L235](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L230-L235) |
| `--acquire-job` | No `ignore_agent_in_dispatches`; non-zero exit becomes the process exit | [`agent/agent_worker.go` L523-L545](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L523-L545) |
| `--verification-jwks-file`, `--verification-failure-behavior` | `signature_rejected` refusals | [`agent/run_job.go` L162-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L225) |
| `--allowed-repositories`, `--allowed-environment-variables`, `--allowed-plugins` | `agent_refused` refusals | [`agent/run_job.go` L338-L364](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L338-L364) |
| `pre-bootstrap` hook | `agent_refused` refusals | [`agent/run_job.go` L290-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L290-L312) |
| `--cancel-signal`, `--cancel-signal-timeout`, `--cancel-cleanup-timeout` | Cancellation signal, grace period, and forced-stop exit deadline | [`clicommand/cancel_signal.go` L9-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L9-L33) |
| Experiment `post-bootstrap-hook`, `--post-bootstrap-timeout` | Delays `job.finish` and its `finished_at` until after the hook, by at most the timeout (default 1 s); never on refusal paths | [`agent/run_job.go` L319-L321](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L319-L321) |
| `BUILDKITE_CAPTURE_AGENT_ERRORS=true` | Enables agent-side and automatic bootstrap `job.errors.capture` | [`agent/job_errors.go` L57-L73](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L57-L73) |
| `BUILDKITE_AGENT_JOB_API_CAPTURE_ERROR=true` (set by the bootstrap when its Local Job API can capture errors) | Also required for automatic bootstrap and CLI-subcommand reports | [`internal/job/api.go` L104](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L104), [`internal/job/job_errors.go` L21-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/job_errors.go#L21-L26), [`clicommand/capture_agent_error.go` L19-L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L19-L24) |
| `--no-job-api` / no Unix sockets | `job capture-error` cannot send; `job promise-failure` goes direct | [`clicommand/job_promise_failure.go` L103-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L103-L112) |

**Removed surface.** `POST /jobs/{id}/header_times`, which streamed log section header times during a job, was removed in v4.0.0 (upstream commit `2c220e8c4`, "Remove header times") and is not sent at the baseline; see [BK-AGENT-015](015-compatibility-and-capabilities.md).

## Open questions

- **Q-007-01:** What should a server answer to `job.start` for a job it no longer wants run (cancelled between accept and start), and how does it reclaim a job that was accepted but never started? The agent abandons the job on any non-retryable rejection, and when `NewJobRunner` fails before `job.start`, and sends nothing more.
- **Q-007-02:** How does the server close out jobs that were started but never finished: retries exhausted, the process force-exiting after the cancel grace period, the zero `chunks_max_size_bytes` path, a third interrupt signal, or a crash? (Jobs abandoned before start are Q-007-01.) The client provides no further signal; the docs' retry rule `exit_status: -1 # Agent was lost` suggests the server marks such jobs `-1`.
- **Q-007-03:** What is the full set of `state` values `GET /jobs/{id}` can return, and are other fields expected in the response? The agent acts on four strings only.
- **Q-007-04:** Is `job.finish` idempotent? A retry after a lost 2xx re-sends the same body; the client comment suggests the server answers 422 once the job is finished, and the agent accepts that as final.
- **Q-007-05:** Does `stack_error` ever arrive at `PUT /jobs/{id}/finish` (from agent-stack-k8s through `core.JobController`), or is it generated by the server from the stacks API's finish endpoint, as the upstream stacks documentation implies? agent-stack-k8s was not available for tracing.
- **Q-007-06:** What does the server do with `idempotency_key` on captured errors, given the agent never resends a report? What are the quota limits behind 422, and is 201 the only success status?
- **Q-007-07:** Which attributes besides `timeout` does `PUT /jobs/{id}` accept, what value grammar applies (the CLI sends stdin input with its trailing newline), and which statuses signal an unknown attribute or a finished job?
- **Q-007-08:** Must the server honour `ignore_agent_in_dispatches: true` by never dispatching to the agent again, and does it interact with the agent's subsequent disconnect ([BK-AGENT-003](003-agent-lifecycle.md))?
- **Q-007-09:** Does the server use the client-supplied `started_at` and `finished_at`, or its own receive times? The agent's clock is not synchronised with the server's, and agent-side captured-error timestamps can carry a local offset.
- **Q-007-10:** Which status does `PUT /jobs/{id}/promise_failure` return for a job that does not belong to the token (the client comment says 403), for an out-of-range exit status, and for organizations without the feature (the test models 404)?
- **Q-007-11:** Does a hook or command exit status of exactly 125 reach the agent unchanged, and so get reported as `exit_status: "-1"` with `signal_reason: process_run_error`? The agent cannot tell it apart from the bootstrap's setup-failure code.
