---
id: BK-AGENT-014
title: Error Handling and Reliability
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - go.mod
    - api/retryable.go
    - api/retryable_test.go
    - api/undecodable_response_test.go
    - api/client.go
    - api/cache.go
    - api/chunks.go
    - api/jobs.go
    - api/pings.go
    - api/heartbeats.go
    - api/pings_streaming.go
    - api/pipelines.go
    - api/repository_access_token.go
    - internal/agenthttp/client.go
    - core/client.go
    - core/client_test.go
    - agent/agent_worker.go
    - agent/agent_worker_action.go
    - agent/agent_worker_heartbeat.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_test.go
    - agent/agent_pool.go
    - agent/job_runner.go
    - agent/run_job.go
    - agent/log_streamer.go
    - agent/job_errors.go
    - agent/pipeline_uploader.go
    - internal/artifact/batch_creator.go
    - internal/artifact/uploader.go
    - internal/artifact/searcher.go
    - internal/cache/save.go
    - internal/cache/restore.go
    - internal/secrets/secret.go
    - internal/job/api.go
    - internal/job/executor.go
    - jobapi/captured_errors.go
    - clicommand/agent_start.go
    - clicommand/global.go
    - clicommand/errors.go
    - clicommand/annotate.go
    - clicommand/annotation_remove.go
    - clicommand/agent_pause.go
    - clicommand/agent_resume.go
    - clicommand/agent_stop.go
    - clicommand/build_cancel.go
    - clicommand/meta_data_set.go
    - clicommand/meta_data_set_batch.go
    - clicommand/meta_data_get.go
    - clicommand/meta_data_exists.go
    - clicommand/meta_data_keys.go
    - clicommand/step_get.go
    - clicommand/step_update.go
    - clicommand/step_cancel.go
    - clicommand/job_update.go
    - clicommand/oidc_request_token.go
    - clicommand/pipeline_upload.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
    - github.com/buildkite/roko@v1.4.0/retrier_test.go
    - connectrpc.com/connect@v1.21.1/protocol.go
    - github.com/urfave/cli/v3@v3.14.0/errors.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-004
  - BK-AGENT-005
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-008
  - BK-AGENT-009
  - BK-AGENT-010
  - BK-AGENT-011
  - BK-AGENT-012
  - BK-AGENT-013
  - BK-AGENT-015
  - BK-AGENT-016
status: reviewed
---

# BK-AGENT-014: Error Handling and Reliability

## Summary

This is the cross-cutting reference for how the agent reacts when a control-plane call fails: how it classifies an error, how many times and how quickly it retries, which deadlines bound the attempt, what a retry replays on the wire, and what state the agent and the server are left in when retries run out. It owns no operations. Each operation's own specification states its retry behaviour briefly and links here; the [retry matrix](#retry-matrix) is the authoritative table.

Retry behaviour is unconditional: it is built into every caller and no flag or experiment changes it. It is not uniform, however. There is no central retry policy in the `api` package. Each call site constructs its own retrier from the [roko](#retry-library-semantics) library and chooses its own classifier, so two calls to the same endpoint from different commands can behave differently. A compatible server therefore has to satisfy the strictest call site for every endpoint.

**Client:** every `api.Client` request goes through `doRequest` (JSON) or `cacheDo` (cache API), on an `http.Client` with a 60-second whole-request timeout ([`internal/agenthttp/client.go` L12-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L12-L22)). Retries happen above that layer, with one exception the agent does not count. JSON request bodies are `bytes.Buffer`s, which give the request a `GetBody` ([`api/client.go` L262-L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L262-L270)). Go's HTTP/2 transport therefore replays a request of any method, POST and PUT included, when it fails before response headers with a connection GOAWAY, an unusable connection, or a `REFUSED_STREAM` reset ([Go 1.27.3 `net/http/internal/http2/transport.go` L506-L545](https://github.com/golang/go/blob/go1.27.3/src/net/http/internal/http2/transport.go#L506-L545)). The HTTP/1.1 transport retries a dead reused connection only for idempotent requests. These replays sit below roko and are not reflected in attempt counts or `X-Buildkite-Backoff-Sequence`.

## Retry library semantics

The agent pins `github.com/buildkite/roko v1.4.0` ([`go.mod` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L29)). All statements in this section are **Client** facts established from [`retrier.go`](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go) and [`retrier_test.go`](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go) at that tag.

### The loop

`DoWithContext` ([`retrier.go` L277-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L300)) runs this cycle:

1. Compute `nextInterval` from the strategy, using `attemptCount` (the number of attempts that have already failed; 0 before the first attempt).
2. Call the callback. If it returns `nil`, return `nil` immediately. A `Break()` called during a successful attempt has no effect.
3. Increment `attemptCount`.
4. If `Break()` was called during this attempt, or `attemptCount >= maxAttempts` (and not `TryForever`), return the callback's error.
5. Sleep for `nextInterval`, or return `ctx.Err()` if the context ends first.

Consequences that matter on the wire:

- **`WithMaxAttempts(n)` counts the first attempt.** `n` is the total number of requests, with at most `n − 1` sleeps between them ([`retrier_test.go` L99-L115](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L99-L115) asserts 3 calls for `WithMaxAttempts(3)`; [L40-L60](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L40-L60) asserts four sleeps for five attempts).
- **`Break()` stops after the current attempt**, returning that attempt's error ([L213-L216](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L213-L216), [L226-L236](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L226-L236)).
- **`TryForever()`** removes the attempt limit; only `Break()` or the context ends the loop ([L150-L154](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L150-L154)).
- **Context cancellation is observed only while sleeping.** If the context ends during a sleep, the loop returns `ctx.Err()` (`context.DeadlineExceeded` or `context.Canceled`), not the last request error ([L347-L357](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L347-L357); [`retrier_test.go` L62-L75](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L62-L75)). A request that is in flight when the context ends fails with its own context error, after which the next sleep returns immediately with `ctx.Err()`. This changes which error a caller sees and therefore which exit code results (see [Process exit codes](#process-exit-codes)).
- **`SetNextInterval(d)`** called inside the callback replaces the interval computed in step 1 for the next sleep only ([L218-L221](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L218-L221)). Because the strategy runs before the callback, an override replaces the jittered value entirely; it does not add jitter. `NextInterval()` read inside the callback returns the precomputed, jittered value, which is how registration adds its own backoff on top of `Retry-After`.
- A negative interval (from negative jitter or an override) makes the timer fire immediately: no wait ([`retrier_test.go` L213-L227](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L213-L227)).
- `AttemptCount()` returns `attemptCount`, so inside the callback it is 0 on the first attempt, 1 on the second, and so on. The agent sends this value as `X-Buildkite-Backoff-Sequence`.

### Strategies

| Strategy | Interval before attempt _k_+1 (after _k_ failures) | Source |
|----------|------------------------------------------------------|--------|
| `Constant(d)` | `d + jitter` | [L43-L51](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L43-L51) |
| `Exponential(base, adj)` | `adj + (⌊base/1s⌋)^k seconds + jitter`; base truncated to whole seconds, must be ≥ 1 s | [L55-L67](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L55-L67) |
| `ExponentialSubsecond(initial)` | `⌊initial_ms^(k/16 + 1)⌋ ms + jitter` | [L83-L93](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L83-L93) |
| Custom (`registration`) | see [Register](#retry-matrix) row | [`core/client.go` L267-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L267-L274) |

`Exponential(2s, 0)` therefore waits 1, 2, 4, 8, 16, 32 s: the first wait is 2⁰ = 1 s, not 2 s ([`retrier_test.go` L229-L251](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L229-L251)).

### Jitter

- `WithJitter()` adds a uniform random value in [0, 1 s) to every interval ([L122-L127](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L122-L127), [L198-L205](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L198-L205)).
- `WithJitterRange(min, max)` adds a uniform value in [min, max); `min` may be negative ([L134-L146](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L134-L146)). The doc comment says a negative total is clamped to zero; the code does not clamp, but a negative timer fires immediately, so the effect is the same.
- Without either option there is no jitter at all: the schedule is deterministic.

### Computed schedules

All sleeps below are between attempts, exclude request time, and exclude jitter unless the range is shown. Values are the truncated milliseconds the code computes; the 2 s subsecond row matches [`retrier_test.go` L356-L380](https://github.com/buildkite/roko/blob/v1.4.0/retrier_test.go#L356-L380).

| Policy | Sleeps | Total sleep |
|--------|--------|-------------|
| `Exponential(2s)`, 7 attempts | 1, 2, 4, 8, 16, 32 s | 63 s |
| `Exponential(2s)`, 7 attempts, jitter [−1 s, 5 s) | [0,6), [1,7), [3,9), [7,13), [15,21), [31,37) s | 57–93 s |
| `Exponential(2s)`, 5 attempts | 1, 2, 4, 8 s | 15 s |
| `Exponential(2s)`, 3 attempts, jitter [−1 s, 5 s) | [0,6), [1,7) s | 1–13 s |
| `ExponentialSubsecond(2s)`, 10 attempts | 2.000, 3.216, 5.172, 8.317, 13.374, 21.508, 34.587, 55.619, 89.442 s | 233.2 s |
| `ExponentialSubsecond(2s)`, 12 attempts | the 10-attempt row, then 143.833, 231.298 s | 608.4 s |
| `ExponentialSubsecond(500ms)`, 5 attempts | 0.500, 0.737, 1.087, 1.603 s | 3.9 s |
| `ExponentialSubsecond(500ms)`, 10 attempts | the 5-attempt row, then 2.364, 3.486, 5.141, 7.581, 11.180 s | 33.7 s |
| `Constant(5s)`, 10 attempts | 9 × 5 s | 45 s |
| `Constant(5s)`, 30 attempts | 29 × 5 s | 145 s |
| `Constant(5s)`, 60 attempts | 59 × 5 s | 295 s |
| `Constant(5s)`, 3 attempts | 2 × 5 s | 10 s |
| `Constant(1s)`, 5 attempts, `WithJitter` | 4 × [1, 2) s | 4–8 s |
| `Constant(1s)`, 4 attempts | 3 × 1 s | 3 s |
| Registration, 5 min deadline | [1,2), [2,4), [4,8), [8,16), then [15,30) s repeating | until the deadline |

The worst-case wall time of a policy is roughly `attempts × per-attempt timeout + total sleep`, because each attempt can run for the full 60-second client timeout (see [Timeouts](#timeouts)).

## Error classification

### Errors the API client produces

**Client:** `doRequest` ([`api/client.go` L348-L387](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L387)) yields one of these, and returns the `*api.Response` alongside the error whenever an HTTP response was received:

| Error | When | `resp` |
|-------|------|--------|
| Transport error (`*url.Error`, `net.Error`, …) | No HTTP response: DNS, connect, TLS, reset, timeout, context deadline | `nil` |
| `*api.ErrorResponse` | Any status outside 200–299 ([L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523)) | non-nil |
| `*api.UndecodableResponseError` | 2xx status but the body failed to decode into the expected type ([L377-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L377-L382), [L416-L469](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L416-L469)) | non-nil, 2xx |
| Request-construction error (for example `json.MarshalerError`) | Before any I/O | `nil` |

An `UndecodableResponseError` can only arise for operations that decode a body. Operations that pass no destination (start, finish, chunk upload, annotate, meta-data set, pipeline upload, and others) never decode a 2xx body, so any 2xx body is accepted. Non-2xx responses are never decoded as the success type, which matters for [ping](#ping-and-non-2xx-actions).

**Client:** the cache API uses a separate `cacheDo` ([`api/cache.go` L399-L435](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L399-L435)). It returns an error only for transport failures, any status ≥ 500, a non-JSON content type, or a body that fails to decode; it never returns `UndecodableResponseError`. Each cache method then turns unexpected statuses below 500 into plain errors. A malformed 2xx cache body is therefore classified as non-retryable, unlike every other endpoint (see [BK-AGENT-013](013-cache.md)).

### Generic classifiers

**Client:** `api/retryable.go` defines three functions ([`api/retryable.go` L15-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L15-L120)):

- `IsRetryableStatus(resp)` is true for 429 and for every status ≥ 500. All other statuses, including 408, 423, and 2xx, are false.
- `IsRetryableError(err)` is true when any of these holds, checked in order:
  1. `err` is or wraps `*UndecodableResponseError`.
  2. `err` is or wraps a `net.Error` whose `Timeout()` is true (the 60-second client timeout, dial and TLS timeouts, and context deadlines all qualify).
  3. `err` is or wraps a `*url.Error` whose text contains `use of closed network connection`.
  4. The error text contains `request canceled while waiting for connection`.
  5. The error text ends with one of: the `Error()` text of `syscall.ECONNREFUSED`, `syscall.ECONNRESET` and `syscall.ETIMEDOUT`, then `no such host`, `remote error: handshake failure`, `unexpected EOF`, `EOF`, `http2: client connection lost`. The three errno strings come from Go's `syscall` tables for the build target, so they vary by platform. `ETIMEDOUT` reads `connection timed out` on Linux and Windows but `operation timed out` on macOS. `ECONNREFUSED` (`connection refused`) and `ECONNRESET` (`connection reset by peer`) have the same text on all three. These strings were checked in the Go 1.27.3 `syscall` tables (`zerrors_linux_amd64.go`, `zerrors_darwin_arm64.go`, `zerrors_windows.go`).
- `BreakOnNonRetryable(r, resp, err)` does nothing when `err` is nil. Otherwise it treats an undecodable response as retryable whatever its status; it breaks when a response was received with a status that `IsRetryableStatus` rejects; and it breaks when no response was received and `IsRetryableError` rejects the error. It returns whether it broke.

Tests: [`api/retryable_test.go` L14-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable_test.go#L14-L101) (HTTP/2 connection loss retryable, 403 and 422 break); [`api/undecodable_response_test.go` L200-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L200-L225) (an undecodable 200 does not break).

Two properties of the suffix check are worth knowing. It is a text match on the whole error chain, so an `ErrorResponse` whose server `message` happens to end in `EOF` or `connection refused` is classified as retryable by callers that consult `IsRetryableError` on HTTP errors (start, accept, heartbeat, ping, secrets). And a transport error that matches nothing, such as an X.509 verification failure, is non-retryable for `BreakOnNonRetryable` callers but is retried by callers that do not classify transport errors at all (acquire and heartbeat when no response arrived, connect, disconnect, and chunks, which break only on a 4xx response).

```mermaid
flowchart TD
    A["API call returns err"] --> B{"err == nil?"}
    B -- yes --> OK["Success: stop"]
    B -- no --> C{"Undecodable 2xx body?"}
    C -- yes --> R["Retry"]
    C -- no --> D{"HTTP response received?"}
    D -- yes --> E{"Status 429 or >= 500?"}
    E -- yes --> R
    E -- no --> X["Break: give up after this attempt"]
    D -- no --> F{"Timeout, closed conn, conn refused/reset, ETIMEDOUT, no such host, handshake failure, EOF, unexpected EOF, http2 conn lost?"}
    F -- yes --> R
    F -- no --> X
    R --> G{"Attempts left and context alive?"}
    G -- yes --> H["Sleep: strategy interval, or Retry-After override"] --> A
    G -- no --> Z["Return last error, or ctx error if the deadline hit during the sleep"]
```

The flowchart is `BreakOnNonRetryable`. The [retry matrix](#retry-matrix) records every call site that deviates from it.

### Classifier families in use

| Family | Rule | Call sites |
|--------|------|-----------|
| **G** — generic | `BreakOnNonRetryable` exactly | register, finish, promise failure, annotate, annotation remove, agent stop/pause/resume (CLI), build cancel, meta-data set/get/exists/keys, step export/update/cancel, job update, OIDC, cache (all seven) |
| **S** — status or error | retry if `resp` has a retryable status, else retry if `IsRetryableError(err)`, else break | start, secrets |
| **N** — network only | retry only if `IsRetryableError(err)`; every HTTP error status breaks, including 429 and 5xx | accept |
| **H** — fatal 4xx | break and mark unrecoverable only when `resp != nil && !IsRetryableStatus(resp) && !IsRetryableError(err)`; retry everything else, including non-retryable transport errors | heartbeat; ping uses the same test without a retrier |
| **A** — acquire | 423, 429, ≥ 500: retry with `Retry-After`; 422: break as rejected; other 4xx: break; no response or 2xx undecodable: retry | acquire |
| **C4** — any 4xx | break on any 4xx, including 429; retry everything else | chunk upload |
| **4xx−429** | break on 4xx except 429; retry everything else | artifact batch create |
| **401/404** | break only on 401 or 404; retry everything else, including 400, 403, 422 | meta-data set-batch |
| **RC** — repository credentials | with a response: break unless the status is retryable (an undecodable 2xx also breaks); without a response: always retry | repository credentials |
| **All** — none | retry every error | connect, disconnect, artifact state update, artifact search |
| **PS** — pipeline status | break on 422 or on state `rejected`, `failed`, or unknown; retry every other error and states `pending`/`processing` | pipeline upload status |

### Unrecoverable errors in the worker

**Client:** the agent worker wraps a terminal heartbeat or ping failure in `errUnrecoverable` ([`agent/agent_worker.go` L167-L205](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L167-L205)). `isUnrecoverable(err)` is true when `err` wraps `errUnrecoverable`, or when `connect.CodeOf(err)` is `Unauthenticated`, `PermissionDenied`, or `Unimplemented`.

For the streaming RPC the relevant codes come from ConnectRPC's gRPC HTTP-status mapping ([`connectrpc.com/connect` v1.21.1 `protocol.go` L401-L424](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol.go#L401-L424)), so a non-gRPC HTTP response to the stream maps as follows:

| HTTP status on the stream | Connect code | Agent treats as |
|---------------------------|--------------|-----------------|
| 401 | `Unauthenticated` | unrecoverable |
| 403 | `PermissionDenied` | unrecoverable |
| 404 | `Unimplemented` | unrecoverable |
| 429, 502, 503, 504 | `Unavailable` | recoverable |
| 400 | `Internal` | recoverable |
| anything else | `Unknown` | recoverable |

A gRPC status sent by the server (in trailers) is used as-is. `CodeInternal` is deliberately absent from the unrecoverable set: the comment at [L187-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L187-L190) explains that transient HTTP/2 failures, such as `RST_STREAM INTERNAL_ERROR` from a load balancer, surface as `CodeInternal`, so treating it as fatal would stop healthy agents. `DeadlineExceeded` during an established stream is treated as a routine reconnect, not as a failure ([`agent/agent_worker_streaming.go` L237-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L237-L242)).

## Retry matrix

One row per call site of each `api.Client` method, plus the periodic loops. "Attempts" counts total requests. "Per-attempt" is the effective bound on one request: the 60 s client timeout unless a shorter context applies. "Overall" is a context deadline across all attempts. Classifier codes refer to the [families table](#classifier-families-in-use). "RA" is `Retry-After` handling, detailed in [Retry-After](#retry-after).

### Agent lifecycle and dispatch

| Operation | Caller | Attempts | Strategy, sleeps | Jitter | Per-attempt / overall | Retried | Breaks | RA | On exhaustion |
|-----------|--------|----------|------------------|--------|------------------------|---------|--------|----|---------------|
| `POST /register` ([BK-AGENT-003](003-agent-lifecycle.md)) | `core.Client.Register` ← `agent start` per spawn, `core.Controller` ([`core/client.go` L249-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L249-L329)) | unlimited | registration: `limit = min(2s << min(k,4), 30s)`, sleep uniform in [limit/2, limit) | built in | 60 s / 5 min | G | G; 422 with message `Job is not eligible for job acquisition registration` additionally maps to `ErrJobAcquisitionRejected` | integer seconds or HTTP-date, **added** to backoff | `agent start` fails; exit 27 if rejected, else 1 |
| `POST /connect` | `core.Client.Connect` ← `runWorker`, `core.Controller` ([L165-L179](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L165-L179)) | 10 | Constant 5 s (45 s) | none | 60 s / none | All, including 401 | never | none | worker returns the error; no disconnect is sent |
| `POST /disconnect` | `core.Client.Disconnect` ← `runWorker` defer, `core.Controller.Close` ([L184-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L184-L208)) | 4 | Constant 1 s (3 s) | none | 60 s / none | All | never | none | warning logged; the server may still show the agent online |
| `POST /heartbeat` | `AgentWorker.Heartbeat` ← heartbeat loop ([`agent/agent_worker.go` L480-L517](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L480-L517)) | 10 | Constant 5 s (45 s) | none | 60 s / none | H | H → `errUnrecoverable` | none | transient: logged, next tick; unrecoverable: [forced stop](#heartbeat-unrecoverable) |
| `GET /ping` ([BK-AGENT-004](004-dispatch-polling.md)) | `AgentWorker.Ping` ← ping loop ([`agent/agent_worker_ping.go` L204-L244](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L204-L244)) | 1 per tick | next tick of `ping_interval` plus uniform jitter in [0, interval) | per tick | 60 s / none | H (no retrier) | H → `errUnrecoverable` | none | transient: next tick; unrecoverable: [ping loop exits](#ping-unrecoverable) |
| `GET /ping` to new endpoint | endpoint-switch probe ([L251-L266](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L266)) | 1 | — | — | 60 s | none | any error | none | switch ignored, old endpoint kept |
| `StreamPings` RPC ([BK-AGENT-005](005-dispatch-streaming.md)) | streaming loop ([`agent/agent_worker_streaming.go` L66-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L66-L121)) | unlimited | window `1s << min(k,6)` (1…64 s); start at a uniform point in the window, next start no earlier than window end | built in | setup to first message: 60 s; stream: none | every non-unrecoverable code | `Unauthenticated`, `PermissionDenied`, `Unimplemented` | none | [stream fallback](#stream-fallback) |
| `POST /stop` (graceful) | `reportGracefulStopToAPI` ([`agent/agent_worker.go` L411-L424](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L411-L424)) | 1 | — | — | 5 s | none | — | none | warning; disconnect proceeds |
| `POST /stop` | `agent stop` CLI ([`clicommand/agent_stop.go` L62-L80](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop.go#L62-L80)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |
| `POST /pause` | `agent pause` CLI ([`clicommand/agent_pause.go` L69-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_pause.go#L69-L90)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |
| `POST /resume` | `agent resume` CLI ([`clicommand/agent_resume.go` L52-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_resume.go#L52-L70)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |
| `GET /token` | `GetTokenIdentity` | — | — | — | — | — | — | — | no call site in the agent |
| `POST /jobs/{id}/repository_access_token` | `GenerateRepositoryAccessToken`, `GenerateGithubCodeAccessToken` (deprecated) ([`api/repository_access_token.go` L27-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L27-L33), [L82-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L82-L84)) | — | — | — | — | — | — | — | no call site; both wrap `GenerateRepositoryCredentials` and inherit its retrier |

### Job acquisition and execution

| Operation | Caller | Attempts | Strategy, sleeps | Jitter | Per-attempt / overall | Retried | Breaks | RA | On exhaustion |
|-----------|--------|----------|------------------|--------|------------------------|---------|--------|----|---------------|
| `PUT /jobs/{id}/acquire` ([BK-AGENT-006](006-job-acquisition.md)) | `core.Client.AcquireJob` ← `AcquireAndRunJob`, `core.Controller` ([`core/client.go` L56-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L56-L161)) | 7 | Exponential 2 s | [−1 s, 5 s) | 60 s / 330 s; cancelled on agent stop | A | A | seconds, **replaces** interval, on 423/429/≥ 500 | see [Process exit codes](#process-exit-codes) |
| `PUT /jobs/{id}/accept` | `AcceptAndRunJob` ([`agent/agent_worker_action.go` L197-L239](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L197-L239)) | 30 | Constant 5 s (145 s) | none | 60 s / none | N | N: every HTTP error status | none | job not run; ping loop continues |
| `PUT /jobs/{id}/start` ([BK-AGENT-007](007-job-execution-lifecycle.md)) | `core.Client.StartJob` ← `JobRunner.Run`, `JobController` ([`core/client.go` L335-L360](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L335-L360)) | 7 | Exponential 2 s (63 s) | none | 60 s / none | S | S | none | [job abandoned without finish](#start-failure) |
| `GET /jobs/{id}` | cancellation checker ([`agent/job_runner.go` L1117-L1140](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1117-L1140)) | 1 per tick | next tick of `job_status_interval` plus jitter in [0, interval) | per tick | 60 s / none | every error | never; 401 additionally cancels the job (`CancelReasonInvalidToken`) and polling continues | none | next tick |
| `POST /jobs/{id}/chunks` ([BK-AGENT-008](008-job-logs.md)) | `core.Client.UploadChunk` ← log streamer workers (3), `JobController` ([`core/client.go` L364-L394](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L364-L394)) | 12 | ExponentialSubsecond 2 s (608 s) | [0, 1 s) | 60 s / 1 h per chunk | C4 | any 4xx, **including 429** | none | [chunk counted as failed](#log-chunks) |
| `PUT /jobs/{id}/finish` | `core.Client.FinishJob` ← `JobRunner.cleanup`, `JobController` ([`core/client.go` L212-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L212-L242)) | 12 | ExponentialSubsecond 2 s (608 s) | [0, 1 s) | 60 s / 1 h | G | G | none | [job left unfinished](#finish-failure) |
| `PUT /jobs/{id}/promise_failure` | `PromiseFailureWithRetry` ← Job API declarer, `job promise-failure` CLI ([`api/jobs.go` L183-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L183-L203)) | 10 | ExponentialSubsecond 2 s (233 s) | none | 60 s / none (the Job API path uses `context.Background()`) | G | G | none | error with the last status |
| `POST /jobs/{id}/errors` | `JobRunner.reportJobError` ([`agent/job_errors.go` L43-L54](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L43-L54)) | 1 | — | — | 2 s | none | — | none | warning only |
| `POST /jobs/{id}/errors` | bootstrap Job API reporter ([`internal/job/api.go` L44-L66](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L44-L66), [L114-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L114-L129)) | 1 | — | — | 60 s; cancelled with the job | none | 422 or 404 suppresses all later reports for the job | none | 502 to the local caller |
| `PUT /jobs/{id}` (job update) | `job update` CLI ([`clicommand/job_update.go` L82-L98](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_update.go#L82-L98)) | 10 | ExponentialSubsecond 2 s (233 s) | none | 60 s / none | G | G | none | exit 1 |

### Job-scoped commands

| Operation | Caller | Attempts | Strategy, sleeps | Jitter | Per-attempt / overall | Retried | Breaks | RA | On exhaustion |
|-----------|--------|----------|------------------|--------|------------------------|---------|--------|----|---------------|
| `POST /jobs/{id}/pipelines?async=true` ([BK-AGENT-010](010-pipeline-uploads.md)) | `PipelineUploader` ← `pipeline upload` ([`agent/pipeline_uploader.go` L111-L168](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L111-L168)) | 60 | Constant 5 s (295 s) | none | 60 s / none | G; a 202 without a usable `Location` header ([L161-L164](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L161-L164)) | G; `json.MarshalerError` | on 202 only: parsed as seconds and slept with an unconditional `time.Sleep` before polling ([L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L74)). An unparseable or empty header gives 1 s; a negative value gives no sleep. | exit 1 |
| `GET /jobs/{id}/pipelines/{uuid}` | `pollForPiplineUploadStatus` ([L170-L217](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L170-L217)) | 60 | Constant 5 s (295 s) | none | 60 s / none | PS: every non-422 error, `pending`, `processing` | 422, `rejected`, `failed`, unknown state | seconds, replaces interval, on errors and pending states | exit 1 |
| `POST /jobs/{id}/annotations` ([BK-AGENT-011](011-build-metadata-annotations-steps.md)) | `annotate` ([`clicommand/annotate.go` L175-L194](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L175-L194)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |
| `DELETE /jobs/{id}/annotations/{context}` | `annotation remove` ([`clicommand/annotation_remove.go` L74-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotation_remove.go#L74-L93)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |
| `POST /jobs/{id}/data/set` | `meta-data set` ([`clicommand/meta_data_set.go` L108-L125](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L108-L125)) | 10 | ExponentialSubsecond 2 s (233 s) | none | 60 s / none | G | G | none | exit 1 |
| `POST /jobs/{id}/data/set-batch` | `meta-data set` batch ([`clicommand/meta_data_set_batch.go` L128-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L128-L144)) | 10 | ExponentialSubsecond 2 s (233 s) | none | 60 s / none | 401/404 family | 401, 404 only | none | exit 1 |
| `POST /{scope}s/{id}/data/get` | `meta-data get` ([`clicommand/meta_data_get.go` L79-L114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L79-L114)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G; a 404 with `--default` prints the default | none | exit 1 |
| `POST /{scope}s/{id}/data/exists` | `meta-data exists` ([`clicommand/meta_data_exists.go` L73-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L73-L95)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G | none | exit 1 |
| `POST /{scope}s/{id}/data/keys` | `meta-data keys` ([`clicommand/meta_data_keys.go` L72-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_keys.go#L72-L90)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G | none | exit 1 |
| `POST /steps/{id}/export` | `step get` ([`clicommand/step_get.go` L85-L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L85-L102)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G | none | exit 1 |
| `PUT /steps/{id}` | `step update` ([`clicommand/step_update.go` L129-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L129-L145)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G | none | exit 1 |
| `POST /steps/{id}/cancel` | `step cancel` ([`clicommand/step_cancel.go` L96-L116](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L96-L116)) | 10 | Constant 5 s (45 s) | none | 60 s / none | G | G | none | exit 1 |
| `POST /builds/{uuid}/cancel` | `build cancel` ([`clicommand/build_cancel.go` L60-L81](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel.go#L60-L81)) | 5 | Constant 1 s | [0, 1 s) | 60 s / none | G | G | none | exit 1 |

### Secrets, credentials, artifacts, cache

| Operation | Caller | Attempts | Strategy, sleeps | Jitter | Per-attempt / overall | Retried | Breaks | RA | On exhaustion |
|-----------|--------|----------|------------------|--------|------------------------|---------|--------|----|---------------|
| `POST /jobs/{id}/oidc/tokens` ([BK-AGENT-012](012-secrets-oidc-repository-credentials.md)) | `oidc request-token` ([`clicommand/oidc_request_token.go` L150-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L150-L193)) | 5 | Exponential 2 s (15 s) | none | 60 s / none | G | G | seconds, non-negative only, replaces interval | exit 77 for 400/401/403/404/410/422, else 1 |
| `POST /jobs/{id}/repository_access_token` | `GenerateRepositoryCredentials` ← `git-credentials-helper` ([`api/repository_access_token.go` L36-L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L36-L78)) | 3 | Constant 5 s (10 s) | none | 60 s / none | RC | RC | seconds, replaces interval, on retryable statuses | credential helper failure |
| `GET /jobs/{id}/secrets` | `FetchSecrets` per key, 10 concurrent ← bootstrap, `secret get` ([`internal/secrets/secret.go` L86-L118](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L86-L118)) | 3 | Exponential 2 s | [−1 s, 5 s) | 60 s / none | S | S | none | per-key error collected; caller fails |
| `POST /jobs/{id}/artifacts` ([BK-AGENT-009](009-artifacts.md)) | `BatchCreator.Batches`, 30 artifacts per batch ([`internal/artifact/batch_creator.go` L79-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L79-L120)) | 10 | ExponentialSubsecond 500 ms (33.7 s) | none | 10 s for attempts 1–4, then 60 s / none | 4xx−429 | 4xx except 429 | none | upload fails |
| `PUT /jobs/{id}/artifacts` | artifact state updater, every 1 s ([`internal/artifact/uploader.go` L912-L946](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L912-L946)) | 10 | ExponentialSubsecond 500 ms (33.7 s) | none | 5 s for attempts 1–4, then 60 s / none | All | never | none | upload fails |
| `GET /builds/{id}/artifacts/search` | `Searcher.Search` ([`internal/artifact/searcher.go` L37-L51](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/searcher.go#L37-L51)) | 10 | Constant 5 s (45 s) | none | 60 s / none | All, including 4xx | never | none | command fails |
| Cache peek, registry, create, commit ([BK-AGENT-013](013-cache.md)) | `cache save` ([`internal/cache/save.go` L104-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L104-L121), [L152-L166](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L152-L166), [L227-L253](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L227-L253), [L336-L356](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L336-L356)) | 5 each | ExponentialSubsecond 500 ms (3.9 s) | [0, 1 s) | 60 s / none | G (but a malformed 2xx breaks) | G | none | save fails |
| Cache retrieve, expire | `cache restore` ([`internal/cache/restore.go` L137-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L137-L156), [L447-L465](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L447-L465)) | 5 each | ExponentialSubsecond 500 ms | [0, 1 s) | 60 s / none | G | G | none | retrieve: restore fails; expire: warning |
| Cache confirm | `confirmRestoreSucceeded` ([L513-L532](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L513-L532)) | 5 | ExponentialSubsecond 500 ms | [0, 1 s) | 60 s / 5 s overall | G | G | none | warning; restore still succeeds |

Retriers that never call the Buildkite agent API are out of scope here:

- cloud-metadata tag lookups (`agent/tags.go`);
- the local Kubernetes bootstrap socket (`kubernetes/client.go`);
- git, checkout and plugin fetches (`internal/job/git.go`, `checkout.go`, `plugin.go`, `plugin_zip.go`);
- artifact and cache storage transfers (`internal/artifact/s3_uploader.go`, `download.go`, `internal/cache/store/s3.go`, and the upload work units in `uploader.go`).

Upload and download traffic to artifact or cache storage (presigned URLs, S3, GCS, Azure, Artifactory) is not control-plane traffic; [BK-AGENT-009](009-artifacts.md) and [BK-AGENT-013](013-cache.md) cover it. For orientation, each artifact upload work unit is retried 10 times at a constant 5 s with no classification ([`internal/artifact/uploader.go` L791-L800](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L791-L800)).

### Periodic loops

- **Ping loop. Client:** one request per `ping_interval` tick after a uniform jitter in [0, interval); the first ping skips the tick but not the jitter ([`agent/agent_worker_ping.go` L38-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L38-L90)). There is no backoff: a failing server sees one request per agent per interval. After a job runs successfully the next ping skips the tick wait ([L177-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L177-L192)). In auto mode the ping loop only pings while it holds the baton, that is while the stream is unhealthy (see [BK-AGENT-005](005-dispatch-streaming.md)).
- **Heartbeat loop. Client:** `time.Ticker` at `heartbeat_interval` ([`agent/agent_worker_heartbeat.go` L15-L41](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L15-L41)). Each tick runs the 10-attempt retrier above. The ticker's channel holds one tick. If ticks fall during a retry sequence, one is kept and fires as soon as the sequence ends; any others are dropped. A slow server therefore never causes more than one queued heartbeat.
- **Job state poll. Client:** one `GET /jobs/{id}` per `job_status_interval` with jitter, no backoff, starting when the job process starts.
- **Zero or negative intervals. Client:** none of the three loops tolerates a non-positive interval from the register response. `ping_interval` reaches `time.NewTicker` and `rand.N` directly ([`agent/agent_worker_ping.go` L26-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L26-L32), [L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L65)), and `heartbeat_interval` reaches `time.NewTicker` ([`agent/agent_worker_heartbeat.go` L15-L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L15-L16)). Both panic when the value is ≤ 0. The 1 s fallback for `job_status_interval` is written to a local copy of the config after the runner has stored its own copy ([`agent/job_runner.go` L199-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L199-L222)), so the poller still reads 0 ([L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1083), [L1103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1103)) and panics. **Server (required):** each interval MUST be positive whenever its loop runs. `heartbeat_interval` always runs. `ping_interval` runs in every ping mode except stream-only, which starts no ping loop ([`agent/agent_worker.go` L362-L379](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L362-L379)). `job_status_interval` runs only once a job is running. See [BK-AGENT-003](003-agent-lifecycle.md) and [BK-AGENT-007](007-job-execution-lifecycle.md).
- **Streaming loop. Client:** the window schedule above. `attempts` resets to 0 when a keepalive, an unknown action, or a valid action is handled ([`agent/agent_worker_streaming.go` L163-L176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L163-L176)), so a stream that delivers messages and then closes reconnects within 1 s.

## Retry-After

**Client:** the agent reads `Retry-After` at six sites with three different parsers. Everywhere else the header is ignored and the call site's own backoff applies, including for 429.

| Site | Statuses consulted | Parser | Effect |
|------|--------------------|--------|--------|
| Acquire ([`core/client.go` L139-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L139-L161)) | 423, 429, ≥ 500 | `time.ParseDuration(v + "s")` | replaces the next interval; no jitter; bounded only by the 330 s deadline |
| Repository credentials ([`api/repository_access_token.go` L57-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L57-L69)) | 429, ≥ 500 | `time.ParseDuration(v + "s")` | replaces the next interval |
| Pipeline status poll ([`agent/pipeline_uploader.go` L237-L248](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L237-L248)) | any error except 422; 2xx with `pending`/`processing` | `time.ParseDuration(v + "s")` | replaces the next interval; unbounded |
| Pipeline upload 202 ([L155-L159](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L155-L159)) | 202 | `time.ParseDuration(v + "s")`, default 1 s | `time.Sleep` before the first poll; not cancellable by the context |
| OIDC token ([`clicommand/oidc_request_token.go` L167-L173](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L167-L173)) | 429, ≥ 500, undecodable 2xx | `time.ParseDuration(v + "s")`, must be ≥ 0 | replaces the next interval |
| Register ([`core/client.go` L283-L298](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L283-L298)) | 429, ≥ 500, undecodable 2xx | `strconv.ParseUint(v, 10, 32)` seconds, else `http.ParseTime` | `delay + jittered backoff`, only when `delay > 0`; bounded by the 5 min deadline |

What each parser accepts:

- **`ParseDuration(v + "s")`** (acquire, repository credentials, pipeline status, pipeline 202, OIDC) appends a literal `s` and parses the result as a Go duration. Verified against Go 1.27.3 in a scratch program:
  - A bare number, integer or decimal, becomes seconds: `120` → 120 s, `1.5` → 1.5 s, `1.000000` → 1 s.
  - A value ending in a unit letter other than `s` changes meaning, because the appended `s` completes a smaller unit: `10m` → `10ms` = 10 ms, `10u` → 10 µs, `10n` → 10 ns. A value ending in a bare number after a larger unit is also accepted: `1m30` → `1m30s` = 90 s.
  - These fail to parse, leaving the strategy interval in force (or, for the 202, the 1 s default): a value that already ends in `s` (`10s` → `10ss`), `h` (`1h` → `1hs`), an empty or absent header, and HTTP-dates.
  - Negative values parse. Acquire, repository credentials and pipeline status pass the negative interval to `SetNextInterval`, so the next attempt starts immediately. After a 202, `time.Sleep` with a negative value returns at once, so polling starts immediately. OIDC alone checks `delay >= 0` and otherwise keeps its exponential interval.
- **Register** accepts non-negative integer seconds up to 2³²−1 and RFC 9110 HTTP-dates. It rejects decimals, negative numbers and Go duration strings. `0` or a past date add nothing. Tested in [`core/client_test.go` L76-L147](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client_test.go#L76-L147): `120` waits [121 s, 122 s); `1` waits [2 s, 3 s); `0`, `later`, `1m30`, `-10` and a past date fall back to [1 s, 2 s); 401 and 422 make one attempt and no wait. A `Retry-After` longer than the remaining deadline ends registration with `context.DeadlineExceeded` after one attempt ([L182-L205](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client_test.go#L182-L205)).
- At the acquire site the upstream test server sends `Retry-After` as `%f`-formatted seconds, for example `1.000000`, and the agent sleeps exactly that long ([`agent/agent_worker_test.go` L202-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L202-L268)).

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (core.Client.AcquireJob)
    participant S as Server
    Note over A: ctx deadline = now + 330 s, attempt k = 0
    A->>S: PUT /jobs/{id}/acquire<br/>X-Buildkite-Lock-Acquire-Job: 1<br/>X-Buildkite-Backoff-Sequence: 0<br/>Buildkite-Timeout-Milliseconds: ~330000
    S-->>A: 429 Too Many Requests<br/>Retry-After: 7
    Note over A: strategy interval 1 s + U[-1,5) s is discarded<br/>SetNextInterval(7 s)
    A->>A: sleep 7 s (or return ctx error if the deadline hits)
    A->>S: PUT /jobs/{id}/acquire<br/>X-Buildkite-Backoff-Sequence: 1<br/>Buildkite-Timeout-Milliseconds: ~323000
    S-->>A: 423 Locked (no Retry-After)
    Note over A: interval 2 s + U[-1,5) s
    A->>A: sleep
    A->>S: PUT /jobs/{id}/acquire<br/>X-Buildkite-Backoff-Sequence: 2
    S-->>A: 200 OK + job
    Note over A: job runs (BK-AGENT-007)
```

## Backoff sequence header

**Client:** `X-Buildkite-Backoff-Sequence` carries `AttemptCount()`, the zero-based number of earlier failed attempts in the current retrier. It is sent on acquire ([`core/client.go` L83-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L83-L87)), pipeline upload, and pipeline status poll ([`agent/pipeline_uploader.go` L123-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L123-L131), [L176-L184](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L176-L184)). For the status poll the counter also advances on `pending` and `processing`, because the agent returns an error to the retrier to keep polling. The value resets with each new retrier: each `pipeline upload` input, each acquisition.

**Server (inferred):** the header lets a server scale `Retry-After` to the client's position in its backoff, as the upstream test server does with `2^sequence` seconds. It is not an idempotency key: two attempts with different sequence numbers are the same logical request.

## Timeouts

### HTTP client

- **Client:** every `api.Client` uses a 60 s `http.Client.Timeout` covering connect, headers and body ([`internal/agenthttp/client.go` L12-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L12-L22)). `api.Config.Timeout` can override it ([`api/client.go` L111-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L111-L113)), but no flag or production call site sets it: `loadAPIClientConfig` sets only user agent, debug, trace, endpoint, token and HTTP/2 ([`clicommand/global.go` L599-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L631)), and the other constructors (`core.Controller`, the bootstrap's Job API and secrets clients) leave it zero. In this version the control-plane timeout is always 60 s.
- **Client:** with HTTP/2 enabled the transport sends an HTTP/2 PING after 10 s without a received frame and closes the connection if no reply arrives within 5 s ([L81-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L81-L90)). The resulting error ends in `http2: client connection lost` and is retryable.
- **Client:** the streaming RPC uses a copy of the client with no whole-request timeout. Stream setup, up to and including the first received message, is bounded by the API client's timeout (60 s); on expiry the setup fails with `CodeDeadlineExceeded` ([`api/pings_streaming.go` L63-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L63-L103)). A setup timeout counts as an unhealthy stream, not an unrecoverable one.

### Context deadlines

| Scope | Deadline | Source |
|-------|----------|--------|
| Acquire, all attempts | 330 s | [`core/client.go` L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L67) |
| Register, all attempts | 5 min | [`core/client.go` L250](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L250) |
| Finish, all attempts | 1 h | [`core/client.go` L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L222) |
| Each log chunk, all attempts | 1 h | [`core/client.go` L373](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L373) |
| Graceful stop report | 5 s | [`agent/agent_worker.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L29), [L416](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L416) |
| Agent-side captured error | 2 s | [`agent/job_errors.go` L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L44) |
| Artifact batch create, attempts 1–4 | 10 s each | [`internal/artifact/uploader.go` L216](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L216), [`batch_creator.go` L88-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L88-L112) |
| Artifact state update, attempts 1–4 | 5 s each | [`internal/artifact/uploader.go` L912-L937](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L912-L937) |
| Cache restore confirm, all attempts | 5 s | [`internal/cache/restore.go` L503](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L503) |

The artifact timeouts fall back to the 60 s client timeout from the fifth attempt onwards: the check `r.AttemptCount() == 3` runs during the fourth attempt.

Worst-case durations follow from these. Acquire cannot reach all 7 attempts if each one runs for the full 60 s (7 × 60 s > 330 s). Start has no deadline: up to 7 × 60 s + 63 s ≈ 8 min. Finish: up to 12 × 60 s + 608 s + 11 s ≈ 22.3 min, inside its 1 h deadline, so in practice the attempt limit, not the deadline, ends finish retries. Heartbeat: up to 10 × 60 s + 45 s ≈ 10.75 min per tick.

### `Buildkite-Timeout-Milliseconds`

**Client:** `newRequest` adds `Buildkite-Timeout-Milliseconds` when the request context has a deadline, set to the whole milliseconds remaining at the moment the request is built, and omits it when there is no deadline or the remainder is ≤ 0 ([`api/client.go` L277-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L277-L284)). Consequences:

- It is sent only where a deadline exists: acquire, register, finish, graceful stop, captured errors, artifact create and update (attempts 1–4), cache confirm, and any CLI call whose caller context has a deadline. Ping, heartbeat, start, accept and most CLI calls do not send it.
- It reflects the context deadline, not the 60 s client timeout. A first acquire attempt advertises about 330 000 ms although the agent abandons the request after 60 s, and finish advertises about 3 600 000 ms.
- It decreases across retries because each attempt rebuilds the request, except for repository credentials, which builds the request once outside its retry loop ([`api/repository_access_token.go` L39-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L39-L52)). That operation has no deadline in its only caller, so no header is sent there in practice.
- Log chunk uploads are built with `newFormRequest`, which never adds the header ([`api/client.go` L309-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L309-L329)), even though each chunk has a 1 h deadline.

**Server (inferred):** treat the value as an upper bound on how long the client might wait, never as a promise that it will wait that long, and do not rely on it being present. See [BK-AGENT-001](001-transport-and-conventions.md) for the header's general definition. **Open:** how the upstream server uses the header, given that it reflects the context deadline rather than the client timeout (Q-014-04).

## Idempotency and deduplication

### Mechanisms visible on the wire

| Mechanism | Where | Stable across | Evidence |
|-----------|-------|---------------|----------|
| `uuid` in the pipeline change body | pipeline upload; also the `{uuid}` in the status path | all upload attempts of one input | generated once per input ([`clicommand/pipeline_upload.go` L468-L477](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L468-L477)); comment "so that work is not repeated on the API server" ([`api/pipelines.go` L10-L12](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L10-L12)) |
| `idempotency_uuid` | step update | all attempts of one command | generated outside the retry loop ([`clicommand/step_update.go` L115-L126](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L115-L126)) |
| `idempotency_key` | captured job errors | one report; regenerated for every report | `rand.Text()` per report ([`agent/job_errors.go` L50](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L50); [`jobapi/captured_errors.go` L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/jobapi/captured_errors.go#L102)); never retried by the agent |
| artifact batch `id` | artifact batch create | all attempts of one batch of 30 | generated before the retrier; comment "if we try and upload the same ID twice, it'll just return the previous data and skip the upload" ([`internal/artifact/batch_creator.go` L64-L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L64-L74)) |
| chunk `sequence`, `offset`, `size` | log chunk upload query string | all attempts of one chunk | assigned by the log streamer; the body is re-gzipped from the same data on each attempt ([`api/chunks.go` L22-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L22-L46)) |
| `upload_id` | cache commit; expire and confirm (conditional) | one save or restore | create returns it; commit, expire and confirm echo it ([`internal/cache/save.go` L220-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L220-L226), [L331-L348](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L331-L348), [`restore.go` L428-L468](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L428-L468)) |
| `X-Buildkite-Backoff-Sequence` | acquire, pipeline upload, pipeline status | — (changes every attempt) | see [Backoff sequence header](#backoff-sequence-header); not an idempotency key |

Every retry re-sends a request identical to the first in method, path and body, apart from the headers above, a recomputed `Buildkite-Timeout-Milliseconds`, and any server-specified headers that changed between attempts. Fields are not regenerated per attempt: `started_at` and `finished_at` are fixed before the retry loop ([`core/client.go` L213](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L213), [L336](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L336)). The exception is heartbeat, whose `sent_at` is taken anew for each attempt ([`api/heartbeats.go` L18](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/heartbeats.go#L18)).

**Client:** repository credentials reuses one `*http.Request` across its three attempts. Whether the body is re-sent depends on the Go toolchain; the agent pins `go 1.27.3`, [`go.mod` L3](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L3).

**Client (observed in a local experiment):** a scratch Go program built with Go 1.27.3 created one `*http.Request` over a `bytes.Buffer` with `http.NewRequestWithContext`, then sent it three times with `http.DefaultClient.Do` to a plain-HTTP/1.1 `net/http/httptest` server that answered 503. The server received the full body on all three attempts. To rerun, repeat those steps and log the bytes read per request. The conclusion, that a retry re-sends the full body, holds for HTTP/1.1. The experiment did not exercise TLS, HTTP/2 or the `DebugHTTP` dump path that the agent can use.

### What a retry can replay

A retried request may reach a server that already applied the earlier attempt: the response was lost to a timeout, a reset, an HTTP/2 connection loss, or a proxy error page decoded as `UndecodableResponseError`. Every retried operation below can therefore arrive more than once.

| Operation | Retried on ambiguous failures | Dedup handle | Requirement on a compatible server |
|-----------|-------------------------------|--------------|-------------------------------------|
| Register | yes, for 5 min | none | **Client:** no dedupe handle is sent, and the agent uses only the registration from the last successful attempt. **Server (inferred):** a registration whose response was lost leaves a server-side agent that never connects or heartbeats. **Open:** whether upstream dedupes or reaps these ([Q-014-05](#open-questions)). |
| Connect, disconnect | yes | none | **Server (inferred):** a replay is harmless if the server answers a repeated connect or disconnect of the same agent with 2xx; basis: both requests carry no body and assert a state rather than request a change. A non-2xx on connect is retried anyway; on disconnect it is logged. |
| Acquire | yes (no response, 5xx, 429) | job ID + agent credential | **Server (inferred):** a replay is safe only if the server answers a repeated acquire from the agent that already holds the job with 2xx and the job. A 422 here makes the agent exit 27 while the server considers it the job's owner, so the job would be stranded. [Q-014-09](#open-questions). |
| Accept | yes (no response, undecodable) | job ID + agent credential | **Server (inferred):** a replay is safe only if the server answers a repeated accept from the accepting agent with 2xx and the job; basis: any HTTP error makes the agent drop the job. |
| Start | yes (5xx, 429, network, undecodable) | job ID; `started_at` constant | **Server (inferred):** a replay is safe only if the server treats a repeated start from the owning agent with an identical `started_at` as success; basis: the agent retries start on ambiguous failures and gives up on any non-retryable status. Any non-retryable status makes the agent [abandon the job without finishing it](#start-failure). **Open:** whether upstream dedupes start replays ([Q-014-02](#open-questions)). |
| Finish | yes (G) | job ID; body constant | **Server (inferred):** an identical repeated finish is harmless whether the server answers 2xx or 4xx. A 4xx is tolerated: the agent stops retrying, logs "Couldn't mark job as finished", and the comment at [`core/client.go` L233-L234](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L233-L234) says the upstream server uses 422 (or 401 with job tokens) to signal that the job is already finished or cancelled. |
| Log chunk | yes | `sequence` / `offset` | **Server (inferred):** replaying a chunk is harmless only if the server dedupes on (job, `sequence`) or `offset`; basis: each attempt re-sends the same `sequence`, `offset` and data, and the server may already have stored the first. Chunks from 3 concurrent workers can also arrive out of order ([BK-AGENT-008](008-job-logs.md)). Upstream's behaviour is [Q-014-02](#open-questions). |
| Pipeline upload | yes, 60 times | `uuid` | **Server (inferred):** retries are safe only if the server applies a pipeline change at most once per `uuid` and answers repeats with the same outcome; basis: the field comment "so that work is not repeated on the API server". **Client:** a 202 with no usable `Location` is a retryable failure of the POST, so the whole upload is re-posted with the same `uuid`, up to 60 attempts ([`agent/pipeline_uploader.go` L161-L164](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L161-L164)). A `Location` whose path does not match `jobs/<job>/pipelines/<uuid>` with the request's job ID and `uuid` fails the upload without retry ([L72-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L72-L95)). **Server (required):** a 202 MUST carry a `Location` with that path. |
| Artifact batch create | yes | batch `id` | **Server (inferred):** retries are safe only if a repeated batch `id` returns the original `artifact_ids` and instructions; basis: the batch-creator comment quoted above. Without that, each replay creates a second set of artifact records that will never be uploaded or finalised. |
| Artifact state update | yes, every error | artifact IDs | **Client:** each attempt re-sends the same artifact IDs and target states; no other dedupe handle is sent. **Server (inferred):** a replay is harmless if the server applies states as values to set; basis: the body is a list of (id, state) pairs ([BK-AGENT-009](009-artifacts.md)). |
| Annotate | yes (G) | none | **Server (inferred):** with `append` false, a replay overwrites the annotation with the same body, which is harmless. With `append: true` there is no handle, and a replay after a lost response appends the body twice. A compatible server cannot detect this from the request alone. [Q-014-02](#open-questions). |
| Annotation remove | yes (G) | context + scope | **Server (inferred):** a replay succeeds only if removing an annotation that no longer exists returns 2xx. A 404 on a replay breaks the loop and the command exits 1 although the removal happened. |
| Meta-data set / set-batch | yes | key | **Client:** no dedupe handle is sent. **Server (inferred):** if `set` is last-writer-wins, a replay from a single writer is harmless, but concurrent writers to the same key can interleave with replays, so a replay can restore an older value ([BK-AGENT-011](011-build-metadata-annotations-steps.md)). |
| Step update | yes | `idempotency_uuid` | **Server (inferred):** retries are safe only if the server applies an update at most once per `idempotency_uuid`; basis: the UUID is generated outside the retry loop for exactly this purpose. This matters for `append` updates, the same hazard as annotations. |
| Step cancel, build cancel, agent stop/pause/resume | yes (G) | target ID | **Server (inferred):** a replay succeeds only if a repeat that finds the target already in the requested state returns 2xx; a 4xx makes the command exit 1 although the first attempt succeeded. |
| Job update | yes (G) | attribute name | **Client:** no dedupe handle is sent; the body is a map of attribute to value. **Server (inferred):** a replay is harmless if the update is applied as a set ([BK-AGENT-007](007-job-execution-lifecycle.md)). |
| Promise failure | yes (G) | job ID + `exit_status` | **Server (inferred):** a replay succeeds only if a repeat with the same exit status returns 2xx. The local Job API also debounces repeats per exit status ([BK-AGENT-007](007-job-execution-lifecycle.md)). |
| OIDC token, repository credentials, secrets | yes | none | **Client:** no dedupe handle is sent; the agent uses only the response to the last successful attempt. Any server-side effect of the extra calls, such as issuing additional tokens, is not visible to the client ([BK-AGENT-012](012-secrets-oidc-repository-credentials.md)). |
| Cache create | yes | none (server issues a new `upload_id` per call) | the comment at [`internal/cache/save.go` L220-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L220-L222) states that orphaned uploads self-expire upstream. **Client:** each retry of create yields a new `upload_id`, and the agent commits only the last one; earlier ones are never committed. |
| Cache commit | yes | `upload_id` | the comment at [L331-L333](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L331-L333) states that commit is an unconditional overwrite upstream. **Server (inferred):** retries are safe only if commit is idempotent per `upload_id`. |
| Cache expire, confirm | yes | `upload_id` (conditional) | **Client:** expire and confirm send the `upload_id` from retrieve, and expire reads `existed` from the response ([`internal/cache/restore.go` L428-L468](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L428-L468)). **Server (inferred):** a replayed expire is harmless if expiry is conditional on `upload_id`; basis: the client comment "an entry re-saved by another job since the retrieve is left alone" ([BK-AGENT-013](013-cache.md)). |
| Captured error | no | `idempotency_key` | the agent never retries, so the key protects only against duplication below the agent (proxies, HTTP/2 replay) or by a future client. A script that calls `job capture-error` twice gets two keys. [Q-014-06](#open-questions). |

Ping, heartbeat and job-state reads have no side effects that a replay would duplicate. They are not retried with a replay of the same logical request anyway: each tick is a new request.

## Partial failure and degradation

### Log chunks

**Client:** a chunk that exhausts its retries or meets a 4xx is dropped. The worker increments `chunksFailedCount` and logs "Giving up on uploading chunk N, this will result in only a partial build log" ([`agent/log_streamer.go` L204-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L204-L209)). The job is not failed. At cleanup the count is logged and sent as `chunks_failed_count` on finish ([`agent/run_job.go` L569-L576](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L569-L576), [L627](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L627)). The JSON field is always present, `0` when none failed ([`api/jobs.go` L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L62)).

**Server (inferred):** a finish that carries a non-zero `chunks_failed_count` is expected to be accepted like any other finish. Basis: the agent sends the count on every finish (`0` when nothing failed), and dropping chunks never fails the job on the client side. Because 429 breaks the chunk loop on the first response, a 429 on chunk upload causes permanent log loss for that chunk. **Client:** by contrast, a 503 on a chunk is retried for up to about 10 minutes. [Q-014-03](#open-questions).

### Start failure

**Client:** `StartJob` runs before the log streamer and before `cleanup` is deferred ([`agent/run_job.go` L96-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L96-L101)). If it fails, after exhausting retries or on a non-retryable status, `Run` returns the error and **no finish is sent**. The worker logs the error and goes back to pinging. **Server (inferred):** the job remains accepted by this agent with no start and no finish, and the agent never reports it again. **Open:** what upstream does with such a job (Q-014-08).

### Finish failure

**Client:** when finish exhausts its 12 attempts, or breaks on a non-retryable status, `cleanup` logs "Couldn't mark job as finished" and returns ([`agent/run_job.go` L624-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L624-L631)). The agent does not persist the finish or retry it later; it continues to ping and can accept new work. **Server (inferred):** after a retryable failure (for example sustained 5xx) the job is left in its running state on the server, and the agent never reports its outcome again. After a non-retryable status the agent assumes the server already finished or cancelled the job. **Open:** how upstream recovers a job whose finish ran out of retries (Q-014-08).

### Heartbeat unrecoverable

**Client:** a heartbeat error is unrecoverable when a response arrived (`resp != nil`), its status is neither 429 nor ≥ 500, and the error does not match `IsRetryableError` ([`agent/agent_worker.go` L487-L497](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L487-L497)). In practice that means any non-2xx status other than 429 and ≥ 500, including 3xx and 408. The `IsRetryableError` term excludes undecodable 2xx responses, and error-response messages that happen to end in a retryable suffix. The heartbeat loop logs it, calls `StopUngracefully` and returns ([`agent/agent_worker_heartbeat.go` L23-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L23-L29)). `StopUngracefully` closes the stop channel and cancels any running job with `CancelReasonAgentStopping` ([`agent/agent_worker.go` L455-L471](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L455-L471)); the job's finish is still attempted. All worker loops stop, the worker returns the unrecoverable error, and `runWorker` sends disconnect ([`agent/agent_pool.go` L113-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L113-L130)). Tested in [`agent/agent_worker_test.go` L1030-L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1030-L1083) (404 on heartbeat stops an auto-mode worker within 5 s).

**Server (required):** a server MUST NOT answer heartbeat with a 4xx other than 429 unless it intends to terminate the agent worker and cancel its running job, because the agent treats that as final. The heartbeat retrier retries only 429, ≥ 500 and transport failures.

A transient heartbeat failure has no consequence beyond a log line and the health endpoint reporting the last error ([`agent/agent_worker.go` L615-L620](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L615-L620)).

### Ping unrecoverable

**Client:** a ping error is unrecoverable under the same condition as heartbeat ([`agent/agent_worker_ping.go` L229-L231](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L229-L231)), and the ping loop returns it ([`agent/agent_worker_ping.go` L134-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L134-L139)). It does not stop the worker directly: the ping loop closes its channel, and the action loop exits once every action source has closed. In poll-only mode that is immediate. In auto mode the worker keeps running on the stream if the streaming loop is alive, and exits only when that loop also ends. When the worker does exit, it sends disconnect and returns the error ([`agent/agent_worker_test.go` L981-L1028](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L981-L1028): an invalidated token causes exactly one failed ping and an unrecoverable result). Other workers in the same process keep running; the process exits after all workers have returned.

**Server (required):** as for heartbeat, a server MUST NOT answer ping with a 4xx other than 429 for a transient condition.

<a id="ping-and-non-2xx-actions"></a>**Client:** the agent never decodes a non-2xx ping body. `doRequest` returns as soon as `checkResponse` reports a non-2xx status, before any decoding ([`api/client.go` L361-L365](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L361-L365)), and `Ping` then returns a nil ping ([`api/pings.go` L21-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L21-L25)). Any `action` or `message` in a non-2xx ping body is therefore ignored. The comment saying the backend "can (and does) send disconnect actions in responses with non-retryable statuses" ([`agent/agent_worker_ping.go` L206-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L206-L209), [L224-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L224-L226)) does not describe the code at this commit. Whether a server sends such bodies is [Q-014-07](#open-questions); it has no effect on a compatible server's obligations.

### Stream fallback

**Client:** the streaming loop degrades in two steps ([`agent/agent_worker.go` L335-L358](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L335-L358); [`agent/agent_worker_streaming.go` L179-L245](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L179-L245)):

- A recoverable setup or stream error marks the stream unhealthy, which hands the baton to the ping loop at once, and the loop reconnects on the window schedule. Polling continues until a stream message arrives.
- An unrecoverable code ends the streaming loop. In auto mode the worker logs "permanently falling back to polling-based ping mode" and continues on polling for the life of the worker. In stream-only mode the error is returned and, with no ping loop, the worker exits.

The details belong to [BK-AGENT-005](005-dispatch-streaming.md). Tests: [`agent/agent_worker_test.go` L1763-L1813](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1763-L1813), [L1815-L1870](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1815-L1870).

### Other best-effort calls

- **Accept failure. Client:** the job is not run, the error goes back to the ping loop, which pings again on its normal schedule. **Server (inferred):** the server can offer the job again.
- **Graceful stop report. Client:** one attempt with a 5 s bound; failure does not delay disconnect.
- **Disconnect. Client:** 4 attempts; failure leaves the agent possibly shown as connected. **Server (inferred):** missing heartbeats are the server's remaining signal.
- **Captured errors. Client:** one attempt, never affects the job outcome. In the bootstrap, a 422 or 404 stops all further reports for the job ([`internal/job/api.go` L59-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L59-L64)); 429 and other failures do not.
- **Cache confirm and expire. Client:** failures are warnings; a restore succeeds without confirm.
- **Artifact upload. Client:** a failed batch create or state update fails the `artifact upload` command; artifacts already created but never set to `finished` remain in whatever state the server holds.

## Process exit codes

**Client:** `buildkite-agent` maps errors to exit codes in two places. `main` uses `PrintMessageAndReturnExitCode`: 0 for nil, the code of an `ExitError` or `SilentExitError`, and 1 otherwise ([`clicommand/errors.go` L71-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/errors.go#L71-L91)). A `cli.Exit(err, code)` returned from a command is handled earlier by urfave/cli, which prints the error and exits with that code ([urfave/cli v3.14.0 `errors.go` L169-L191](https://github.com/urfave/cli/blob/v3.14.0/errors.go#L169-L191)).

| Command and condition | Exit code | Source |
|-----------------------|-----------|--------|
| `agent start`: normal shutdown (disconnect action, idle or uptime limit, signal) | 0 | [`clicommand/agent_start.go` L1513-L1537](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1513-L1537) |
| `agent start`: registration failed (retries or the 5 min deadline exhausted, or non-retryable status) | 1 | [L1472-L1477](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1472-L1477) |
| `agent start`: JAT registration rejected (422 `Job is not eligible for job acquisition registration`) | 27 | [L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L70), [L1472-L1474](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1472-L1474) |
| `agent start --acquire-job`: acquire answered 422 | 27 | [`agent/agent_worker.go` L299-L306](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L299-L306), [`clicommand/agent_start.go` L1515-L1519](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1515-L1519) |
| `agent start --acquire-job`: job still locked (423) when retries ran out | 28 in the switch; see below | [L1521-L1526](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1521-L1526) |
| `agent start --acquire-job --reflect-exit-status`: job ran and exited non-zero | the job's exit status | [L1528-L1535](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1528-L1535) |
| `agent start`: a worker ended with an unrecoverable ping, heartbeat or stream error, or connect failed | 1 | [`agent/agent_pool.go` L95-L108](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L95-L108) |
| `oidc request-token`: refused with 400, 401, 403, 404, 410 or 422 | 77 | [`clicommand/oidc_request_token.go` L34-L49](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L34-L49), [L258-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L258-L274) |
| `meta-data exists`: key absent | 100 | [`clicommand/meta_data_exists.go` L92-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L92-L94) |
| bootstrap subprocess (`buildkite-agent bootstrap`): setup failure before the command runs, including a failed secrets fetch ([BK-AGENT-012](012-secrets-oidc-repository-credentials.md)) | 125, which the job runner reports on finish as `exit_status` −1 with `signal_reason` `process_run_error` ([BK-AGENT-007](007-job-execution-lifecycle.md)) | [`internal/job/executor.go` L144-L150](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L144-L150), [L290-L296](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L290-L296), [L1139-L1143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1139-L1143); [`agent/run_job.go` L522-L531](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L522-L531) |
| any other CLI command whose retries are exhausted or broken | 1 | per-command sources in the [retry matrix](#retry-matrix) |

Two client facts limit which of these a server can actually cause:

- **The deadline hides the reason.** If the 330 s acquire deadline expires while the agent is sleeping or mid-request, roko returns `context.DeadlineExceeded` rather than the last 423 or 5xx error, so neither 27 nor 28 applies.
- **Exit code 28 appears unreachable.** `AgentWorker.Start` returns the acquire error only when it wraps `ErrJobAcquisitionRejected` or carries a non-zero job exit; any other acquire error, including `ErrJobLocked`, is logged and the worker carries on into the ping loop and then disconnects ([`agent/agent_worker.go` L299-L317](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L299-L317)). `ErrJobLocked` therefore never reaches the exit-code switch in `agent start`, and the process exits 0. The upstream test covers only `AcquireAndRunJob` ([`agent/agent_worker_test.go` L202-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L202-L268)). [Q-014-01](#open-questions).

## Server behaviour for throttling and transient errors

This section consolidates, per server response, what the client does with it. Normative lines appear only where a different server behaviour would break the client.

- **Client:** 429 and every status ≥ 500 are retried by all classifier families except N (accept) and C4 (chunks). Families G, S, H and RC stop on every other 4xx; family A stops on every other 4xx except 423. On heartbeat, any non-2xx status other than 429 and ≥ 500 terminates the worker. On ping it ends the ping loop, and the worker exits only when its other action sources have also ended (see [Ping unrecoverable](#ping-unrecoverable)). **Server (required):** at call sites that use `IsRetryableStatus` or `BreakOnNonRetryable` (families G, S, H, A and RC), a response meant to be retried MUST use 429 or a status ≥ 500, with 423 also retried on acquire. Other call sites classify differently; see the [classifier families](#classifier-families-in-use) and the [retry matrix](#retry-matrix).
- **Client:** on acquire, 423 is retried with backoff, and 422 ends acquisition with exit 27. **Server (required):** a job that is not yet acquirable MUST be answered with 423, not 422, if the agent is to keep trying.
- **Client:** accept retries only transport failures and undecodable bodies, so a 429 or 5xx on accept ends the attempt and the job is not run. Chunk upload stops on any 4xx, so a 429 on a chunk drops that chunk for good.
- **Client:** at five of the six `Retry-After` sites a value with a unit suffix other than `s` is reinterpreted (`10m` → 10 ms), and a value ending in `s` or an HTTP-date fails to parse. Register parses HTTP-dates but rejects decimals. Negative values give an immediate retry everywhere except OIDC and register. **Server (required):** a server that wants a `Retry-After` honoured as N seconds at the six sites that read it MUST send it as a bare non-negative integer; that is the only form all six parse as N seconds. Register then adds its own backoff on top.
- **Client:** where `Retry-After` replaces the interval (acquire, repository credentials, pipeline status, OIDC), the only cap is the call's deadline. Acquire gives up at 330 s, while pipeline status polling has no deadline, and the sleep after a 202 cannot be interrupted. Everywhere else the header is ignored.
- **Client:** a 2xx with a non-JSON or malformed body, sent to an operation that decodes one, is treated as a proxy error page and retried, except by repository credentials and the cache API, which fail. **Server (required):** every 2xx response to such an operation MUST carry a JSON body that decodes into the documented type.
- **Client:** most callers retry at fixed or slowly growing intervals without jitter: all `Constant(5s)` and `ExponentialSubsecond(2s)` CLI callers, start, connect and accept. Agents that fail at the same moment therefore retry in lockstep. Only acquire, register, finish, chunks, secrets, cache, the 1 s CLI commands and the periodic loops add jitter.

## Configuration and gates

No flag, environment variable or experiment changes retry counts, strategies, classifiers or the 60 s control-plane timeout in this version. Settings that change reliability behaviour indirectly:

| Setting | Effect | Owner |
|---------|--------|-------|
| `ping_interval`, `heartbeat_interval`, `job_status_interval` in the register response | spacing of the periodic loops, which have no backoff of their own | [BK-AGENT-003](003-agent-lifecycle.md) |
| `--ping-mode` (`auto`, `poll-only`, `stream-only`) | whether a stream failure falls back to polling or ends the worker | [BK-AGENT-005](005-dispatch-streaming.md) |
| `--no-http2` | disables HTTP/2 and its PING-based dead-connection detection | [BK-AGENT-001](001-transport-and-conventions.md) |
| `--acquire-job`, `--reflect-exit-status` | enable acquire retries and the acquisition exit codes | [BK-AGENT-006](006-job-acquisition.md) |
| `BUILDKITE_CAPTURE_AGENT_ERRORS` | enables the single-attempt captured-error reports | [BK-AGENT-007](007-job-execution-lifecycle.md) |

## Open questions

- **Q-014-01:** Is exit code 28 (job locked) reachable from `agent start --acquire-job`? Client analysis shows `AgentWorker.Start` swallows `ErrJobLocked`, so a job that stays locked until retries run out leads to exit 0 after one ping. Whether that is intended, and what an orchestrator expects, is unknown.
- **Q-014-02:** Does the upstream server deduplicate replayed log chunks by `sequence`, replayed `annotate` calls with `append: true`, and replayed `start` calls? The client gives a handle for chunks only, and none for annotations.
- **Q-014-03:** Does the upstream server ever answer chunk uploads with 429? If so, every such chunk is lost, because the agent breaks on any 4xx for chunks.
- **Q-014-04:** How does the upstream server use `Buildkite-Timeout-Milliseconds`, given that the value reflects the context deadline (up to 1 h) rather than the 60 s the client actually waits?
- **Q-014-05:** Does the upstream server deduplicate `register` calls whose response was lost, or rely on reaping agents that never connect?
- **Q-014-06:** What does the upstream server do with captured-error `idempotency_key`, given that the agent never retries the call and generates a new key for each report?
- **Q-014-07:** Does the upstream server send `action` or `message` in non-2xx ping responses, as the stale comment at `agent/agent_worker_ping.go` L206-L209 suggests? The agent ignores such bodies (a client fact, see [Ping unrecoverable](#ping-unrecoverable)), so the answer affects only how the upstream server is interpreted, not compatibility.
- **Q-014-08:** What does the upstream server do with a job whose `start` failed (accepted, never started, never finished) or whose `finish` exhausted retries? The agent never reports either job again.
- **Q-014-09:** When an acquire succeeds on the server but the response is lost, does a repeated acquire by the same agent return the job (2xx) or 422? A 422 makes the agent exit 27 while holding the job.
