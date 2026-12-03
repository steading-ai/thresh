---
id: BK-AGENT-004
title: "Work Dispatch: HTTP Polling"
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/pings.go
    - api/client.go
    - api/retryable.go
    - api/agents.go
    - api/jobs.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_action.go
    - agent/agent_worker.go
    - agent/agent_worker_debouncer.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_heartbeat.go
    - agent/agent_pool.go
    - agent/baton.go
    - agent/idle_monitor.go
    - agent/agent_worker_test.go
    - agent/agent_worker_stop_test.go
    - agent/fake_api_server_test.go
    - agent/baton_test.go
    - core/client.go
    - clicommand/agent_start.go
    - internal/agenthttp/auth.go
    - internal/agenthttp/client.go
    - internal/agenthttp/do.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-005
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-004: Work Dispatch: HTTP Polling

## Summary

Polling is how an agent worker asks the control plane what to do next when it is not using the streaming ping RPC. The agent initiates every exchange: it sends `GET /ping` at a jittered interval, and the backend answers with an optional _action_ (`pause`, `disconnect`, or anything else, which means "carry on"), an optional log message, an optional job to run, an optional new endpoint, and optional replacement request headers. The agent never pings while it is running a job, and it runs at most one job per worker at a time.

This document owns the `dispatch.ping` operation and the _action semantics_ that polling and streaming share: once either transport produces an action, the same action loop in [`agent/agent_worker_action.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go) carries it out. The streaming transport, its keepalives and its health tracking belong to [BK-AGENT-005](005-dispatch-streaming.md); this document summarises only how the two transports hand control to each other.

Whether polling runs depends on the ping mode ([Configuration and gates](#configuration-and-gates)):

- **Client:** `poll-only` runs only the ping loop.
- **Client:** `auto` (the default) runs the ping loop and the streaming loop together, but the ping loop pings only while the streaming loop does not hold the shared baton. If the stream is healthy, the ping loop stays blocked and sends no pings at all.
- **Client:** `stream-only` never starts the ping loop, so `GET /ping` is never sent.

A backend that serves only HTTP polling must therefore support `dispatch.ping`, and it will also be contacted by agents in `auto` mode, which try streaming first. **Client:** In `auto` mode the debouncer holds the baton from the start, treating the stream as healthy, so an `auto` agent sends its first `GET /ping` only after the streaming loop has reported unhealthy or has ended. When the streaming loop ends, the debouncer returns and releases the baton ([`agent/agent_worker.go` L362-L367](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L362-L367), [`agent/agent_worker_debouncer.go` L36-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L36-L45), [L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L70), [L87-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L87-L91)). [BK-AGENT-005](005-dispatch-streaming.md) and [BK-AGENT-015](015-compatibility-and-capabilities.md) cover how an `auto` agent falls back.

The job a ping dispatches is accepted with `PUT /jobs/{id}/accept` (`job.accept`, [BK-AGENT-006](006-job-acquisition.md)) and then run ([BK-AGENT-007](007-job-execution-lifecycle.md)). Registration, which supplies `ping_interval`, and the final `POST /disconnect` belong to [BK-AGENT-003](003-agent-lifecycle.md). Credentials and the rules for rotating headers and endpoints belong to [BK-AGENT-002](002-authentication-and-credentials.md).

## Interaction sequences

### Idle polling and job dispatch

```mermaid
sequenceDiagram
    autonumber
    participant PL as Ping loop
    participant AL as Action loop
    participant S as Backend
    Note over PL: first iteration skips the ticker wait,<br/>but still waits a jitter in [0, interval)
    PL->>S: GET /ping
    S-->>PL: 200 {} (no action, no job)
    PL->>AL: actionMessage{action:"", jobID:""}
    AL-->>PL: close(errCh) (marked idle)
    Note over PL: wait for next tick, then jitter
    PL->>S: GET /ping
    S-->>PL: 200 {"job":{"id":"J1",...}}
    PL->>AL: actionMessage{jobID:"J1"}
    Note over PL: blocks on errCh. No pings while the job runs
    AL->>S: PUT /jobs/J1/accept (BK-AGENT-006)
    S-->>AL: 200 job
    Note over AL: job runs (BK-AGENT-007)
    AL-->>PL: close(errCh) (success)
    Note over PL: ticker reset, ticker wait skipped,<br/>jitter still applied
    PL->>S: GET /ping
    S-->>PL: 200 {}
```

### Pause, resume and disconnect

```mermaid
sequenceDiagram
    autonumber
    participant PL as Ping loop
    participant AL as Action loop
    participant S as Backend
    PL->>S: GET /ping
    S-->>PL: 200 {"action":"pause","message":"Paused by alice"}
    Note over PL: logs message. Any job in this response is dropped
    PL->>AL: action "pause"
    AL-->>PL: close(errCh) (paused, marked busy for idle monitor)
    PL->>S: GET /ping
    S-->>PL: 200 {"action":"pause"}
    PL->>AL: action "pause" (no change)
    PL->>S: GET /ping
    S-->>PL: 200 {} or {"action":"idle"} or any other non-pause action
    PL->>AL: action "" / "idle" / ...
    Note over AL: "Agent has resumed after being paused"
    PL->>S: GET /ping
    S-->>PL: 200 {"action":"disconnect"}
    PL->>AL: action "disconnect"
    Note over AL: returns without replying on errCh, closes stop channel
    Note over PL: unblocks on stop and exits
    Note over AL,S: worker then sends POST /disconnect (BK-AGENT-003)
```

### Endpoint switch sequence

```mermaid
sequenceDiagram
    autonumber
    participant W as Ping loop
    participant A as Old endpoint
    participant B as New endpoint
    W->>A: GET /ping
    A-->>W: 200 {"action":"idle","endpoint":"https://B/v3"}
    Note over W: endpoint differs from current, so build a new client<br/>(same token, copied request headers)
    W->>B: GET /ping (test ping, a real ping)
    alt test ping succeeds
        B-->>W: 200 {...}
        Note over W: adopt client B. The job comes from B's response,<br/>the action from A's response
    else test ping fails (any error)
        B--xW: error
        Note over W: warn and keep client A. A's job and action are used
    end
```

### Errors

```mermaid
sequenceDiagram
    autonumber
    participant PL as Ping loop
    participant AL as Action loop
    participant S as Backend
    PL->>S: GET /ping
    alt 429 or 5xx, undecodable 2xx body, or transport error
        S-->>PL: e.g. 503
        Note over PL: warn "failed to ping", no retry inside this tick
        PL->>AL: action "" (treated like an idle response)
        Note over AL: if paused: logs "Agent has resumed after being paused"
        Note over PL: next attempt at next tick plus jitter
    else other non-2xx (e.g. 401, 404, 422)
        S-->>PL: e.g. 401 {"message":"...","action":"disconnect"}
        Note over PL: body action ignored, errUnrecoverable returned
        Note over PL: ping loop exits (poll-only: worker stops with error)
    end
```

## State machines

### Ping loop

```mermaid
stateDiagram-v2
    [*] --> WaitTick
    WaitTick --> Jitter: tick, or skipWait token (first iteration, after a successful job)
    Jitter --> WaitBaton: uniform random delay in [0, ping_interval), cut short if a skipWait token is pending
    WaitBaton --> Pinging: baton acquired
    Pinging --> Exited: unrecoverable error
    Pinging --> Handoff: response, or recoverable error (action "")
    Handoff --> AwaitResult: action sent to action loop
    Handoff --> Exited: stop or context cancelled
    AwaitResult --> WaitTick: errCh closed with no job, or job error (baton released)
    AwaitResult --> WaitTick: job succeeded (ticker reset, skipWait token queued, baton released)
    WaitTick --> Exited: stop or context cancelled
    Jitter --> Exited: stop or context cancelled
    WaitBaton --> Exited: stop or context cancelled
    AwaitResult --> Exited: stop or context cancelled
    Exited --> [*]
```

### Action loop

The action loop is shared by polling and streaming. `ranJob`, `paused` and `exitWhenNotPaused` are its state variables ([L33-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L33-L35)). In the diagram, "other" means any action string other than `pause` and `disconnect`, including `""`.

```mermaid
stateDiagram-v2
    [*] --> Ready
    Ready --> Paused: pause (idle monitor marks busy)
    Paused --> Paused: pause
    Paused --> Paused: max uptime reached (exitWhenNotPaused = true)
    Paused --> Exited: other while exitWhenNotPaused (no "resumed" log)
    Paused --> Ready: other, exitWhenNotPaused false (logs resumed, then evaluated as below)
    Ready --> Exited: disconnect
    Paused --> Exited: disconnect
    Ready --> Exited: other in acquire-job mode (any job ignored)
    Ready --> Exited: other after a job in disconnect-after-job mode (any job ignored)
    Ready --> Ready: other with no job (idle monitor marks idle)
    Ready --> RunningJob: other with a job ID
    RunningJob --> Ready: accept or run returned (ranJob = true only on success)
    Ready --> Exited: max uptime reached, idle monitor exit, stop, context cancelled (checked only between actions)
    Exited --> [*]
```

`exitWhenNotPaused` is set only while paused, when max uptime is reached ([L84-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L84-L91)). It is checked _before_ the pause is cleared, so a deferred uptime exit happens on the first non-pause action without logging "resumed" ([L135-L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L135-L143)). Otherwise, leaving `Paused` is not a separate step: the same message that ends the pause is then evaluated for the remaining exit conditions, idleness and a job ([L145-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L145-L192)).

## Operations

### dispatch.ping

#### Method, path and credential

- **Client:** `GET {endpoint}/ping`. The path is joined onto the current endpoint with exactly one `/` ([`api/pings.go` L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L16), [`api/client.go` L547-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L547-L549)). The endpoint starts as the one returned by registration, or the configured one if registration returned none, and changes after an [endpoint switch](#endpoint-switch) ([`agent/agent_worker.go` L208-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L208-L209), [`api/client.go` L178-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L178-L195)).
- **Client:** The credential is the agent access token from registration, sent as `Authorization: Token <access_token>` by the HTTP client's transport, not by `newRequest` ([`internal/agenthttp/auth.go` L56-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L56-L57), [`internal/agenthttp/client.go` L40-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L40-L57), [`api/client.go` L105-L106](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L105-L106)). See [BK-AGENT-002](002-authentication-and-credentials.md).

#### Request

- **Client:** There is no body, no query string and no `Content-Type` ([`api/pings.go` L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L16), [`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)).
- **Client:** The headers are `User-Agent`, `Accept: application/json`, `Authorization`, and every stored `Buildkite-*` request header, whether it came from the environment, registration or an earlier ping ([`api/client.go` L275-L297](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L275-L297)). `Buildkite-Timeout-Milliseconds` is sent only when the request context has a deadline. The ping loop sets no deadline of its own, and the HTTP client's whole-request timeout (60 s by default, [`internal/agenthttp/client.go` L14-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L14-L22)) is not a context deadline. The general header rules are in [BK-AGENT-001](001-transport-and-conventions.md).

#### Response handling in the API client

[`api.(*Client).Ping`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L15-L31) calls `doRequest` with a fresh `*Ping`, then returns `nil, resp, err` on _any_ error. It stores request headers only on success.

- **Client:** `doRequest` calls `checkResponse` _before_ decoding. For a non-2xx status it returns straight away with an `*ErrorResponse`, and the body is decoded only into that error's `message` field, never into `Ping` ([`api/client.go` L361-L365](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L361-L365), [L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523)). `Ping` therefore returns `ping == nil` for every non-2xx response.
- **Client:** A 2xx body that is not a single decodable JSON value produces an `*UndecodableResponseError` ([`api/client.go` L377-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L377-L382)). This includes an empty body, `204 No Content`, HTML, and JSON whose field types do not match, such as a string where a job field expects an integer. That error is classified as retryable ([`api/retryable.go` L50-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L50-L57)).
- **Client (observed in a local experiment):** A Go program built against the baseline checkout (`replace github.com/buildkite/agent/v4 => <checkout>`, Go 1.27.4) called `api.NewClient(...).Ping` against an `httptest.Server` returning one fixed response per case, then printed the returned `ping`, the status, the error, `api.IsRetryableStatus(resp)` and `api.IsRetryableError(err)`. The results:
  - 200 with an empty body: `ping == nil`, error `200 OK: could not decode response body (content-type "application/json"): EOF`, retryable error.
  - 204 with no body: `ping == nil`, error `204 No Content: could not decode response body: EOF`, retryable error.
  - 200 with `text/html` body `<html>proxy</html>`: `ping == nil`, retryable error.
  - 200 with `{"job":{"id":"j","priority":"high"}}`: `ping == nil`, error `cannot unmarshal string into Go struct field Ping.job.priority of type int`, retryable error.
  - 200 with `{"action":"weird","extra":1,"job":{"id":"j1","zzz":true}}`: decoded without error.
  - 200 with `{}` and with `{"job":null}`: decoded, `Job == nil`.
  - 401 and 422 with `{"action":"disconnect","message":"bye"}`: `ping == nil`, error ending `: bye`, neither retryable status nor retryable error.
  - 503 with `text/html`: `ping == nil`, retryable status.
- **Client:** Unknown top-level and job fields are ignored, and trailing data after the first JSON value is not read ([Wire format](#wire-format)).
- **Client:** The response `Content-Type` is not checked before a 2xx body is decoded. The only `Content-Type` check in `doRequest` looks at the _request_ header, for msgpack ([`api/client.go` L367-L383](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L367-L383)). A 2xx JSON body is decoded whatever `Content-Type` it carries. The response `Content-Type` only decides whether an undecodable or non-2xx body is quoted in the error ([BK-AGENT-001](001-transport-and-conventions.md)).

#### Response handling in the worker

[`AgentWorker.Ping`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L204-L275) turns the API result into `(jobID, action, err)`:

1. **Client:** If `ping != nil`, it logs a non-empty `message` at info level, copies `action`, and logs "Buildkite requested that the agent stop" when the action is `disconnect` ([L211-L221](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L211-L221)).
2. **Client:** If there was an error, it returns an `errUnrecoverable` when `resp != nil && !IsRetryableStatus(resp) && !IsRetryableError(err)`. Otherwise it returns a wrapped `failed to ping: … (last successful was …)` error. In both cases `jobID` is `""` and `action` is whatever step 1 set ([L223-L244](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L223-L244)).
3. **Client:** On success it records the time of the last successful ping. That time is used only in log messages and on the local status page ([L246-L249](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L246-L249), [`agent/agent_worker.go` L241-L260](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L241-L260)).
4. **Client:** If needed, it performs the [endpoint switch](#endpoint-switch) ([L251-L266](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L266)).
5. **Client:** It returns `jobID = ""` if `job` is absent or null, or if `action == "pause"`. Otherwise it returns `ping.Job.ID` ([L268-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L268-L274)). A job object with an empty or missing `id` is therefore treated as no job.

##### The "disconnect in a non-2xx response" comment does not hold

The comment at [`agent/agent_worker_ping.go` L206-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L206-L209) and [L224-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L224-L226) says the backend "can (and does) send disconnect actions in responses with non-retryable statuses", and that the code checks the decoded ping before handling the error for that reason. At the baseline, `ping` is always `nil` when `pingErr != nil`, as shown above, so the `if ping != nil` block never runs for an error response. The consequences:

- **Client:** An `action` (or `job`, `endpoint`, `request_headers`) in a non-2xx body is ignored. Its `message` field is not logged as a ping message, but it does appear inside the error text, because `ErrorResponse` decodes `message`.
- **Client:** A non-retryable 4xx stops the ping loop through the unrecoverable-error path, whatever the body says. The outcome in `poll-only` mode is close to a disconnect action: the worker stops and then sends `POST /disconnect`. The differences are that `Start` returns an error instead of `nil`, and the stop message is logged at error level.
- **Client:** A retryable status (429, 5xx) with `{"action":"disconnect"}` in the body does **not** disconnect the agent. It is a failed ping, and it is handled as `action ""` (see the next section).

**Client (observed in a local experiment):** A Go program built against the baseline checkout ran `agent.NewAgentWorker(...).Start` with `PingMode: poll-only`, `PingInterval: 1` and a nil idle monitor, against an `httptest.Server` whose `/ping` answered, in order: `{"action":"pause"}`; 503 `{"message":"down"}`; `{"action":"pause"}`; `{"action":"resume"}`; then 401 `{"action":"disconnect","message":"go away"}`. Other paths returned `{}`. The final 401 produced `Ping failed with unrecoverable status: 401 Unauthorized, mesage: "GET …/ping: 401 Unauthorized: go away"`, `Start` returned that error, and "Buildkite requested that the agent stop" was never logged. **Client:** a `disconnect` action is honoured only if it arrives in a 2xx response with a decodable body. The same action in a non-2xx body is ignored ([`api/pings.go` L22-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L22-L25), [`agent/agent_worker_ping.go` L211](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L211)). **Server (required):** a server that wants an agent to stop cleanly MUST send `disconnect` in a 2xx ping response ([BK-AGENT-002](002-authentication-and-credentials.md#credential-invalidation-as-seen-by-the-client)). See also [Q-004-02](#open-questions).

#### Status-code contract and the agent's reaction

| Response | Classification | Agent reaction |
|----------|----------------|----------------|
| 2xx, decodable JSON | success | Process `message`, `action`, `endpoint`, `request_headers` and `job` as described above. |
| 2xx, empty or undecodable body (including 204) | recoverable (`IsRetryableError`) | Warn, then forward action `""` with no job. |
| 429, or any status ≥ 500 | recoverable (`IsRetryableStatus`, [`api/retryable.go` L30-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L30-L39)) | Warn, then forward action `""` with no job. `Retry-After` is not read. |
| Any other non-2xx, such as 400, 401, 403, 404, 422, or a 3xx the HTTP client did not follow | unrecoverable (`errUnrecoverable`) | Log at error level. The ping loop returns the error ([L134-L141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L134-L141)). |
| No response (transport error, timeout, TLS failure, DNS) | always recoverable, because `resp == nil` short-circuits the unrecoverable check | Warn, then forward action `""` with no job. |

- **Client:** One quirk: `IsRetryableError` matches error-string suffixes such as `EOF`, `connection refused` and `connection reset by peer` ([`api/retryable.go` L15-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L15-L26), [L77-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L77-L82)). When the body parsed as JSON or its `Content-Type` is JSON, the `ErrorResponse` string ends with the server's `message`. Otherwise it ends with a quoted snippet of the non-JSON body ([`api/client.go` L400-L414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L400-L414)). So a 4xx whose `message`, or whose quoted non-JSON snippet, ends in one of those suffixes is treated as recoverable.
- **Client:** The ping has no retry of its own. `agenthttp.Do` does not retry ([`internal/agenthttp/do.go` L18-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L18-L55)), and nothing wraps `Ping` in a retrier. A failed ping is simply followed by the next scheduled ping (next tick plus jitter). There is no backoff, so a backend that is down keeps receiving pings about once per `ping_interval` per worker.
- **Client:** A failed ping that is not unrecoverable is _still forwarded to the action loop as action `""` with no job_ ([L144-L162](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L144-L162)). The action loop cannot tell it apart from a successful idle response, so a transient failure:
  - ends a pause. The agent logs "Agent has resumed after being paused" and the idle monitor marks it idle.
  - makes an `acquire-job` agent exit, even if it was paused.
  - makes a `disconnect-after-job` agent that has already run its job exit.
  - triggers the exit deferred by `exitWhenNotPaused`.

  **Client (observed in a local experiment):** In the worker experiment described under [The "disconnect in a non-2xx response" comment does not hold](#the-disconnect-in-a-non-2xx-response-comment-does-not-hold), the `pause` response followed by the 503 logged "Agent has been paused", then `failed to ping: … 503 Service Unavailable: down`, then "Agent has resumed after being paused". The streaming side behaves differently: an unknown stream message or a keepalive does not end a pause ([`agent/agent_worker_test.go` L1396-L1495](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1396-L1495)). See [Q-004-06](#open-questions). **Client:** A paused polling agent therefore stays paused only while its pings keep succeeding with `pause`.
- **Client:** What an unrecoverable ping error does to the worker depends on the ping mode. The ping loop returning closes its action channel. The action loop exits only when _all_ of its source channels have closed, or on stop or disconnect ([`agent/agent_worker_action.go` L37-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L37-L42), [L56-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L56-L62)). The ping loop does not call `internalStop`.
  - In `poll-only` mode, the worker stops and `Start` returns the unrecoverable error ([`agent/agent_worker.go` L391-L400](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L391-L400)). See also [`TestAgentWorker_UnrecoverableErrorInPing`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L981-L1028), which passes `AgentWorkerConfig{}`, so `PingMode` is `""`, which is treated as auto ([`agent/agent_worker.go` L363](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L363)). Its fake server registers no streaming route. That the streaming loop has therefore already ended when the ping fails is an inference from that setup, not something the test asserts.
  - In `auto` mode, if the streaming loop is still running, the worker carries on with streaming only, and no further pings are sent. The error is not lost: `Start` joins every loop's error, so it is returned when the worker finally stops ([`agent/agent_worker.go` L391-L400](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L391-L400)). An unrecoverable _heartbeat_ error, by contrast, stops everything ([`agent/agent_worker_heartbeat.go` L23-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L23-L29)). See [Q-004-07](#open-questions).

  The retry and backoff vocabulary used here is shared across operations and is defined in [BK-AGENT-014](014-error-handling-and-reliability.md).

#### Actions

The client compares `action` as an exact, case-sensitive string. Only two values have their own behaviour ([`agent/agent_worker_action.go` L110-L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L110-L132)):

| `action` | Agent behaviour |
|----------|-----------------|
| `disconnect` | The action loop returns at once and closes the worker's stop channel, so the other loops exit and the worker sends `POST /disconnect` ([BK-AGENT-003](003-agent-lifecycle.md)). Any job in the same response is never accepted. This takes priority over every other condition, including a pause. |
| `pause` | Sets `paused`, logs "Agent has been paused" on the transition, and marks the worker busy for the idle monitor, so a paused agent does not count as idle for `disconnect-after-idle-timeout` ([L115-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L115-L131)). A job in the same response is dropped before it reaches the action loop. Exits for acquire-job, disconnect-after-job and max uptime are put off while paused. |
| anything else, including `""` (absent), `idle`, `resume` or an unknown value | Treated as "not paused". Evaluated in order: exit if `exitWhenNotPaused` (set only by max uptime while paused); otherwise, if paused, log "resumed" and clear the pause; then exit if in acquire-job mode; exit if in disconnect-after-job mode and a job has already run; otherwise mark idle if there is no job, or accept and run the job ([L134-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L134-L192)). |

- **Client:** Unknown action values are not rejected or logged as unknown. They behave exactly like `""`, apart from appearing as a label value on the `pingActions` metric ([L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L105)).
- **Server (inferred):** The tests' fake backend sends `idle` for "no work" ([`agent/agent_worker_test.go` L690](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L690)), and the streaming code calls its `Resume` message "a.k.a. idle" ([`agent/agent_worker_streaming.go` L253](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L253)). This suggests the production vocabulary is `idle`, `pause` and `disconnect`. A compatible backend can send `""`/absent or `idle` interchangeably. See [Q-004-01](#open-questions).
- **Client:** The action and the job are independent fields. **Server (required):** to dispatch a job, a backend MUST send a 2xx response whose `job.id` is non-empty and whose `action` is neither `pause` nor `disconnect`, and whose `endpoint` is empty or equal to the agent's current endpoint. Otherwise the job comes from the test ping to the new endpoint ([Endpoint switch](#endpoint-switch)).

#### Job dispatch semantics

- **Client:** `job.id` is the only job field the polling path consumes ([`agent/agent_worker_ping.go` L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L274)). The agent then fetches the full job with `PUT /jobs/{id}/accept` and runs the job returned by _that_ call ([`agent/agent_worker_action.go` L197-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L197-L238)). Nothing else in the ping's `job` object is read. However, the whole object is decoded into `api.Job` ([`api/jobs.go` L13-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L13-L36)), so a type mismatch in any job field makes the entire ping undecodable. **Server (required):** if a ping includes more than `id` in `job`, those fields MUST decode as the job schema in [BK-AGENT-006](006-job-acquisition.md). A minimal `{"job":{"id":"…"}}` is enough.
- **Client:** A worker runs one job at a time. The ping loop blocks on the action's `errCh` until the action loop closes it, which happens only after `AcceptAndRunJob` returns ([`agent/agent_worker_ping.go` L164-L199](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L164-L199), [`agent/agent_worker_action.go` L176-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L192)). **No ping is sent while a job is being accepted or run.** In `auto` mode the ping loop also keeps the baton for the whole job ([L104-L119](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L104-L119)). As a second guard, `RunJob` refuses to start if a job runner is already set ([`agent/agent_worker.go` L587-L589](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L587-L589)). Spawning several workers gives several independent sessions, each with its own ping loop ([BK-AGENT-003](003-agent-lifecycle.md)).
- **Client:** Accept is retried up to 30 times at a constant 5 s while `api.IsRetryableError` holds. Any other error breaks the loop at once ([`agent/agent_worker_action.go` L207-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L207-L228)). The status-based classification and its consequences belong to [BK-AGENT-006](006-job-acquisition.md). For dispatch, what matters is that a failed accept or run is sent back on `errCh`, and the ping loop then returns without skipping the ticker, so the next ping waits a full tick plus jitter ([`agent/agent_worker_ping.go` L166-L171](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L166-L171), [`agent/agent_worker_action.go` L177-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L177-L189)). If the worker is stopping, the action loop does not block trying to report the error ([`agent/agent_worker_stop_test.go` L246-L330](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_stop_test.go#L246-L330)).
- **Client:** In `acquire-job` mode the job is acquired and run _before_ the dispatch loops start ([`agent/agent_worker.go` L295-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L318)). The loops run only to find out whether the agent is paused. The first non-pause action makes the worker exit, and a dispatched job is logged as an error and ignored ([`agent/agent_worker_action.go` L145-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L145-L153)). Such agents register with `ignore_in_dispatches: true` ([`clicommand/agent_start.go` L1354-L1357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1354-L1357)). See [`TestAgentWorker_Start_AcquireJob_Pause_Unpause`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L344-L424).
- **Client:** In `disconnect-after-job` mode, the job is finished with `ignore_agent_in_dispatches: true` ([`agent/agent_worker_action.go` L230-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L230-L238), [BK-AGENT-007](007-job-execution-lifecycle.md)). The next non-pause action makes the worker exit, and a dispatched job is logged and ignored ([L155-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L155-L163)). Because a successful job skips the ticker wait, that next ping is prompt (within one jitter). A `pause` returned by it keeps the agent alive until resumed ([`TestAgentWorker_DisconnectAfterJob_Start_Pause_Unpause`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L426-L516)).
- **Server (required):** A backend MUST NOT rely on the agent accepting a job that it put in a response with `action: "pause"` or `action: "disconnect"`, in a response to an `acquire-job` agent, or in a response to a `disconnect-after-job` agent that has already run a job. The client drops all of these.
- **Server (inferred):** Dispatching in a ping appears to reserve the job for that agent until accepted. The test backend moves a job to `assigned` when it is offered to an agent, and accepts only from `assigned` ([`agent/fake_api_server_test.go` L186-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L186-L193), [L268-L273](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L268-L273)), and the accept comment expects a rejected accept to be followed by a re-ping ([`agent/agent_worker_action.go` L204-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L204-L206)). That is a test double, not the production server, and other designs, such as first-accept-wins without a reservation, would satisfy the client equally well. See [Q-004-03](#open-questions).
- **Client:** The client has several paths on which a dispatched job is never accepted: a disconnect or pause in the same response, the mode-specific ignores above, an endpoint switch replacing the response, an accept that fails, or a worker stopping between ping and accept. Nothing in the client says what the server does with such a job. See [Q-004-03](#open-questions).
- **Client:** An agent cannot receive a dispatch while it is running a job, because it does not ping during a job. The debouncer comment states that "the backend should never try to dispatch more jobs before the existing ones have run" ([`agent/agent_worker_debouncer.go` L52-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L52-L55)).

#### Request headers

- **Client:** `request_headers` is tagged `omitzero` ([`api/pings.go` L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L11)). On decode, an absent field or JSON `null` leaves the map `nil`, which means "unchanged". An object, including `{}`, replaces the stored set ([`api/client.go` L197-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L228)).
- **Client:** Only keys that start with `Buildkite-` (case-sensitive, before canonicalisation) are kept. The rest are dropped without a message. Replacing the set also discards headers that came from `BUILDKITE_REQUEST_HEADER_*` environment variables ([`api/client.go` L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155)).
- **Client:** Headers are applied only on a successful ping, and they take effect from the next request onwards. The client is shared with the job runner, so in-flight job API calls also pick them up.

The test [`TestAgentWorker_UpdateRequestHeadersDuringPing`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L897-L979) checks set, then unchanged, then cleared-by-`{}`.

**Client (observed in a local experiment):** One `api.Client` sent five pings to an `httptest.Server` that answered, in order: `{"request_headers":{"Buildkite-X":"1","Other":"no"}}`, `{"request_headers":null}`, `{}`, `{"request_headers":{}}`, `{}`. The server saw `Buildkite-X` absent on request 0, `1` on requests 1 to 3, and absent on request 4. `Other` was never sent. The lifecycle of these headers, and their interaction with streaming (a change restarts the stream), belong to [BK-AGENT-002](002-authentication-and-credentials.md) and [BK-AGENT-005](005-dispatch-streaming.md).

#### Endpoint switch

[`agent/agent_worker_ping.go` L251-L266](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L266):

- **Client:** The switch is triggered when `endpoint` is non-empty and differs, as an exact string, from the worker's current endpoint, which starts as the registration response's `endpoint`. There is no normalisation, so a trailing slash counts as a difference. If registration returned no `endpoint`, any non-empty ping `endpoint` triggers a switch attempt, even one equal to the configured endpoint.
- **Client:** The new client has the same token and configuration with the endpoint replaced, and a copy of the request headers as they stand after this ping's `request_headers` were applied ([`api/client.go` L157-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L157-L163), [L237-L247](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L237-L247)).
- **Client:** The agent sends a test `GET /ping` through the new client straight away, with no jitter. The new endpoint sees this as an ordinary ping ([`TestAgentWorker_UpdateEndpointDuringPing`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L668-L753) expects the ping sequence `A, A, B, B`).
  - **On success:** the worker adopts the new client and endpoint and _replaces the ping with the test ping's response_. The job comes from the new endpoint's response, but `action` was already taken from the _original_ response and is not re-read. The new response's `message` is not logged, and its `endpoint` is not acted on until the following ping. Its `request_headers` are applied to the new client.
  - **Consequences of the original action being kept:** the test ping is sent whenever `endpoint` differs, even when the original action is `pause` or `disconnect`. If the original action is `pause`, a job in the new endpoint's response is dropped, because the pause check uses the original action ([L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L270)). If it is `disconnect`, the action loop exits without accepting that job. Conversely, a `pause` or `disconnect` in the test-ping response is ignored. If the original action was `""` or `idle` and the new endpoint answers `{"action":"pause","job":{"id":"J"}}`, the agent still runs J. Only the new response's `job` and `request_headers` take effect.
  - **On failure:** any error, including a 4xx, is logged as a warning, and the switch is ignored. The original response's job and action are used. The switch is attempted again on the next ping that carries `endpoint` ([`TestAgentWorker_UpdateEndpointDuringPing_FailAndRevert`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L755-L829)).
- **Client:** After a successful switch, the worker's `apiClient` field is replaced. Accept, job runs, heartbeats, later stream connections and the graceful-stop report all read that field. The switch replaces only `AgentWorker.apiClient` ([`agent/agent_worker_ping.go` L252-L264](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L252-L264)). The `core.Client` built at worker creation is left unchanged and keeps the registration-time client. Connect, AcquireJob and Disconnect all go through it ([`agent/agent_worker.go` L208-L229](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L208-L229), [L476](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L476), [L538](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L538), [L611](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L611), [`core/client.go` L184-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L184-L190)). Connect and AcquireJob run before any ping, so after a switch only `POST /disconnect` still goes to the old endpoint. The server-side consequence is stated once, in [BK-AGENT-003 `agent.disconnect`](003-agent-lifecycle.md#agentdisconnect) (Q-003-10). The field is also written by the ping loop without synchronisation while other goroutines read it, so other loops pick up the change at their next read.
- **Client:** A job included alongside a successful endpoint change is dropped by the agent, and the job in the new endpoint's response is used instead. See [Q-004-04](#open-questions).

#### Timing

[`agent/agent_worker_ping.go` L14-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L14-L90):

- **Client:** `interval = ping_interval` seconds from the registration response ([`api/agents.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L29)), read once when the ping loop starts. A ping response cannot change it.
- **Client:** Each iteration waits for (a) a tick of a `time.Ticker` with period `interval`, or a pending skip token, then (b) a uniform random jitter in `[0, interval)` (`rand.N`), and then (c) the baton. Only then does it ping.
- **Client:** The first iteration has a skip token, so it skips the ticker wait but _still applies the jitter_ ("One buffered value won't skip the jitter", [L38-L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L38-L40)). The first ping arrives a random time between 0 and `interval` after the loop starts. The jitter `select` also accepts a pending skip token ([L68-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L68-L72)). Normally the ticker `select` has already consumed the token. If a tick wins that `select` while a token is pending, the token is consumed during the jitter instead, and the jitter is cut short.
- **Client:** After a job that was accepted and ran without an agent-side error, the loop resets the ticker and queues a skip token ([L177-L191](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L177-L191)). The next ping follows after only a jitter, and the reset means the ping after _that_ waits at least a full interval. Errors returned from accept or run do not trigger the skip.
- **Client:** Go's ticker drops ticks for slow receivers ([`time.NewTicker`](https://pkg.go.dev/time#NewTicker)). Ticks keep coming while a ping or jitter is in progress, so in steady idle polling consecutive pings are between about 0 and 2 × `interval` apart, averaging about one per `interval`.
- **Client (observed in a local experiment):** In the worker experiment described under [The "disconnect in a non-2xx response" comment does not hold](#the-disconnect-in-a-non-2xx-response-comment-does-not-hold), with `ping_interval: 1`, the server received pings at t ≈ 0.92 s, 1.01 s, 2.68 s, 3.19 s and 4.42 s after it started. These are single-run timings that illustrate the jitter, not bounds.
- **Client:** When the ping loop gets the baton after waiting for it (an `auto` hand-over from streaming), it pings at once. The tick and jitter were spent before it began waiting for the baton.
- **Server (required):** `ping_interval` MUST be a positive integer for any agent that may run the ping loop (`auto` or `poll-only`). The client does no validation, and both `time.NewTicker` and `rand.N` panic on a non-positive duration ([`time.NewTicker`](https://pkg.go.dev/time#NewTicker), [`math/rand/v2.N`](https://pkg.go.dev/math/rand/v2#N)). Registration is otherwise covered in [BK-AGENT-003](003-agent-lifecycle.md).

#### Arbitration with streaming (summary)

[`agent/baton.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/baton.go) is a mutex built on a channel, so it can be used in a `select`. The two holders are `ping` (the ping loop) and `debouncer` (the streaming side) ([`agent/agent_worker.go` L642-L645](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L642-L645)).

- **Client:** In `auto` mode, the debouncer takes the baton before the loops start ([`agent/agent_worker.go` L362-L367](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L362-L367)), so polling is blocked from the start. The debouncer gives the baton up when the stream reports unhealthy, deferring this until any action in progress has finished. It takes the baton back whenever the stream is healthy and the baton is free ([`agent/agent_worker_debouncer.go` L81-L106](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L81-L106), [L146-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L146-L156)).
- **Client:** The ping loop holds the baton for one ping and its action only, which may include a whole job. It then releases the baton. In the window before its next ping, a healthy stream can take the baton back. This makes streaming the preferred transport.
- **Client:** If the streaming loop ends with an unrecoverable error in `auto` mode, the worker "permanently" falls back to polling, and the error is not treated as a worker failure ([`agent/agent_worker.go` L335-L356](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L335-L356); [`TestAgentWorker_Streaming_UnrecoverableError_Fallback`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1763-L1813), [`…_RecoverableError_Fallback_Resume`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1815-L1870)).
- **Client:** In `poll-only` mode the debouncer channel is set to `nil`, so the baton is never contended. In `stream-only` mode the ping-loop channel is set to `nil` and the ping loop never runs ([`agent/agent_worker.go` L368-L376](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L368-L376)).
- **Client:** Both transports feed the one action loop, so an agent in `auto` mode never runs two jobs at once. The baton is held across a job by whichever side dispatched it. [`TestBaton_NoDroppedBatonDeadlock`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/baton_test.go#L10-L43) checks that hand-over between two actors cannot deadlock.

Health detection, keepalives, reconnection backoff and debouncing belong to [BK-AGENT-005](005-dispatch-streaming.md).

#### Action loop exits and idle tracking

[`agent/agent_worker_action.go` L14-L194](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L14-L194):

- **Client:** The action loop exits when any of the following happens: a `disconnect` action; stop or context cancellation; both action sources closed; `disconnect-after-uptime` elapsed while not paused, or the first non-pause action after it elapsed while paused ([L84-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L84-L93)); the idle monitor declaring that every worker has been idle for `disconnect-after-idle-timeout` ([L95-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L95-L99), [`agent/idle_monitor.go` L93-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/idle_monitor.go#L93-L115)); or the acquire-job and disconnect-after-job conditions above. On exit it always closes the worker's stop channel ([L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L20)). The worker then disconnects ([`agent/agent_pool.go` L124-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L124-L130)).
- **Client:** The uptime and idle-timeout exits, like stop, are noticed only when the action loop is waiting in its `select` ([L55-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L55-L100)). While `AcceptAndRunJob` is running ([L177](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L177)), neither fires, so neither interrupts a running job. They take effect after it.
- **Client:** On a `disconnect` action the action loop deliberately does not reply on `errCh`. The ping loop is released by the stop channel instead ([L107-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L107-L113)).
- **Client:** Idle-monitor marking:
  - `pause` marks the worker busy.
  - A non-pause action with no job marks it idle. Idleness is counted from the first idle mark after the worker was last busy.
  - A job marks it busy for the duration of `AcceptAndRunJob`, then idle ([L200-L202](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L200-L202)).

  A worker that never pings successfully is still marked idle, because failed pings are forwarded as action `""`. A worker that has exited is marked dead ([`agent/agent_pool.go` L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L115)). The timing of disconnect-after-uptime is tested in [`TestAgentWorker_DisconnectAfterUptime`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L518-L601).
- **Client:** Graceful and ungraceful stop close the stop channel. A ping loop waiting on a job's `errCh` exits immediately, but the action loop finishes the current job first (graceful) or cancels it (ungraceful) ([`agent/agent_worker.go` L426-L471](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L426-L471); see [BK-AGENT-003](003-agent-lifecycle.md)).

#### Ping as liveness

- **Client:** A polling worker that is idle or paused pings about once per `ping_interval`. While it runs a job, or (in `auto` mode) while its stream is healthy, it sends no pings. Heartbeats run independently on their own interval throughout ([`agent/agent_worker.go` L279-L293](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L279-L293), [BK-AGENT-003](003-agent-lifecycle.md)).
- **Client:** The signals the agent emits by state are: idle or paused while polling sends pings and heartbeats; running a job sends heartbeats and job API calls ([BK-AGENT-007](007-job-execution-lifecycle.md)), but no pings; `auto` with a healthy stream keeps the stream open and sends heartbeats, but no pings. See [Q-004-05](#open-questions).

#### Idempotency and ordering

- **Client:** `GET /ping` is never repeated within an iteration, except for the one test ping to a new endpoint. A ping response is acted on exactly once, and a lost response is never replayed. The next ping is a fresh request.
- **Client:** A ping response can be lost after the server has produced it, through a transport error after the server wrote it or an undecodable body. The agent never replays it: its next ping is a fresh request, and a job in the lost response is never accepted. See [Q-004-03](#open-questions).

## Wire format

### Request

`GET /ping` has no body. Headers are listed in [Request](#request).

### Response body (2xx)

A single JSON object, decoded into `api.Ping` ([`api/pings.go` L6-L12](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L6-L12)). Unknown fields are ignored.

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `action` | string | optional (`omitempty`) | `""` | `disconnect` and `pause` have their own behaviour. Every other value, including `""`, means "not paused". Case-sensitive. |
| `message` | string | optional | `""` | Logged at info level when non-empty, on every response that carries it. Not logged for the test-ping response after a successful endpoint switch. |
| `job` | object or `null` | optional (pointer, `omitempty`) | `null` | Only `id` is used. Decoded as `api.Job` ([BK-AGENT-006](006-job-acquisition.md)), so the types of any fields present must match that schema. A missing or empty `id` means no job. Ignored when `action` is `pause`. |
| `endpoint` | string | optional | `""` | A non-empty value different from the current endpoint triggers an [endpoint switch](#endpoint-switch). |
| `request_headers` | object of string to string, or `null` | optional (`omitzero`) | `null` | `null` or absent: unchanged. Object: replaces the whole set; `{}` clears it. Only `Buildkite-*` keys are kept. |

Idle (all equivalent for the client):

```json
{}
```

```json
{ "action": "idle" }
```

Dispatch a job:

```json
{ "job": { "id": "0190abcd-1234-7000-8000-000000000001" } }
```

Pause with a message (any `job` here would be dropped):

```json
{ "action": "pause", "message": "Agent paused by an administrator" }
```

Disconnect:

```json
{ "action": "disconnect", "message": "Agent stop requested" }
```

Move to a new endpoint and rotate request headers:

```json
{
  "action": "idle",
  "endpoint": "https://agent-edge.example.com/v3",
  "request_headers": { "Buildkite-Routing": "cell-7" }
}
```

### Error responses

A non-2xx body is read only for `message` ([BK-AGENT-001](001-transport-and-conventions.md)). The other ping fields are ignored, as explained in [The "disconnect in a non-2xx response" comment does not hold](#the-disconnect-in-a-non-2xx-response-comment-does-not-hold).

```json
{ "message": "Agent not found" }
```

## Configuration and gates

| Setting | Source | Effect on polling |
|---------|--------|-------------------|
| `--ping-mode` / `BUILDKITE_AGENT_PING_MODE` | [`clicommand/agent_start.go` L797-L802](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L797-L802), validated at [L911-L918](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L911-L918) | `auto` (default): poll only while streaming is unhealthy or has failed. `poll-only`: always poll. `ping-only` is accepted and treated as `poll-only`. `stream-only`: never poll. |
| `ping_interval` | registration response ([BK-AGENT-003](003-agent-lifecycle.md)) | Ticker period and jitter window. Must be positive. |
| `--acquire-job` | CLI | The job is acquired before polling. Polling continues only until the first non-pause action, and dispatched jobs are ignored. |
| `--disconnect-after-job` | CLI | The worker exits on the first non-pause action after a successful job. Dispatched jobs at that point are ignored. |
| `--disconnect-after-idle-timeout` | CLI | Idle-monitor exit. Pause counts as busy, and every non-pause response with no job, including a failed ping, counts as idle. |
| `--disconnect-after-uptime` | CLI | Exit after the uptime elapses, put off while paused. |
| `streaming-pings` feature | registration `features` ([`clicommand/agent_start.go` L254-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L254-L258)) | Advertised only when the endpoint host is `agent-edge.buildkite.com` and the mode is not `poll-only`. The streaming loop runs in `auto` mode whether or not this is advertised ([BK-AGENT-005](005-dispatch-streaming.md), [BK-AGENT-015](015-compatibility-and-capabilities.md)). |

## Open questions

- **Q-004-01:** Which action strings does the production backend send for "no work" and "resume": `""`, `idle`, `resume`, or several? The client treats all of them the same. Only `idle` appears in upstream tests.
- **Q-004-02:** Does the production backend send `action: "disconnect"` in non-2xx ping responses, as the comment in `agent/agent_worker_ping.go` claims? At the baseline the client ignores the body of such responses. A disconnect sent with a 429 or 5xx status does not disconnect the agent, and one sent with another 4xx stops the worker only as an unrecoverable error.
- **Q-004-03:** Does putting a job in a ping response reserve it for that agent before `job.accept`? If so, how and when is a reservation that is never accepted released (timeout, the agent's next ping without accepting, heartbeat loss, disconnect)? And can the same job be offered again on the next ping?
- **Q-004-04:** When a backend sends `endpoint` and `job` in the same response, does it expect the job to be dispatched again from the new endpoint? A successful switch drops the original job.
- **Q-004-05:** Does the backend use ping recency as a liveness or "lost agent" signal, and how does that combine with heartbeats, given that polling agents do not ping during jobs and streaming agents in `auto` mode do not ping at all?
- **Q-004-06:** Is it intended that a recoverable ping failure (429, 5xx, transport error, undecodable body) is forwarded as action `""`? This ends a pause, makes `acquire-job` and post-job `disconnect-after-job` agents exit, and marks the worker idle. The streaming side does not do this.
- **Q-004-07:** Is it intended that, in `auto` mode, an unrecoverable ping error ends only the ping loop and leaves the worker running on streaming alone, whereas an unrecoverable heartbeat error stops the worker?
