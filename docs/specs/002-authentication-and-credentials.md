---
id: BK-AGENT-002
title: Authentication and Credential Lifecycle
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/token.go
    - api/client.go
    - api/client_test.go
    - api/client_private_test.go
    - api/agents.go
    - api/pings.go
    - api/pings_streaming.go
    - api/jobs.go
    - api/retryable.go
    - api/tracing.go
    - api/proto/agentedge.proto
    - internal/agenthttp/auth.go
    - internal/agenthttp/client.go
    - internal/e2e/main_test.go
    - internal/e2e/testcase.go
    - internal/job/api.go
    - internal/job/executor.go
    - internal/redact/redact.go
    - internal/socket/client.go
    - internal/socket/middleware.go
    - clicommand/global.go
    - clicommand/agent_start.go
    - clicommand/agent_start_test.go
    - clicommand/register_token.go
    - clicommand/register_token_unix.go
    - clicommand/register_token_windows.go
    - clicommand/pipeline_upload.go
    - clicommand/job_promise_failure.go
    - clicommand/meta_data_set_batch.go
    - clicommand/agent_stop.go
    - clicommand/tool_sign.go
    - core/client.go
    - core/controller.go
    - core/job_controller.go
    - agent/agent_worker.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_heartbeat.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_action.go
    - agent/agent_worker_test.go
    - agent/fake_api_server_test.go
    - agent/job_runner.go
    - agent/job_errors.go
    - agent/run_job.go
    - agent/integration/test_helpers.go
    - agent/integration/job_runner_integration_test.go
    - agent/integration/job_environment_integration_test.go
    - env/protected.go
related:
  - BK-AGENT-001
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
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-002: Authentication and Credential Lifecycle

## Summary

Every request the agent sends to the control plane carries exactly one bearer credential, in the header `Authorization: Token <credential>`. Three credentials are in play, and the client treats all of them as opaque strings:

| Credential | Obtained from | Presented by | Used for |
|------------|---------------|--------------|----------|
| Registration token | Operator configuration (`--token`, `BUILDKITE_AGENT_TOKEN`, config file) | `agent start`, the `core.Controller` library | `POST /register` only (and `GET /token` in upstream end-to-end tests) |
| Agent access token | `access_token` in the register response | The agent worker | Every agent-session request: connect, ping, stream, heartbeat, accept, acquire, disconnect, graceful-stop report; also the job lifecycle when no job token is issued |
| Job token | `token` in the accepted or acquired job | The job runner, the bootstrap, hooks, and every `buildkite-agent` subcommand run inside the job | Job lifecycle (start, logs, state, finish, captured errors) and every job-scoped CLI call |

Alongside the credential, the server can steer the agent with two rotation mechanisms that are part of the same session state: an **endpoint** (in register and ping responses) and a set of **`Buildkite-*` request headers** (in register, ping and stream responses) that the client then attaches to every request.

Authentication is unconditional: there is no unauthenticated mode for the agent API. Which credential reaches a given request depends on the run mode (normal, `--acquire-job`, `core.Controller`) and on whether the server issues job tokens; both are covered below.

Other credentials the agent handles but does not present to the agent API are listed in [Out-of-scope credentials](#out-of-scope-credentials).

## Interaction sequences

### Credential hand-off from registration to job

```mermaid
sequenceDiagram
    autonumber
    participant Op as Operator config
    participant A as agent start / worker
    participant S as Control plane
    participant J as Job runner
    participant B as Bootstrap + CLI subcommands

    Op->>A: registration token (plain, file://, fd://)
    A->>S: POST /register<br/>Authorization: Token {registration token}
    S-->>A: 200 {access_token, endpoint?, request_headers?}
    Note over A: FromAgentRegisterResponse:<br/>new client, token := access_token,<br/>endpoint := endpoint if non-empty,<br/>headers := request_headers if non-null
    A->>S: POST /connect, GET /ping, StreamPings, POST /heartbeat<br/>Authorization: Token {access token}
    S-->>A: ping/stream: job assigned
    A->>S: PUT /jobs/{id}/accept<br/>Authorization: Token {access token}
    S-->>A: 200 Job {token: <job token>, ...}
    alt Job.token non-empty
        A->>J: client copy with token := job token
    else Job.token empty
        A->>J: worker's own client (access token)
    end
    J->>S: start, chunks, job state, captured errors, finish<br/>Authorization: Token {job-access-token}
    J->>B: env BUILDKITE_AGENT_ACCESS_TOKEN, BUILDKITE_AGENT_ENDPOINT,<br/>BUILDKITE_REQUEST_HEADER_*
    B->>S: meta-data, annotate, artifact, pipeline upload, ...<br/>Authorization: Token {job-access-token}
```

### Endpoint rotation through polling ping

```mermaid
sequenceDiagram
    autonumber
    participant W as Agent worker
    participant Old as Current endpoint
    participant New as New endpoint

    W->>Old: GET /ping (access token, current headers)
    Old-->>W: 200 {action, endpoint: "https://new/v3", request_headers?}
    Note over W: request_headers applied to current client first
    W->>New: GET /ping (same access token, same headers) — validation ping
    alt validation ping succeeds
        New-->>W: 200 {job?, ...}
        Note over W: worker adopts new client,<br/>job taken from validation response,<br/>action kept from first response
    else validation ping fails (any error)
        New--xW: error
        Note over W: warn, keep old client,<br/>rotation retried on next ping that carries it
    end
```

### Request-header rotation over the ping stream

```mermaid
sequenceDiagram
    autonumber
    participant W as Agent worker
    participant S as AgentEdgeService

    W->>S: StreamPings (Authorization: Token {access token}, headers H0)
    S-->>W: msg {action, request_headers: {values: H1}}
    Note over W: H1 ≠ H0 → store H1, deliver action,<br/>then end the stream
    W->>S: StreamPings (headers H1)
    S-->>W: msg {action, request_headers: {values: H1}}
    Note over W: unchanged → no restart
    S-->>W: msg {action, request_headers: {}}
    Note over W: cleared → deliver action, restart
    W->>S: StreamPings (no server headers)
```

### Credential rejection

```mermaid
sequenceDiagram
    autonumber
    participant W as Agent worker
    participant J as Job runner
    participant S as Control plane

    W->>S: GET /ping
    S-->>W: 401 (or any non-429 4xx, whatever the body)
    Note over W: errUnrecoverable → ping loop ends → worker stops
    W->>S: POST /heartbeat (10 attempts max)
    S-->>W: 401/403/404…
    Note over W: errUnrecoverable → StopUngracefully
    W->>S: StreamPings
    S-->>W: connect Unauthenticated / PermissionDenied
    Note over W: auto mode: permanent fallback to polling<br/>stream-only mode: worker terminates
    J->>S: GET /jobs/{id}
    S-->>J: 401
    Note over J: cancel job, reason "access token is invalid"
```

## State machines

### Credential held by one agent worker

```mermaid
stateDiagram-v2
    [*] --> Registering: registration token resolved
    Registering --> Registering: retryable failure (429, 5xx, network, undecodable 2xx body), ≤ 5 min
    Registering --> Failed: non-retryable status (e.g. 401, 422)
    Registering --> Session: 200 → access token adopted
    Session --> Session: ping/register endpoint or header rotation
    Session --> JobRunning: job accepted/acquired
    JobRunning --> Session: job finished
    Session --> Stopped: unrecoverable ping/heartbeat status,<br/>stream auth failure in stream-only mode
    JobRunning --> Stopped: unrecoverable heartbeat status
    Session --> Stopped: disconnect
    Stopped --> [*]
    Failed --> [*]
```

There is no transition from `Stopped` back to `Registering`: **Client:** the agent never re-registers or refreshes a credential within a process. The only `Register` calls are at start-up in [`clicommand/agent_start.go` L1436](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1436) and in [`core/controller.go` L57-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L57-L64).

### Server-specified request-header set held by one `api.Client`

```mermaid
stateDiagram-v2
    [*] --> EnvDerived: NewClient reads BUILDKITE_REQUEST_HEADER_*
    EnvDerived --> ServerSet: register/ping/stream supplies a non-null map
    ServerSet --> ServerSet: non-null map (replace; restart stream if changed)
    ServerSet --> Empty: empty map {}
    EnvDerived --> Empty: empty map {}
    Empty --> ServerSet: non-null, non-empty map
    EnvDerived --> EnvDerived: field absent or null
    ServerSet --> ServerSet: field absent or null
    Empty --> Empty: field absent or null
```

## Credentials

### Credential terms

These five identifiers name credentials throughout the specification set and in the `credential` field of the coverage manifest.

| Term | Meaning |
|------|---------|
| `registration-token` | The token configured for `agent start` (`--token`, `BUILDKITE_AGENT_TOKEN`, config `token`): an unclustered registration token, a cluster token, or a job acquisition token. See [Registration token](#registration-token). |
| `agent-access-token` | The `access_token` returned by `POST /register`, held by one agent worker for its session. See [Agent access token](#agent-access-token). |
| `job-access-token` | The credential a job runs with: `Job.token` from the accept or acquire response when non-empty, otherwise the `agent-access-token`. It is what the job runner presents and what the job receives as `BUILDKITE_AGENT_ACCESS_TOKEN`, so job-side clients and CLI subcommands present it too. See [Job token](#job-token). |
| `none` | No `Authorization` header: requests the client sends without a credential, such as uploads to pre-signed URLs. |
| `external` | A credential not issued through the Agent API, such as blob-store credentials, OTLP collector headers or a GraphQL user token. The spec that owns the operation defines it. |

### Authorization scheme

**Client:** `api.NewClient` wraps its transport in `authenticatedTransport`, which sets `Authorization: Token <token>` on a clone of every request ([`api/client.go` L105-L122](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L105-L122), [`internal/agenthttp/auth.go` L54-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L54-L60)). The scheme word is `Token`, not `Bearer`; the transport also supports `Bearer`, but the agent API client never selects it.

**Client:** the streaming RPC uses a copy of the same `http.Client` with the timeout removed, so it shares the authenticating transport and carries the same header ([`api/client.go` L116-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L116-L129), [`api/pings_streaming.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L41-L46)). The fake server used by the worker tests rejects a stream with `PermissionDenied` when the header does not match ([`agent/fake_api_server_test.go` L119-L124](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L119-L124)).

**Client:** when the configured token is the empty string, `agenthttp.NewClient` omits the wrapper and the request is sent **with no `Authorization` header at all** ([`internal/agenthttp/client.go` L40-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L40-L56)). This can happen if a register response has an empty `access_token`, or in bootstrap-side clients when `BUILDKITE_AGENT_ACCESS_TOKEN` is unset ([`internal/job/api.go` L115-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L115-L120)). CLI subcommands cannot reach this case because `agent-access-token` is `validate:"required"` ([`clicommand/global.go` L410](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L410)).

- **Server (required):** the server MUST accept `Authorization: Token <credential>` for every credential described here, on both the HTTP API and the `AgentEdgeService/StreamPings` RPC.

**Client:** a `*api.Client` built with a caller-supplied `HTTPClient` skips both the auth transport and environment-derived headers ([`api/client.go` L96-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L96-L103)); no production caller sets `HTTPClient` at the baseline.

### Token formats

**Client:** the agent never parses a credential. The only place it inspects token shape is the log redactor, whose prefix list is documented as being kept in sync with the server ([`internal/redact/redact.go` L30-L48](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/redact/redact.go#L30-L48)). The prefixes relevant here are `bkar_` (agent registration token), `bkct_` (cluster token), `bkjat_` (job acquisition token, a JWT, up to several hundred bytes), `bkaa_` (agent access token) and `bkaj_` (agent job token).

- **Server (inferred):** issuing tokens with these prefixes lets the agent redact them from job logs even when their values are not known in advance. A compatible server can issue any opaque string, but tokens without a known prefix are only redacted where the agent knows the value. Body characters outside the base64url alphabet plus `.`, or bodies shorter than 24 or longer than 2048 bytes, escape prefix-based redaction ([`internal/redact/redact.go` L50-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/redact/redact.go#L50-L68)).
- **Server (required):** credentials MUST be valid HTTP header field values, since they are sent verbatim after `Token `.

### Registration token

**Sources.** `agent start` reads the token from `--token`, the `BUILDKITE_AGENT_TOKEN` environment variable, or the `token` key of the config file ([`clicommand/global.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L41-L46)). A value beginning `file://` or `fd://` is an indirect reference that is resolved locally, with surrounding whitespace trimmed and at most 64 KiB read from a descriptor ([`clicommand/register_token.go` L35-L77](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/register_token.go#L35-L77), [`clicommand/agent_start.go` L848-L856](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L848-L856)). A plain token is used as-is, without trimming.

**Local scrubbing (client-only).** On Unix, a plaintext token on the command line or in the environment causes the agent to re-exec itself with the token passed through a pipe as `--token fd://N` and with `BUILDKITE_AGENT_TOKEN` removed from the environment, so the token does not appear in `/proc/<pid>/cmdline` or `/proc/<pid>/environ` ([`clicommand/register_token_unix.go` L13-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/register_token_unix.go#L13-L94)). On other platforms this is a no-op ([`clicommand/register_token_windows.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/register_token_windows.go)). None of this is visible on the wire.

**Kinds.** **Client:** the flag help calls it a "cluster token or unclustered registration token" ([`clicommand/global.go` L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L44)). In `--acquire-job` mode the same slot can carry a job acquisition token: registration with one is subject to job-eligibility checks. A 422 with message `Job is not eligible for job acquisition registration` maps to exit code 27, and other 422s and 401s map to exit code 1, each after exactly one request ([`core/client.go` L301-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L301-L307), [`clicommand/agent_start_test.go` L351-L425](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_test.go#L351-L425)). Registration semantics belong to [BK-AGENT-003](003-agent-lifecycle.md), and acquisition to [BK-AGENT-006](006-job-acquisition.md).

**Use.** **Client:** the registration token is presented only on `POST /register`. `agent start` builds one client from it ([`clicommand/agent_start.go` L1345-L1346](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1345-L1346)) and, with `--spawn N`, calls `Register` once per spawned worker concurrently on that shared client ([`clicommand/agent_start.go` L1434-L1470](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1434-L1470)). Each worker then derives its own access-token client. The `core.Controller` library does the same with a caller-supplied token ([`core/controller.go` L22-L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L22-L76)). Outside the agent runtime, upstream's end-to-end tests also present it to [`GET /token`](#tokenidentity).

- **Server (required):** one registration token MUST be usable for multiple concurrent `POST /register` calls, each returning a distinct agent and access token, because `--spawn` registers N workers with the same token.
- **Server (inferred):** the registration token is long-lived. The agent stores it only in memory and treats it as a secret worth hiding from other local processes (comment at [`clicommand/register_token.go` L11-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/register_token.go#L11-L27)).

### Agent access token

**Issuance.** **Client:** `AgentRegisterResponse.AccessToken` is decoded from `access_token` ([`api/agents.go` L22-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L22-L36)). `FromAgentRegisterResponse` copies the client config, replaces `Token` with the access token, replaces `Endpoint` if the response's is non-empty, builds a new client that inherits the old one's request headers, then applies `request_headers` ([`api/client.go` L176-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L176-L195)). The worker does this once at construction ([`agent/agent_worker.go` L207-L229](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L207-L229)). The register/connect handshake is exercised in [`api/client_test.go` L15-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_test.go#L15-L100), where `/register` requires the registration token and `/connect` requires the access token.

**Use.** **Client:** the worker presents the access token on `POST /connect`, `GET /ping`, `StreamPings`, `POST /heartbeat`, `PUT /jobs/{id}/accept`, `PUT /jobs/{id}/acquire`, `POST /disconnect`, and the graceful-stop report `POST /stop` ([`agent/agent_worker.go` L419 Stop](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L419), [L476 Connect](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L476), [L488 Heartbeat](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L488), [L538 AcquireJob](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L538), [L611 Disconnect](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L611); [`agent/agent_worker_action.go` L213 AcceptJob](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L213); [`agent/agent_worker_ping.go` L205 Ping](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L205); [`agent/agent_worker_streaming.go` L182 StreamPings](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L182)). It is also used for the job lifecycle when the job carries no token (see [Job token](#job-token)).

- **Client:** `/connect`, `/disconnect`, `/ping`, `/heartbeat`, `/stop`, `/pause` and `/resume` carry no agent identifier in path or body ([`api/agents.go` L61-L123](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L61-L123), [`api/pings.go` L15-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L15-L31)). **Server (required):** the server MUST therefore resolve the agent from the credential alone. **Client:** `StreamPings` is the exception: it also sends `agent_id` in its request message ([`api/proto/agentedge.proto` L5-L10](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L5-L10), [`api/pings_streaming.go` L76-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L76-L79)). The client gives no indication of whether the server checks it against the agent the credential belongs to (`Q-002-10`).
- **Server (required):** the access token MUST stay valid for the whole agent session (until disconnect or a server-initiated stop), because the client has no refresh or re-registration path.
- **Server (required):** the access token MUST be accepted at any endpoint the server later directs the agent to, because the client reuses the same token after endpoint rotation (see [Endpoint rotation](#endpoint-rotation)).
- **Server (required):** the register response MUST carry a non-empty `access_token` (see `Q-002-02`).
- **Open:** whether the access token is invalidated by `/disconnect`, and whether it expires on inactivity (`Q-002-03`).

### Job token

**Issuance.** **Client:** `api.Job` has `Token string` decoded from `token` ([`api/jobs.go` L13-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L13-L36)). The job reaches the runner from the accept response ([`agent/agent_worker_action.go` L212-L239](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L212-L239)) or the acquire response ([`agent/agent_worker.go` L538-L545](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L538-L545)), and is passed to `NewJobRunner` with the worker's client ([`agent/agent_worker.go` L570-L583](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L570-L583)).

**Substitution.** **Client:** if `Job.Token` is non-empty, the job runner builds a new client with the same config but `Token := Job.Token` ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)). That client, or the worker's own client when `Job.Token` is empty, is used for:

- `PUT /jobs/{id}/start` ([`agent/run_job.go` L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L99))
- `POST /jobs/{id}/chunks` ([`agent/job_runner.go` L226-L248](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L226-L248))
- `GET /jobs/{id}` cancellation polling ([`agent/job_runner.go` L1117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1117))
- `POST /jobs/{id}/errors` ([`agent/job_errors.go` L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L46))
- `PUT /jobs/{id}/finish` ([`agent/run_job.go` L627](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L627))

Tests confirm the substitution: the integration test server rejects any job-runner request whose header lacks the prefix `Token bkaj_` ([`agent/integration/test_helpers.go` L282-L287](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/test_helpers.go#L282-L287)), even though the client passed to the runner holds `llamasrock` ([L73-L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/test_helpers.go#L73-L78)). The worker test fake server issues a separate random token per job and keys `start`/`finish`/`chunks` on it, while `accept` is keyed on the agent token ([`agent/fake_api_server_test.go` L160-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L160-L193), [L244-L250](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L244-L250)).

**Propagation to the job.** **Client:** the runner's token and endpoint are exported to the bootstrap as `BUILDKITE_AGENT_ACCESS_TOKEN` and `BUILDKITE_AGENT_ENDPOINT` ([`agent/job_runner.go` L635-L639](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L635-L639)), and to agent-side pre/post-bootstrap hooks ([`agent/job_runner.go` L1043-L1064](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1043-L1064)). Tests: `TestJobRunner_WhenJobHasToken_ItOverridesAccessToken` ([`agent/integration/job_runner_integration_test.go` L709-L748](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L709-L748)) covers substitution and propagation together, because the runner was handed a client holding a different token; `TestJobRunnerPassesAccessTokenToBootstrap` ([L812-L849](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L812-L849)) covers propagation. The variable is protected against override by job env, plugins and secrets ([`env/protected.go` L23-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/env/protected.go#L23-L26), [L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/env/protected.go#L65)), and it is masked in debug env dumps ([`internal/job/executor.go` L1175-L1176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1175-L1176)).

Inside the job, two kinds of client read that variable:

- The bootstrap builds clients directly from it for captured errors, promised failures and secrets ([`internal/job/api.go` L114-L152](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L114-L152), [`internal/job/executor.go` L1207-L1215](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1207-L1215)).
- Every `buildkite-agent` subcommand that talks to the API reads `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN` and `--endpoint` / `BUILDKITE_AGENT_ENDPOINT` through `loadAPIClientConfig(cfg, "AgentAccessToken")` ([`clicommand/global.go` L34-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L39), [L48-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L48-L53), [L600-L630](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L600-L630)).

**Does the job token differ from the agent token?** **Client:** yes, whenever the server sends one. The client is written for both cases, and the variable name `BUILDKITE_AGENT_ACCESS_TOKEN` is used for whichever token the runner holds. When `Job.Token` is empty, the long-lived agent access token is exported into the job environment. The `core.JobController` library path ignores `Job.Token` entirely and runs start/chunks/finish with the agent access token ([`core/job_controller.go` L24-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L24-L65), [`core/controller.go` L88-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L88-L91)).

- **Server (required):** the job-lifecycle endpoints MUST accept the agent access token of the agent the job is assigned to: start, chunks and finish for agents registered with the `agent-core` feature, because `core.JobController` sends only those three ([`core/controller.go` L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L63)) and all five (start, chunks, job state, captured errors, finish) for any job issued without a `token`.
- **Server (required):** when a job token is issued, those endpoints and every job-scoped endpoint in the [credential matrix](#credential-matrix) MUST accept it.
- **Server (inferred):** a server is expected to issue a job token on accept and acquire. Without one, the agent access token is exported to job code. The evidence is the integration harness, which requires `bkaj_` tokens on every job-runner call, and the protected-env comment. See `Q-002-06`.
- **Server (inferred):** a job token is valid only for its own job, and only while that job runs. The evidence is the `pipeline upload` 401/403 remedy text "Run the upload in the job the token belongs to, while it is running" ([`clicommand/pipeline_upload.go` L533-L547](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L533-L547)); the promise-failure comment "the API requires a job token and rejects (403) any other job" ([`clicommand/job_promise_failure.go` L85-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/job_promise_failure.go#L85-L87)); and the FinishJob comment "401 when job tokens are being used" means "the job has been cancelled or otherwise already finished" ([`core/client.go` L231-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L231-L238)). See `Q-002-04` and `Q-002-05`.

**Client:** `Job.Endpoint` (`endpoint`) is decoded but never read; the job runner always uses its client's endpoint at job start. See `Q-002-07`.

### Credential matrix

The table lists every API family with the credential its call sites present, using the [credential terms](#credential-terms) above.

| Endpoint family | Owner | Caller | Credential |
|-----------------|-------|--------|------------|
| `POST /register` | [003](003-agent-lifecycle.md) | `agent start`, `core.Controller` | `registration-token` |
| `GET /token` | this spec | `internal/e2e` test setup only | `registration-token` |
| `POST /connect`, `POST /disconnect`, `POST /heartbeat` | [003](003-agent-lifecycle.md) | Worker, `core.Controller` | `agent-access-token` |
| `GET /ping` | [004](004-dispatch-polling.md) | Worker | `agent-access-token` |
| `AgentEdgeService/StreamPings` | [005](005-dispatch-streaming.md) | Worker | `agent-access-token` |
| `PUT /jobs/{id}/accept`, `PUT /jobs/{id}/acquire` | [006](006-job-acquisition.md) | Worker, `core.Controller` | `agent-access-token` |
| `POST /stop` | [003](003-agent-lifecycle.md) | Worker graceful-stop report; `buildkite-agent agent stop` | `agent-access-token` (worker); `job-access-token` (CLI) |
| `POST /pause`, `POST /resume` | [003](003-agent-lifecycle.md) | `buildkite-agent agent pause/resume` | `job-access-token` |
| `PUT /jobs/{id}/start`, `PUT /jobs/{id}/finish` | [007](007-job-execution-lifecycle.md) | Job runner; `core.JobController` | `job-access-token`; `agent-access-token` (`core`) |
| `GET /jobs/{id}`, `POST /jobs/{id}/errors` | [007](007-job-execution-lifecycle.md) | Job runner | `job-access-token` |
| `POST /jobs/{id}/errors`, `PUT /jobs/{id}/promise_failure` | [007](007-job-execution-lifecycle.md) | Bootstrap; `buildkite-agent job promise-failure` | `job-access-token` |
| `PUT /jobs/{id}` (job update) | [007](007-job-execution-lifecycle.md) | `buildkite-agent job update` | `job-access-token` |
| `POST /jobs/{id}/chunks` | [008](008-job-logs.md) | Job runner; `core.JobController` | `job-access-token`; `agent-access-token` (`core`) |
| `/jobs/{id}/artifacts`, `/builds/{id}/artifacts/search` | [009](009-artifacts.md) | `buildkite-agent artifact upload/download/search/shasum` | `job-access-token` |
| `/jobs/{id}/pipelines…` | [010](010-pipeline-uploads.md) | `buildkite-agent pipeline upload` | `job-access-token` |
| `/jobs/{id}/data/…`, `/builds/{id}/data/…`, `/jobs/{id}/annotations…`, `/steps/…`, `/builds/{id}/cancel` | [011](011-build-metadata-annotations-steps.md) | `meta-data`, `annotate`, `annotation remove`, `step get/update/cancel`, `build cancel` | `job-access-token` |
| `/jobs/{id}/secrets`, `/jobs/{id}/oidc/tokens`, `/jobs/{id}/repository_access_token` | [012](012-secrets-oidc-repository-credentials.md) | Bootstrap; `secret get`, `oidc request-token`, `git-credentials-helper` | `job-access-token` |
| `/cache_registries/…` | [013](013-cache.md) | `buildkite-agent cache save/restore/exec` | `job-access-token` |

Call sites for the CLI rows: every `api.NewClient(l, loadAPIClientConfig(cfg, "AgentAccessToken"))` in `clicommand/` (for example [`clicommand/agent_stop.go` L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop.go#L59), [`clicommand/pipeline_upload.go` L469](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L469)). These commands accept any token passed to them. The `job-access-token` label describes the normal use inside a job, not a client restriction.

- **Server (required):** `/stop` MUST accept the `agent-access-token`, because the worker reports a graceful stop with it ([`agent/agent_worker.go` L419](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L419)).
- **Server (inferred):** `agent stop/pause/resume` are filed as job commands (`categoryJobCommands`, [`clicommand/agent_stop.go` L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop.go#L40)) and send only the token they are given, with no agent identifier. Inside a job that token is the `job-access-token`, which is a job token whenever the job carries one. A server that accepts these requests from jobs therefore resolves a job token to the agent running the job. See `Q-002-05`.
- **Open:** whether a job token is authorised for build-scoped and step-scoped endpoints of other builds or steps (for example `builds/{id}/artifacts/search`, `steps/{key}`), and with what scope (`Q-002-05`).

### Out-of-scope credentials

These credentials are handled by the agent but are not agent-API credentials. They are listed only so readers do not mistake them for one.

- OIDC tokens, secrets, and repository access tokens are issued **to** jobs by job-scoped endpoints. See [BK-AGENT-012](012-secrets-oidc-repository-credentials.md).
- OTLP exporter `headers` in the register response's `tracing`/`otel` blocks may carry collector credentials ([`api/tracing.go` L23-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L23-L34)). They are sent to the collector, never to the agent API. See [BK-AGENT-008](008-job-logs.md) and [BK-AGENT-015](015-compatibility-and-capabilities.md).
- Artifact uploads to pre-signed URLs carry no agent credential. See [BK-AGENT-009](009-artifacts.md).
- `buildkite-agent tool sign` uses a user API token as `Bearer` against GraphQL, not the agent API ([`clicommand/tool_sign.go` L414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L414)).
- The local Job API socket uses `Authorization: Bearer $BUILDKITE_AGENT_JOB_API_TOKEN` ([`internal/socket/client.go` L103-L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/socket/client.go#L103-L105), checked in [`internal/socket/middleware.go` L45-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/socket/middleware.go#L45-L75)). It is local to the host and never sent to the control plane.

## Endpoint rotation

**Register.** **Client:** a non-empty `endpoint` in the register response replaces the configured endpoint for the new access-token client ([`api/client.go` L184-L187](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L184-L187)). The test shows the registration endpoint is not contacted again ([`agent/agent_worker_test.go` L603-L666](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L603-L666)). The client does not validate the URL: it is joined with request paths by string concatenation (see [BK-AGENT-001](001-transport-and-conventions.md)).

**Ping.** **Client:** after a successful ping, if `ping.Endpoint` is non-empty and differs from the endpoint recorded for the worker (initially the register response's `endpoint`, which may be empty), the worker:

1. Builds a client for the new endpoint with `FromPing`, keeping the token and a snapshot of the current headers ([`api/client.go` L237-L247](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L237-L247)).
2. Sends a validation `GET /ping` to the new endpoint.
3. On success, replaces its client, records the endpoint, and continues with the validation ping's response. The job comes from the validation response, but the action already read from the first response is kept.
4. On any error, logs a warning and keeps the old client ([`agent/agent_worker_ping.go` L251-L266](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L266)).

The validation ping's own `endpoint` field is not examined. **Client:** the validation ping goes through the new client's `Ping`, which applies any `request_headers` in the validation response to the new client only ([`api/pings.go` L27-L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L27-L28)). They take effect if the switch succeeds and are discarded if it fails. Tests: [`agent/agent_worker_test.go` L668-L753](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L668-L753) (switch) and [L755-L829](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L755-L829) (failed validation, revert).

**Stream.** **Client:** streaming responses cannot rotate the endpoint: field 1 `endpoint` is reserved in `StreamPingsResponse` ([`api/proto/agentedge.proto` L12-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L12-L25)). The stream connects to the scheme and host of the current endpoint, with path `/` ([`api/pings_streaming.go` L33-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L33-L39)), so a ping-driven rotation also moves the stream.

**Scope of a rotation.** **Client:** the worker holds two references to its API client: `a.apiClient`, and `a.client` (a `core.Client` wrapping the original `api.Client`) ([`agent/agent_worker.go` L208-L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L208-L218)). Ping rotation replaces only `a.apiClient`.

- Ping, heartbeat, stream, accept, graceful-stop report and new job runners use the rotated client.
- `Connect`, `AcquireJob` and `Disconnect` go through `a.client` and keep the pre-rotation endpoint and header set ([`agent/agent_worker.go` L476](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L476), [L538 AcquireJob](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L538), [L611 Disconnect](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L611)). See `Q-002-09`.
- A running job keeps the endpoint it started with. Its subprocesses receive that endpoint through `BUILDKITE_AGENT_ENDPOINT`.

Endpoint and header rotation only ever reaches the agent through the access-token client: the registration client is never updated.

- **Server (required):** after directing an agent to a new endpoint, the server MUST keep accepting requests from that agent at the previous endpoint. The agent sends `disconnect` there, jobs already running keep using it, and a failed validation ping leaves the agent on it.
- **Server (inferred):** a failed switch is retried only when a later ping carries the endpoint again, so a server that stops sending the new `endpoint` after one ping can leave the agent on the old endpoint indefinitely.

## Request-header rotation

**Sources of the header set.** **Client:** each `api.Client` holds a header set that is added to every JSON request, every multipart request (log chunks), and every stream connection ([`api/client.go` L286-L291](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L286-L291), [L321-L326](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L321-L326), [`api/pings_streaming.go` L53-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L53-L61)). The set is seeded at construction from the process environment: each `BUILDKITE_REQUEST_HEADER_<NAME>=<value>` becomes header `<NAME>` with `_` replaced by `-` and canonicalised, kept only if it starts with `Buildkite-` ([`api/client.go` L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155), test [`api/client_private_test.go` L10-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_private_test.go#L10-L25)). This applies to the agent process too, so an operator can make the agent send `Buildkite-*` headers on `/register`. **Open:** whether the server expects or uses such operator-supplied headers on `/register`, and whether it expects server-specified headers on requests from job subprocesses, which carry a snapshot taken at job start (`Q-002-08`).

**Replacement semantics (`setRequestHeaders`).** **Client:** applied to the register response, every HTTP ping response, and every stream message that has a `request_headers` field ([`api/client.go` L197-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L228), [`api/pings.go` L27-L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L27-L28), [`api/pings_streaming.go` L111-L118](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L111-L118)):

- A nil map leaves the current set unchanged, including any environment-derived headers. For JSON, nil means the field is absent or `null`. For the stream, it means the `RequestHeaders` message is absent.
- A non-nil map **replaces** the whole set, including any environment-derived headers.
- An empty map clears the set. In the stream, a present `RequestHeaders` message with no values counts as empty.
- Keys are kept only if they begin with the case-sensitive literal `Buildkite-` **before** canonicalisation. Kept keys are then canonicalised (`Buildkite-request-ID` becomes `Buildkite-Request-Id`). Keys such as `buildkite-foo` or `BUILDKITE-FOO` are silently dropped. A non-nil map whose keys are all dropped therefore clears the set, exactly like `{}`.
- Each key carries one value.

The HTTP ping sets headers on the current client **before** an endpoint switch is considered, so the validation ping and the rotated client carry the new set. Tests: [`agent/agent_worker_test.go` L831-L895](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L831-L895) (register), [L897-L979](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L897-L979) (ping set, persist, clear).

**Stream restart.** **Client:** when a stream message changes the effective set, the iterator delivers the message's action and then ends the stream, so the next connection carries the new headers. An unchanged set does not restart the stream ([`api/pings_streaming.go` L105-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L105-L130), test [`agent/agent_worker_test.go` L1132-L1220](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1132-L1220)). Reconnect behaviour belongs to [BK-AGENT-005](005-dispatch-streaming.md).

**Propagation to job subprocesses.** **Client:** at job start the runner exports its client's current set as `BUILDKITE_REQUEST_HEADER_<UPPER(name with - → _)>` ([`agent/job_runner.go` L641-L652](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L641-L652)). Every `api.NewClient` in the bootstrap and in CLI subcommands reads those variables back. Test: [`agent/integration/job_environment_integration_test.go` L504-L547](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_environment_integration_test.go#L504-L547). Consequences:

- The job's header set is a **snapshot** taken at job start. Later ping or stream rotations do not reach subprocesses. When `Job.Token` is set, they do not reach the job runner's own client either, because `Client.New` copies the set ([`api/client.go` L157-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L157-L163)).
- The round trip is lossy. An `_` in a server header name returns as `-`, and case is canonicalised.
- Agent-side pre/post-bootstrap hooks receive the token and endpoint but not the `BUILDKITE_REQUEST_HEADER_*` variables ([`agent/job_runner.go` L1043-L1064](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1043-L1064)), unless they inherit them from the agent's own environment.

Requirements on the server:

- **Server (required):** header keys MUST begin with exactly `Buildkite-` (that case) to take effect.
- **Server (required):** `request_headers` values MUST be JSON strings. Any other type makes the response undecodable, which the client treats as a retryable failure, not a header update.
- **Server (required):** to keep the current set, the server MUST omit `request_headers` or send `null`. Sending `{}` clears it.
- **Server (inferred):** a header name containing `_` comes back from job subprocesses with `-` in its place, so only hyphenated names round-trip exactly. Job-originated requests carry the header set from job start, which may be older than the agent's current set, or empty.
- **Server (inferred):** the commit message gives request routing as the purpose: the server will "use those subsequent request headers to e.g. improve routing, performance, and reliability of requests" (commit `9b4160b46`). The client does not depend on any particular header.

## Credential invalidation as seen by the client

Retry classification is defined in [BK-AGENT-014](014-error-handling-and-reliability.md). In summary, `IsRetryableStatus` is true only for 429 and 5xx, and a response the client cannot decode is retryable whatever its status ([`api/retryable.go` L28-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L28-L120)). Credential rejection is therefore not special-cased in most places: 401 and 403 are simply non-retryable 4xx statuses.

| Operation | Rejection | Client reaction | Loop effect owner |
|-----------|-----------|-----------------|-------------------|
| `POST /register` | Any non-retryable status (401, 403, 422…) | Retries stop; `agent start` fails (exit 1, or exit 27 for the JAT eligibility 422) | [003](003-agent-lifecycle.md) |
| `GET /ping` | Any non-retryable status (non-429 4xx), whatever the body | `errUnrecoverable`; the ping loop returns it and the worker stops. The body is never decoded as a `Ping`, so no `action` (including `disconnect`), `endpoint` or `request_headers` in an error response takes effect: `doRequest` returns as soon as `checkResponse` reports a non-2xx status, and `Client.Ping` then returns a nil `Ping` ([`api/client.go` L361-L365](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L361-L365), [`api/pings.go` L21-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L21-L25)). The comment at [`agent/agent_worker_ping.go` L206-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L206-L209) and L225-L226 says the backend sends `disconnect` actions with non-retryable statuses, but the `ping != nil` branch cannot run on that path ([`agent/agent_worker_ping.go` L223-L231](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L223-L231), [L130-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L130-L139)) | [004](004-dispatch-polling.md) |
| `POST /heartbeat` | Same classification | Retries stop, then `errUnrecoverable` and `StopUngracefully` ([`agent/agent_worker.go` L487-L495](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L487-L495), [`agent/agent_worker_heartbeat.go` L22-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L22-L29)) | [003](003-agent-lifecycle.md) |
| `StreamPings` | connect `Unauthenticated`, `PermissionDenied` (and `Unimplemented`) at setup or mid-stream | Streaming loop ends. In auto mode it permanently falls back to polling; in stream-only mode the worker terminates ([`agent/agent_worker.go` L182-L201](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L182-L201), [L335-L355](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L335-L355); [`agent/agent_worker_streaming.go` L183-L188](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L183-L188), [L233-L236](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L233-L236)) | [005](005-dispatch-streaming.md) |
| `GET /jobs/{id}` (job runner) | **401 only** | Job cancelled locally with reason `access token is invalid`; 403 and other errors are logged and polled again ([`agent/job_runner.go` L1117-L1128](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1117-L1128), [`agent/run_job.go` L843-L844](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L843-L844)) | [007](007-job-execution-lifecycle.md) |
| `PUT /jobs/{id}/start`, `/finish`; `POST /jobs/{id}/chunks` | Non-retryable status | Retries stop. For finish, the comment treats 401 under job tokens as "already finished" ([`core/client.go` L231-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L231-L238), [L342-L358](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L342-L358), [L381-L393](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L381-L393)) | [007](007-job-execution-lifecycle.md), [008](008-job-logs.md) |
| CLI subcommands | Non-retryable status | `BreakOnNonRetryable` stops retries and the command fails. `meta-data set` with batch input also breaks on 401/404 explicitly ([`clicommand/meta_data_set_batch.go` L133-L135](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L133-L135)); `pipeline upload` maps 401/403 to a token-specific remedy | Per-family specs |

Tests:

- Ping with a deleted agent token: [`agent/agent_worker_test.go` L981-L1028](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L981-L1028).
- Heartbeat 404 stops auto mode: [L1030-L1060](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1030-L1060).
- Stream `PermissionDenied` falls back to polling: [L1763-L1811](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1763-L1811).

Requirements on the server:

- **Server (required):** to invalidate an agent's session, the server MUST answer ping or heartbeat with a non-retryable status: any 4xx other than 429. The body does not matter. `checkResponse` decodes a non-2xx body only best-effort, into `ErrorResponse`, and a non-JSON body (for example an HTML error page) is kept as a snippet, not turned into a retryable `UndecodableResponseError` ([`api/client.go` L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523)). Only a 2xx response with an undecodable body is retried as undecodable. A 5xx or a 429 is retried indefinitely by the ping loop.
- **Server (required):** a stream credential failure MUST use connect code `Unauthenticated` or `PermissionDenied` to end streaming. Other codes are treated as transient.
- **Server (required):** a server that wants an agent to stop cleanly MUST deliver the `disconnect` action in a 2xx ping response (polling) or as a `DisconnectAction` stream message (streaming; [`api/proto/agentedge.proto` L16-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L16-L22), `TestAgentWorker_Streaming_Disconnect` at [`agent/agent_worker_test.go` L1085](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1085)). The client ignores an action carried in an error response.
- **Server (inferred):** only a 401 on `GET /jobs/{id}` cancels a running job locally. A 403 there is logged and the poll repeats, so the job keeps running.
- **Server (inferred):** every non-429 4xx on `/ping` is fatal to the worker, so no such status can signal a condition the agent is meant to survive.

## Operations

### token.identity

`GET /token` returns identity information for the presented token.

- **Method and path:** `GET {endpoint}/token`, built with `newRequest` ([`api/token.go` L21-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/token.go#L21-L35)). There are no query parameters and no body. Standard headers (User-Agent, `Accept: application/json`, server-specified headers, optional `Buildkite-Timeout-Milliseconds`) follow [BK-AGENT-001](001-transport-and-conventions.md).
- **Credential:** whatever token the client was built with. The only call site presents the **registration token**: `internal/e2e/main_test.go` builds a client from `CI_E2E_TESTS_AGENT_TOKEN` ([`internal/e2e/main_test.go` L14-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/main_test.go#L14-L29)), the same value later passed to `agent start --token` ([`internal/e2e/testcase.go` L30-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/testcase.go#L30-L33), [L345](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/testcase.go#L345)). No endpoint is configured there, so the request goes to the default `https://agent-edge.buildkite.com/v3/token`.
- **Response:** 200 with an `AgentTokenIdentity` JSON object (see [Wire format](#agenttokenidentity)). The test reads only `organization_slug` and `cluster_uuid`, to locate where to create queues and pipelines.
- **Errors:** any non-2xx status becomes an `*api.ErrorResponse` (see [BK-AGENT-001](001-transport-and-conventions.md)). The caller has no retry wrapper and aborts the test run with `Fatalf`.
- **Retry and idempotency:** none in the client. The operation is a read with no side effects.
- **Gates:** the `e2e` build tag ([`internal/e2e/main_test.go` L1](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/main_test.go#L1)).
- **Call sites:** **Client:** `GetTokenIdentity` is referenced only in [`internal/e2e/main_test.go` L21](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/e2e/main_test.go#L21). A repository-wide search finds no other caller: no `clicommand`, `agent`, `core` or `internal/job` package calls it, and no unit test exercises it. **The agent runtime never calls `GET /token`.** A compatible server needs it only to run upstream's end-to-end suite, or for third-party tooling that uses the `api` package.
- **Server (required for the e2e suite):** the server MUST accept a registration (cluster) token on `GET /token` and return `organization_slug` and `cluster_uuid`.
- **Server (inferred):** the remaining fields describe the token's organisation, cluster and queue binding. `organization_queue_uuid` and `organization_queue_key` suggest that some token types are bound to a single queue. See `Q-002-01`.

## Wire format

### Authorization header

```http
Authorization: Token bkaa_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
```

### AgentRegisterResponse (credential-related fields)

The full schema belongs to [BK-AGENT-003](003-agent-lifecycle.md).

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `access_token` | string | Required by the client's behaviour | `""` | Value field, no `omitempty`. An empty value yields unauthenticated requests ([`api/agents.go` L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L26)) |
| `endpoint` | string | Optional | `""` | Non-empty replaces the configured endpoint |
| `request_headers` | object of string to string | Optional | nil | Absent or `null` keeps the current set; `{}` clears; non-`Buildkite-` keys are dropped |

```json
{
  "id": "0190abcd-0000-0000-0000-000000000000",
  "name": "agent-1",
  "access_token": "bkaa_example",
  "endpoint": "https://agent-edge.example/v3",
  "request_headers": { "Buildkite-Shard": "7" }
}
```

### Ping (credential-related fields)

The full schema belongs to [BK-AGENT-004](004-dispatch-polling.md).

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `endpoint` | string | Optional | `""` | Absent or empty means no rotation. Otherwise it triggers the validation ping when it differs from the recorded endpoint |
| `request_headers` | object of string to string | Optional | nil | Absent or `null` leaves the current set unchanged; `{}` clears it. The `omitzero` tag on `api.Ping` affects only encoding ([`api/pings.go` L6-L12](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L6-L12)) |

### StreamPingsResponse.request_headers

```protobuf
message RequestHeaders {
  map<string, string> values = 1;
}
```

The message is optional on `StreamPingsResponse` (field 6). Absent means no change; present with no values means clear. There is no endpoint field (field 1 is reserved).

### Job.token

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `token` | string | Optional | `""` | Non-empty switches the job runner and job environment to this credential ([`api/jobs.go` L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L24)) |
| `endpoint` | string | Optional | `""` | Decoded, never used by the client |

### AgentTokenIdentity

Every field is a plain `string` with no `omitempty` ([`api/token.go` L8-L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/token.go#L8-L19)). Absent fields decode as `""`, and unknown fields are ignored (`encoding/json` defaults).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `uuid` | string | Optional | Token UUID |
| `description` | string | Optional | Human description of the token |
| `token_type` | string | Optional | Values not enumerated in the client (`Q-002-01`) |
| `organization_slug` | string | Read by the e2e suite | |
| `organization_uuid` | string | Optional | |
| `cluster_uuid` | string | Read by the e2e suite | Empty for unclustered tokens (inferred) |
| `cluster_name` | string | Optional | |
| `organization_queue_uuid` | string | Optional | |
| `organization_queue_key` | string | Optional | |

```json
{
  "uuid": "0190abcd-1111-0000-0000-000000000000",
  "description": "Default cluster token",
  "token_type": "cluster",
  "organization_slug": "acme",
  "organization_uuid": "0190abcd-2222-0000-0000-000000000000",
  "cluster_uuid": "0190abcd-3333-0000-0000-000000000000",
  "cluster_name": "Default",
  "organization_queue_uuid": "",
  "organization_queue_key": ""
}
```

The `token_type` value in this example is illustrative, not taken from evidence.

### Job environment variables

| Variable | Set by | Content |
|----------|--------|---------|
| `BUILDKITE_AGENT_ACCESS_TOKEN` | Job runner (bootstrap env and agent-side hooks) | `job-access-token` |
| `BUILDKITE_AGENT_ENDPOINT` | Job runner | Job-runner client endpoint at job start |
| `BUILDKITE_REQUEST_HEADER_<NAME>` | Job runner (bootstrap env only) | One per server-specified header at job start |

## Configuration and gates

| Setting | Effect |
|---------|--------|
| `--token` / `BUILDKITE_AGENT_TOKEN` / config `token` | Registration token; accepts `file://PATH` and `fd://N` |
| `--endpoint` / `BUILDKITE_AGENT_ENDPOINT` | Initial endpoint (default `https://agent-edge.buildkite.com/v3`); overridden by register/ping `endpoint` |
| `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN` | Credential for every CLI subcommand that calls the API |
| `BUILDKITE_REQUEST_HEADER_*` | Seeds the header set of any `api.Client` in that process |
| `--acquire-job` | Registration token may be a job acquisition token; registration is subject to job-eligibility checks |
| `--spawn` / `--spawn-per-cpu` | N concurrent registrations with one registration token, so N access tokens |
| `ping-mode` (auto / stream-only / poll-only) | Determines whether a stream authentication failure falls back to polling or terminates the worker ([BK-AGENT-005](005-dispatch-streaming.md)) |
| `e2e` build tag | Only gate under which `GET /token` is called |

## Open questions

- **Q-002-01:** Which credential types does `GET /token` accept (registration, cluster, job acquisition, access, job tokens)? What values can `token_type` take? When are `organization_queue_uuid` and `organization_queue_key` populated?
- **Q-002-02:** Can a successful register response carry an empty `access_token`? If it does, the client sends every later request without an `Authorization` header.
- **Q-002-03:** What is the agent access token's lifetime? Is it revoked by `/disconnect`, by a ping `disconnect` action, or after inactivity, and does reuse after disconnect return 401?
- **Q-002-04:** What is the job token's lifetime? Does it become invalid at finish, at cancellation, or at a later point? Is the 401 on `finish` that the FinishJob comment anticipates returned only when the job is already terminal?
- **Q-002-05:** What is the job token's authorisation scope beyond its own job? This covers build-scoped meta-data and artifact search, step export/update/cancel, `builds/{id}/cancel`, and agent `stop`/`pause`/`resume`. Can it address other jobs in the same build?
- **Q-002-06:** Does the server always issue `token` on accept and acquire? Under what conditions is it omitted, given that the agent access token is then exported into the job environment?
- **Q-002-07:** Is `Job.endpoint` ever sent, and with what intended meaning? The client ignores it.
- **Q-002-08:** Does the server expect the agent's own environment-derived `Buildkite-*` headers on `/register`? Are server-specified headers expected on requests from job subprocesses that hold a start-of-job snapshot?
- **Q-002-09:** After a ping-driven endpoint rotation, `Disconnect` and `AcquireJob` still go to the pre-rotation endpoint, with the pre-rotation header set. Is that relied on, or tolerated as a client quirk?
- **Q-002-10:** Does the server check `StreamPingsRequest.agent_id` against the agent the presented `agent-access-token` belongs to, and how does it reject a mismatch?
