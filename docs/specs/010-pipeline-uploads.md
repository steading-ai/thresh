---
id: BK-AGENT-010
title: Dynamic Pipeline Uploads
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/pipelines.go
    - api/client.go
    - api/retryable.go
    - api/uuid.go
    - agent/pipeline_uploader.go
    - agent/pipeline_uploader_test.go
    - agent/job_runner.go
    - clicommand/pipeline_upload.go
    - clicommand/pipeline_upload_test.go
    - clicommand/tool_sign.go
    - clicommand/global.go
    - clicommand/capture_agent_error.go
    - internal/cryptosigner/aws/kms.go
    - internal/cryptosigner/gcp/kms.go
    - internal/redact/redact.go
    - internal/experiments/experiments.go
    - go.mod
    # Dependencies, pinned by go.mod at the baseline commit:
    - github.com/buildkite/go-pipeline@v0.19.1/pipeline.go
    - github.com/buildkite/go-pipeline@v0.19.1/parser.go
    - github.com/buildkite/go-pipeline@v0.19.1/json.go
    - github.com/buildkite/go-pipeline@v0.19.1/steps.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_wait.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_input.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_unknown.go
    - github.com/buildkite/go-pipeline@v0.19.1/plugin.go
    - github.com/buildkite/go-pipeline@v0.19.1/secrets.go
    - github.com/buildkite/go-pipeline@v0.19.1/ordered/map.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/steps.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/sign.go
    - github.com/buildkite/go-pipeline@v0.19.1/signature/pipeline_invariants.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-012
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-010: Dynamic Pipeline Uploads

## Summary

A running job adds steps to its own build by running `buildkite-agent pipeline upload`. The command reads one or more pipeline definitions (YAML or JSON), parses and interpolates them locally, optionally signs command steps, and sends each resulting pipeline document to the control plane as a _pipeline change_. The upload is asynchronous: the agent posts the change, then polls a status resource until the server reports that the change has been applied, rejected or has failed.

- **Initiator:** the `buildkite-agent pipeline upload` subcommand, run from inside a job (usually by the job's command or a hook). The agent daemon itself never uploads pipelines: the only call site of the uploader is [`clicommand/pipeline_upload.go` L466-L486](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L466-L486).
- **Optional capability.** Nothing in the agent lifecycle depends on it; it is used only when a pipeline step runs the command. A backend needs these two operations only if the pipelines it serves run `pipeline upload`.
- **Operations owned:** [`pipeline.upload`](#pipelineupload) and [`pipeline.upload_status`](#pipelineupload_status).
- **Credential:** whatever the job environment exports as `BUILDKITE_AGENT_ACCESS_TOKEN`, which is the job token when the accept response carried one, otherwise the agent access token ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197), [L636-L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L640)). Token semantics are owned by [BK-AGENT-002](002-authentication-and-credentials.md).

The help text describes the user-facing contract: the uploaded pipeline is added "to the currently running build after the current job", `--replace` replaces "the rest of the existing pipeline with the steps uploaded. Jobs that are already running are not removed", and a file is limited to 500 steps ([`clicommand/pipeline_upload.go` L46-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L46-L75), [L109-L122](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L109-L122)). These are server behaviours: the agent enforces none of them.

## Interaction sequences

### Happy path, with retry of the upload and status polling

One upload per pipeline document. A file with several YAML documents (`---` separators), or several files, produces several uploads in strict sequence: documents are parsed lazily, so the next one is not even parsed until the previous upload has reached `applied` ([`clicommand/pipeline_upload.go` L363-L488](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L363-L488)). Client (observed in a [local experiment](#local-experiments), run `ok`): the second document of a two-document file was posted, under a new UUID, only after the first had polled `applied`.

```mermaid
sequenceDiagram
    autonumber
    participant CLI as buildkite-agent pipeline upload
    participant API as Agent API

    Note over CLI: parse, interpolate, check secrets, sign, apply if_changed
    Note over CLI: uuid := new UUIDv4 (fixed for this document)

    CLI->>API: POST /jobs/{job}/pipelines?async=true<br/>X-Buildkite-Backoff-Sequence: 0<br/>{uuid, pipeline, replace?}
    alt retryable status
        API-->>CLI: 503 (or 429, other 5xx)
    else retryable network error
        API--xCLI: timeout, connection reset, ...
    end
    Note over CLI: wait 5 s (Retry-After ignored here)
    CLI->>API: POST same body, same uuid<br/>X-Buildkite-Backoff-Sequence: 1
    API-->>CLI: 202 Accepted<br/>Location: .../jobs/{job}/pipelines/{uuid}<br/>Retry-After: n
    Note over CLI: check Location job and uuid match the request
    Note over CLI: sleep n s (default 1 s)

    loop at most 60 attempts
        CLI->>API: GET /jobs/{job}/pipelines/{uuid}<br/>X-Buildkite-Backoff-Sequence: k
        alt state pending or processing
            API-->>CLI: 200 {"state":"processing"} [Retry-After: m]
            Note over CLI: wait m s if given, else 5 s
        else state applied
            API-->>CLI: 200 {"state":"applied"}
        end
    end
    Note over CLI: next document, or exit 0
```

### Synchronous acceptance (no polling)

**Open:** whether any server still answers the async route this way, and how the legacy route without `async=true` behaves ([Q-010-04](#open-questions)). Any 2xx other than 202 from the upload request ends the upload successfully with no status poll ([`agent/pipeline_uploader.go` L35-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L35-L72), [L147-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L147-L153); tested by `TestFallbackPipelineUpload` in [`agent/pipeline_uploader_test.go` L140-L287](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader_test.go#L140-L287), whose server answers 200 and fails the test if the status route is called).

```mermaid
sequenceDiagram
    participant CLI as buildkite-agent pipeline upload
    participant API as Agent API
    CLI->>API: POST /jobs/{job}/pipelines?async=true {uuid, pipeline}
    API-->>CLI: 200 OK (body ignored)
    Note over CLI: done, no GET
```

### Duplicate UUID (retry after a lost response)

The agent resends the identical body with the same `uuid` on every retry of the POST, so a server that already accepted the first request sees the same UUID again.

```mermaid
sequenceDiagram
    participant CLI as buildkite-agent pipeline upload
    participant API as Agent API
    CLI->>API: POST ... {uuid: U, ...}
    Note over API: change U accepted and queued
    API--xCLI: response lost (timeout, connection reset)
    Note over CLI: retryable network error, wait 5 s
    CLI->>API: POST ... {uuid: U, ...} (Backoff-Sequence 1)
    Note over API: U already known: do not apply twice (inferred)
    API-->>CLI: 202 Location .../pipelines/U
    CLI->>API: GET .../pipelines/U
    API-->>CLI: 200 {"state":"applied"}
```

### Rejection and failure paths

```mermaid
sequenceDiagram
    participant CLI as buildkite-agent pipeline upload
    participant API as Agent API

    alt upload refused outright
        CLI->>API: POST ... {uuid, pipeline}
        API-->>CLI: 422 {"message":"Step 1 is missing a command"}
        Note over CLI: non-retryable 4xx, stop at once<br/>exit 1, message shown and captured
    else processing ends in rejection
        CLI->>API: POST ...
        API-->>CLI: 202 Location .../pipelines/U
        CLI->>API: GET .../pipelines/U
        API-->>CLI: 200 {"state":"rejected","message":"..."}
        Note over CLI: stop polling, exit 1:<br/>"pipeline upload rejected: ..."
    else status not yet visible
        CLI->>API: GET .../pipelines/U
        API-->>CLI: 404 [Retry-After: m]
        Note over CLI: retried like pending (only 422 stops polling)
    else status 422
        CLI->>API: GET .../pipelines/U
        API-->>CLI: 422
        Note over CLI: stop polling, exit 1
    else never leaves pending
        Note over CLI: after 60 GETs: exit 1<br/>"pipeline upload not yet applied: pending"<br/>the POST is not repeated
    end
```

## State machines

### Client view of one upload

```mermaid
stateDiagram-v2
    [*] --> Posting
    Posting --> Posting: 429 / 5xx / retryable network error / 202 without Location (wait 5 s, max 60 attempts)
    Posting --> Done: 2xx other than 202
    Posting --> Failed: non-retryable 4xx / non-retryable network error / JSON marshal error / attempts exhausted
    Posting --> Settling: 202 with Location
    Settling --> Failed: Location unparseable or job/uuid mismatch
    Settling --> Polling: after Retry-After (default 1 s)
    Polling --> Polling: pending or processing / any error except 422 (wait Retry-After or 5 s, max 60 attempts)
    Polling --> Done: applied
    Polling --> Failed: rejected / failed / unknown state / 422 / attempts exhausted
    Done --> [*]
    Failed --> [*]
```

### Server-side status values

**Server (inferred):** the status values the client recognises suggest this lifecycle; the transitions between them are not visible to the agent ([`agent/pipeline_uploader.go` L199-L215](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L199-L215)).

```mermaid
stateDiagram-v2
    [*] --> pending: change accepted (202)
    pending --> processing
    processing --> applied
    processing --> rejected
    processing --> failed
    pending --> rejected
    pending --> failed
    applied --> [*]
    rejected --> [*]
    failed --> [*]
```

## Operations

### pipeline.upload

| Item | Value |
|------|-------|
| Method and path | `POST /jobs/{job_id}/pipelines?async=true` |
| Client | `api.(*Client).UploadPipeline`, [`api/pipelines.go` L22-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L22-L39) |
| Driver | `agent.(*PipelineUploader).pipelineUploadAsyncWithRetry`, [`agent/pipeline_uploader.go` L111-L168](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L111-L168) |
| Call site | [`clicommand/pipeline_upload.go` L466-L486](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L466-L486) |
| Credential | Job token, or agent access token if the job had none (see [Summary](#summary)) |

**Path.** `{job_id}` is the `--job` value (default `BUILDKITE_JOB_ID`), escaped with `url.PathEscape` and with `.` additionally encoded as `%2E` ([`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). The query string is always exactly `async=true`. URL joining against the configured endpoint is owned by [BK-AGENT-001](001-transport-and-conventions.md).

**Request headers.**

- `Content-Type: application/json`, `Accept: application/json`, `User-Agent`, `Authorization`, server-specified request headers, and `Buildkite-Timeout-Milliseconds` when the context has a deadline: all added by `newRequest` ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)) and owned by [BK-AGENT-001](001-transport-and-conventions.md). The CLI sets no deadline, so in practice `Buildkite-Timeout-Milliseconds` is absent.
- `X-Buildkite-Backoff-Sequence: <n>`: the only header passed through the `headers ...Header` parameter. `n` is the retrier's attempt count before this attempt, so the first request carries `0`, the first retry `1`, and so on ([`agent/pipeline_uploader.go` L123-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L123-L131); [`roko` `AttemptCount`, `MarkAttempt`](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L209-L267)). Client (observed in a [local experiment](#local-experiments), run `e500`): `0`, `1`, `2` on three consecutive POSTs with the same UUID.

**Body.** A JSON object `{uuid, pipeline, replace?}`; see [Wire format](#pipeline-change-request-body). The body is produced by `json.NewEncoder(buf).Encode(body)` with default settings, so it ends with a newline and `<`, `>`, `&` inside strings are escaped as `\u003c`, `\u003e`, `\u0026`. Client (observed in a [local experiment](#local-experiments), run `ok`): the raw body contained `\u003c` for a `<` in a command.

**Responses and the agent's reaction.**

| Response | Agent behaviour | Evidence |
|----------|-----------------|----------|
| `202 Accepted` with `Location` | Treat the API as asynchronous. Read `Retry-After` as seconds (default 1 s if absent or unparseable), validate `Location`, sleep, then poll [`pipeline.upload_status`](#pipelineupload_status). | [L147-L166](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L147-L166), [L74-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L74-L99) |
| `202 Accepted` without `Location` | `resp.Location()` fails; logged as a warning and the POST is **retried** (same UUID) after 5 s. Client (observed in a [local experiment](#local-experiments), run `nolocation`): two 202s without `Location` then a 200 completed successfully after three POSTs. | [L161-L164](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L161-L164) |
| Any other 2xx | Upload complete; no polling. The response body is never read. | [L149-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L149-L153), [`api/pipelines.go` L38](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L38) |
| `429`, any `5xx` (including `529`) | Retry after a constant 5 s. `Retry-After` on these responses is **ignored**. Client (observed in a [local experiment](#local-experiments), run `e500`): two 500s with `Retry-After: 1` were each followed by a 5 s wait. | [`api/retryable.go` L28-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L28-L39), [L99-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L99-L120); `TestFallbackPipelineUpload` (529) |
| Any other 4xx (`400`, `401`, `403`, `404`, `422`, …) | Stop immediately; the command exits 1. The `message` field of a JSON error body is included in the error. | `BreakOnNonRetryable`, [`api/retryable.go` L87-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L87-L120); [`api/client.go` L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523) |
| 3xx | Handled by Go's HTTP client before the agent sees it; see [Q-010-10](#open-questions). | |
| Network error | Retried if `api.IsRetryableError` classifies it as transient (timeouts, connection refused/reset, EOF, DNS failure, HTTP/2 connection lost), otherwise stop. | [`api/retryable.go` L48-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L48-L85) |
| Body cannot be JSON-encoded (`json.MarshalerError`) | Stop immediately; no request is sent. | [L132-L137](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L132-L137) |

The full retry taxonomy is owned by [BK-AGENT-014](014-error-handling-and-reliability.md); the table records only how it applies here.

**Location validation.** **Client:** the `Location` header is resolved against the request URL, and the regular expression `jobs/(?P<jobID>[^/]+)/pipelines/(?P<uploadUUID>[^/]+)` is matched (unanchored) against the resolved URL. If it does not match, or the captured job ID is not byte-equal to the `--job` value, or the captured UUID is not byte-equal to the request `uuid`, the upload fails at once with no retry ([`agent/pipeline_uploader.go` L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L25), [L76-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L76-L95), [L227-L235](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L227-L235)). The agent never requests the `Location` URL; it polls a path it builds itself from the endpoint, job ID and UUID. Consequences for a server:

- **Server (required):** a 202 response MUST carry a `Location` header whose path contains `jobs/{job_id}/pipelines/{uuid}`, with `{job_id}` and `{uuid}` exactly as the agent sent them (unescaped) and no further `/` or query string appended to the UUID segment (a trailing `?x` would become part of the captured UUID and fail the comparison). A relative path such as `/jobs/{job_id}/pipelines/{uuid}` suffices, even when the endpoint has a path prefix. Client (observed in a [local experiment](#local-experiments), run `ok`): with endpoint `…/v3`, `Location: /jobs/job-1/pipelines/{uuid}` was accepted. The match runs on the re-serialised resolved URL (`pipelineStatusURL.String()`, [`agent/pipeline_uploader.go` L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L76)), so byte equality holds for IDs that need no percent-encoding, such as UUIDs; an ID that needs escaping would not compare equal.
- Omitting `Location` does not fail the upload; it causes the agent to POST again, up to 60 times.

**Retry-After on 202.** Parsed by appending `s` and calling `time.ParseDuration`, so integers and decimals (`5`, `0.5`) work, an HTTP-date does not (falls back to 1 s), and a negative value sleeps for zero. The sleep uses `time.Sleep` and is not interrupted by cancellation ([`agent/pipeline_uploader.go` L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L74), [L157-L159](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L157-L159)).

**Retry, deduplication and idempotency.**

- **Client:** up to 60 attempts with a constant 5 s interval and no jitter (`defaultAttempts`, `defaultSleepDuration`, [L19-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L19-L23), [L117-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L117-L121); roko adds jitter only when asked, [`retrier.go` L195-L205](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L195-L205)). The last attempt is not followed by a sleep, so 60 consecutive failures produce 59 sleeps and return the last error (`TestFallbackPipelineUpload` case `61_529s`), and success on the 60th attempt comes after 59 sleeps (case `60_529s`). Excluding request time, the POST phase lasts at most about 295 s; each request also has the transport timeout owned by [BK-AGENT-001](001-transport-and-conventions.md).
- **Client:** the UUID is generated once per pipeline document with `uuid.New()` (random, version 4, canonical 36-character lower-case form) ([`api/uuid.go` L5-L7](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/uuid.go#L5-L7), [`clicommand/pipeline_upload.go` L471-L475](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L471-L475)). The same `PipelineChange` value, and so the same UUID and byte-identical body, is sent on every retry; the struct comment says so explicitly: "We keep this constant during retry loops so that work is not repeated on the API server" ([`api/pipelines.go` L8-L15](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L8-L15)). A new invocation of the command, including a retried job, generates new UUIDs.
- **Server (inferred):** the server treats `uuid` as an idempotency key within the job, so a repeated POST with a UUID it has already accepted does not apply the change a second time. This rests on the struct comment "We keep this constant during retry loops so that work is not repeated on the API server" ([`api/pipelines.go` L10-L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L10-L11)); without it, any lost 202 (network timeout, proxy 5xx after the server committed) would duplicate the uploaded steps.
- **Server (inferred):** a repeated POST receives the same success response as the original (202 with the same `Location`). This rests on the client: any 4xx other than 429 stops the agent and fails the step even though the change was accepted. The real behaviour is [Q-010-01](#open-questions).
- **Server (inferred):** UUIDs are scoped to the job in the path (the status route is `/jobs/{job}/pipelines/{uuid}`), but because they are random v4 values a server may also treat them as globally unique.

**Ordering and concurrency.** **Client:** one command invocation sends its documents one at a time and waits for each to be applied before sending the next, so changes from one invocation reach the server in source order. Separate invocations (for example, two upload commands run in parallel in one job, or uploads from parallel jobs) are not coordinated by the agent. **Server (inferred):** to preserve the user-visible order of a multi-document upload, the server applies changes from a job in the order it accepts them; see [Q-010-09](#open-questions).

**Preconditions.** `--job` and an access token must be non-empty, or the command fails before any request ([`clicommand/pipeline_upload.go` L455-L464](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L455-L464)). **Server (inferred):** the job is running and the credential belongs to it. **Open:** which statuses the server returns for an upload from a finished or cancelled job or with an expired token ([Q-010-08](#open-questions)); the agent fails at once on these during POST but retries them while polling. **Client:** the agent's own diagnosis of a 401/403 is "Run the upload in the job the token belongs to, while it is running" ([L532-L548](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L532-L548)).

**Server semantics.**

- **Server (inferred):** the steps of the change are inserted into the build immediately after the uploading job's step, per the help text "adds it to the currently running build after the current job". Successive uploads from one job each land after that job; whether a later upload goes before or after an earlier one's steps is not stated by the agent ([Q-010-05](#open-questions)).
- **Server (inferred):** with `replace: true`, steps of the build that have not yet started are removed and replaced by the uploaded steps; jobs already running are left alone (help text, [L114-L118](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L114-L118)).
- **Server (inferred):** a pipeline-level `env` in the change applies to the jobs created from that change. This is also required for signed steps to verify: the signature covers the pipeline `env` as `env::NAME` fields, and the verifying agent compares them with the job's environment ([BK-AGENT-006](006-job-acquisition.md)).
- **Client:** before signing, the agent merges the pipeline-level `secrets` list into each command step (step entries win, deduplicated by `environment_variable`) before signing and then removes it again, so a signed step's signature covers secrets the step does not list itself ([`clicommand/tool_sign.go` L231-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L231-L300), `TestPipelineUploadSigningMergesPipelineLevelSecrets` in [`clicommand/pipeline_upload_test.go` L97-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload_test.go#L97-L193)). The test comment records that persisting the merged secret on the step would make "the backend see an explicit step-level secret, which it can reject as conflicting with a step env var of the same name". Only secrets with a non-empty `environment_variable` are merged, so an object-form secret that has only `key` is not covered by the signature, and duplicate pipeline-level entries for one variable are reduced to the first ([L269-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L269-L300)). The code comment there says the backend "only honours one of them". What the server must do with pipeline-level secrets for signed steps is owned by [BK-AGENT-006](006-job-acquisition.md), with secret delivery in [BK-AGENT-012](012-secrets-oidc-repository-credentials.md).
- **Server (inferred):** the server validates the pipeline and refuses invalid ones either synchronously with 422 and a JSON `message` (as the agent's own test server does, [`clicommand/pipeline_upload_test.go` L1254-L1260](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload_test.go#L1254-L1260)) or asynchronously through `rejected`. **Open:** which checks happen at POST (422) and which later (`rejected`), and where the 500-step limit is enforced ([Q-010-06](#open-questions)). The agent maps 400 and 422 to "Fix the pipeline definition so that Buildkite accepts it" ([L536-L538](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L536-L538)).
- **Client:** a signature covers `command`, `env`, `plugins`, `matrix`, `repository_url`, `checkout`, `artifact_paths`, the step's secrets merged with the pipeline-level ones, and the pipeline `env` as `env::NAME` fields. The agent uploads each step's original `secrets` list, not the merged one ([`clicommand/pipeline_upload.go` L414-L435](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L414-L435)). What the job payload must contain for these signatures to verify is owned by [BK-AGENT-006](006-job-acquisition.md).

**Side effects outside the API.** On any failure the command reports a captured error with code `buildkite.pipeline_upload_failed` through the Local Job API, if `BUILDKITE_CAPTURE_AGENT_ERRORS` and `BUILDKITE_AGENT_JOB_API_CAPTURE_ERROR` are both `true` ([`clicommand/pipeline_upload.go` L494-L530](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L494-L530), [`clicommand/capture_agent_error.go` L19-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L19-L35)). For upload-stage failures the message includes the server's error text (for example the 422 `message`), with values of variables matching `--redacted-vars` replaced by `[REDACTED]` (`TestPipelineUploadFailuresAreCaptured`, [L1254-L1358](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload_test.go#L1254-L1358)). How that report reaches the control plane is owned by [BK-AGENT-007](007-job-execution-lifecycle.md).

### pipeline.upload_status

| Item | Value |
|------|-------|
| Method and path | `GET /jobs/{job_id}/pipelines/{uuid}` |
| Client | `api.(*Client).PipelineUploadStatus`, [`api/pipelines.go` L41-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L41-L57) |
| Driver | `agent.(*PipelineUploader).pollForPiplineUploadStatus`, [`agent/pipeline_uploader.go` L170-L217](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L170-L217) |
| Called from | `Upload`, only after a 202 from [`pipeline.upload`](#pipelineupload) whose `Location` validated ([L97-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L97-L99)) |
| Credential | Same as [`pipeline.upload`](#pipelineupload) |

**Path.** Both segments are escaped as for the upload. `{uuid}` is the request UUID, not the value parsed from `Location` (they have already been checked equal).

**Request.** No body, so no `Content-Type`. Headers as for the upload, with its own `X-Buildkite-Backoff-Sequence` counter. Client (observed in a [local experiment](#local-experiments), runs `ok` and `e404`): the first GET carried `0`.

**Response.** On 2xx the body is decoded as JSON into `{state, message}` ([`api/pipelines.go` L17-L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L17-L20)); unknown fields are ignored. See [Wire format](#pipeline-upload-status-response-body).

| Outcome | Agent behaviour |
|---------|-----------------|
| `state: "applied"` | Success. `message` ignored. **Open:** whether `message` carries anything meaningful in non-terminal or `applied` states ([Q-010-11](#open-questions)). |
| `state: "pending"` or `"processing"` | Poll again after `Retry-After` seconds if the response has a parseable one, else 5 s. Logged at info level. |
| `state: "rejected"` or `"failed"` | Stop; the command fails with `pipeline upload <state>: <message>` and exits 1. **Open:** what distinguishes the two on the server, and whether `failed` can leave a change partly applied ([Q-010-02](#open-questions)). |
| Any other `state`, including empty or missing | Stop; fails with `unexpected pipeline upload state from API: <state>`. |
| `422` | Stop; fails with the error. |
| Any other error: other 4xx (including `404`, `401`), 5xx, `429`, network errors, or a 2xx body that is not JSON | Logged as a warning and retried after `Retry-After` if present, else 5 s. Unlike the upload, the poll does **not** call `BreakOnNonRetryable`, so non-422 4xx responses are retried. |

Evidence: [`agent/pipeline_uploader.go` L185-L215](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L185-L215); `TestAsyncPipelineUpload` cases `applied`, `rejected` and `pending` ([`agent/pipeline_uploader_test.go` L19-L138](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader_test.go#L19-L138)). Client (observed in a [local experiment](#local-experiments), run `e404`): two `404`s with `Retry-After: 1` followed by `applied` succeeded, each 404 waiting 1 s. For error responses the retry log line is written before `Retry-After` is applied ([`agent/pipeline_uploader.go` L185-L196](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L185-L196)), so it says "Retrying in 5s" even when the real wait is shorter. For `pending` and `processing` the interval is set before logging ([`agent/pipeline_uploader.go` L202-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L202-L206)), so the log shows the `Retry-After` value.

**404 while the change is being created.** **Client:** a 404 is treated as transient and retried within the polling budget. **Open:** whether the real server ever answers 404 before the change is visible to the status route is unknown ([Q-010-03](#open-questions)).

**Polling budget.** **Client:** at most 60 GETs, 59 waits. With the default 5 s interval that is about 295 s plus request time; a server can stretch or shorten each wait with `Retry-After`. When the budget runs out the last error is returned ("pipeline upload not yet applied: pending"), the command exits 1, and the POST is **not** repeated. The polling is cancellable through the command's context (roko's sleep selects on `ctx.Done()`, [`retrier.go` L347-L370](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L347-L370)).

**Server (required):**

- For a UUID it answered with 202, the server MUST eventually answer this route with a 2xx JSON body whose `state` is `applied` (on success) or `rejected` / `failed` (on failure). Any other string fails the upload.
- While processing, it MUST answer `pending` or `processing` (or a retryable error) rather than any other state.
- It MUST NOT answer 422 for a change that may still be applied, because the agent stops at once on 422.

**Server (inferred):** the server reaches a terminal state within about five minutes of the first poll at the default interval, or sends larger `Retry-After` values, because otherwise the 60-poll budget ends the command with an error even if the change is applied later.

**Client:** for `rejected` and `failed`, the agent prints `message` verbatim as the reason.

**Idempotency.** GET is safe and the agent repeats it freely.

## Client-side processing that shapes the payload

Everything below happens in [`clicommand/pipeline_upload.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go) before any request. It determines what a server receives and which errors never reach it. go-pipeline v0.19.1 and roko v1.4.0 are the versions pinned by [`go.mod` L26-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L26-L29).

1. **Input discovery** ([L237-L313](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L237-L313)). Positional file arguments, in order; else standard input if readable; else exactly one of `buildkite.{yml,yaml,json}`, `.buildkite/pipeline.{yml,yaml,json}`, `buildkite/pipeline.{yml,yaml,json}` (more than one or none is an error). Zero-byte files are rejected. JSON is parsed as YAML. Input that holds no YAML document (comments only, or empty standard input) yields no pipeline, so the command sends nothing and exits 0. Client (observed in a [local experiment](#local-experiments), dry-run probes): a comment-only file produced no output and exit status 0.
2. **Parsing** with `pipeline.ParseAll`, which yields one pipeline per YAML document ([`parser.go` L65-L87](https://github.com/buildkite/go-pipeline/blob/v0.19.1/parser.go#L65-L87)). Each document becomes a separate upload with its own UUID. A top-level sequence is treated as the `steps` list. Parse warnings (unknown step types, an empty pipeline, and so on) are logged and the upload continues, unless `--reject-parse-warnings` is set ([L744-L766](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L744-L766)).
3. **Interpolation**, unless `--no-interpolation` ([L768-L808](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L768-L808)). The environment is the command's process environment, with `BUILDKITE_COMMIT` first resolved to a full SHA with `git rev-parse` unless `BUILDKITE_SKIP_CHECKOUT` is true ([L550-L567](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L550-L567)). The pipeline `env` block is interpolated first, in order, and its results are added to the interpolation environment; then every string in steps, `checkout` and other top-level keys is interpolated in place ([`pipeline.go` L89-L142](https://github.com/buildkite/go-pipeline/blob/v0.19.1/pipeline.go#L89-L142)). `$$VAR` becomes a literal `$VAR` in the payload, to be expanded when the job runs; with `--no-interpolation` it stays `$$VAR` and the `env` block is sent uninterpolated. Client (observed in a [local experiment](#local-experiments), run `ok` and dry-run probes): `echo $$X` was sent as `echo $X`, and as `echo $$X` with `--no-interpolation`. The interpolation environment is created once per command ([`clicommand/pipeline_upload.go` L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L315)) and passed to every document ([`clicommand/pipeline_upload.go` L368](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L368)), and `Interpolate` adds each pipeline `env` entry to it, so a later document, in the same file or a later file, is interpolated with the `env` values of earlier ones. Client (observed in a [local experiment](#local-experiments), dry-run probes): after a first document declaring `env: {A: one}`, a second document's `echo $A` was sent as `echo one`. The `interpolation-prefers-runtime-env` experiment makes existing process variables win over same-named pipeline `env` entries during interpolation ([`internal/experiments/experiments.go` L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L28)). **Client:** the process environment, including `BUILDKITE_*` variables, is used only as an interpolation source; it is not added to the payload. Only values the pipeline text references, and the pipeline's own `env` block, end up in it.
4. **Secret detection** ([L374-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L374-L382), [L631-L742](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L631-L742)). If `--redacted-vars` is non-empty (default patterns `*_PASSWORD`, `*_SECRET`, `*_TOKEN`, `*_PRIVATE_KEY`, `*_SSH_KEY`, `*_ACCESS_KEY`, `*_SECRET_KEY`, `*_CONNECTION_STRING`, `*_API_KEY`, [`clicommand/global.go` L147-L164](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L147-L164)), the agent serialises the pipeline to JSON and searches it for the values of matching variables in the interpolation environment (the process environment plus any variables the pipeline `env` blocks declared; see step 3). It also treats matching names in the pipeline `env`, command-step `env` (including inside groups) and trigger `build.env` maps as secrets unless the value is a bare `$VAR` substitution ([`clicommand/pipeline_upload.go` L569-L613](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L569-L613)). Values shorter than `redact.LengthMin` (6 bytes, [`internal/redact/redact.go` L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/redact/redact.go#L25)) are not matched; the agent only warns about them ([`clicommand/pipeline_upload.go` L722-L726](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L722-L726)). Detection runs before the dry-run branch, so `--dry-run` can also fail with exit 1. Any hit **rejects the upload locally** (exit 1, no request) unless `--allow-secrets` is set, in which case it warns and uploads unchanged. **Client:** the agent never redacts the payload; it either refuses or sends the values as they are.
5. **Signing** ([L384-L436](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L384-L436)). If a key is configured (`--signing-aws-kms-key`, else `--signing-gcp-kms-key`, else `--jwks-file` with `--jwks-key-id`), `signature.SignSteps` adds a `signature` object to every command step, recursing into groups ([`signature/steps.go` L37-L71](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/steps.go#L37-L71)). Signed fields are `command`, `env`, `plugins`, `matrix`, `repository_url` (from `BUILDKITE_REPO`), `secrets` and `checkout` when non-empty, `artifact_paths` (always enabled by this command, [L426](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L426); `TestPipelineUploadSignsArtifactPathsByDefault`, [L195-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload_test.go#L195-L238)), and one `env::NAME` field per pipeline `env` entry not overridden by the step `env` ([`signature/pipeline_invariants.go` L32-L76](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/pipeline_invariants.go#L32-L76)). The value is a compact JWS with a detached payload. The protected header carries `kid` when the signer has a key ID: JWKS keys, and the AWS KMS signer, whose key ID is the key ARN ([`internal/cryptosigner/aws/kms.go` L114-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cryptosigner/aws/kms.go#L114-L115)); the GCP KMS signer has no key ID and sends no `kid` ([`internal/cryptosigner/gcp/kms.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cryptosigner/gcp/kms.go)) ([`signature/sign.go` L102-L179](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/sign.go#L102-L179), `kid` at L157-L164). Signing refuses a pipeline containing a step of unknown type. Steps that are not command steps (wait, input/block, trigger) get no signature; group steps are recursed into. Before signing, pipeline-level `secrets` are merged into each command step, step entries first ([`clicommand/tool_sign.go` L231-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L231-L300)). Each step's original list is restored before upload ([`clicommand/pipeline_upload.go` L414-L436](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L414-L436)), so the upload carries pipeline-level secrets only at the top level. The job-side rule that follows from this is owned by [BK-AGENT-006](006-job-acquisition.md). The job runner passes the agent's signing configuration into the job environment so that uploads sign by default when the agent has a key ([`agent/job_runner.go` L783-L804](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L783-L804)). Verification is [BK-AGENT-006](006-job-acquisition.md)'s.
6. **`if_changed`** ([L945-L1065](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L945-L1065)). Applied after signing. The key is always deleted from command, group and trigger steps, with the comment "It is not yet understood by the backend". When `--apply-if-changed` is on (the default) and no changed file matches, the step gains `"skip": "No changed files matched if_changed."`. `skip` is not a signed field, so adding it does not invalidate the signature. **Open:** whether the server checks signatures at upload time, and how it treats `skip` here or an `if_changed` sent by an older agent ([Q-010-07](#open-questions)). **Client:** `if_changed` never reaches the server.
7. **Dry run.** With `--dry-run`, the processed pipeline is printed (JSON by default, or YAML with `--format yaml`) and no request is made. `--job` is not required, but `--agent-access-token` still is, because the shared API flag is validated as required ([`clicommand/global.go` L410](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L410)). Client (observed in a [local experiment](#local-experiments), dry-run probes): without a token the dry run exited 1 with "Missing agent-access-token" ([L444-L453](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L444-L453)). The JSON is the same value sent as `pipeline`, differing only in indentation and HTML escaping, which makes it a convenient fixture source.
8. **Upload** with a fresh UUID, `replace` from `--replace`, and `pipeline` set to the processed `*pipeline.Pipeline`. The first error ends the command; earlier documents that were applied stay applied.

## Wire format

### Pipeline change request body

`api.PipelineChange` ([`api/pipelines.go` L8-L15](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L8-L15)).

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `uuid` | string | always | | UUIDv4, lower case, 36 characters. Idempotency key; constant across retries of one document. |
| `pipeline` | object | always | | The processed pipeline (Go type `any`, in practice always `*pipeline.Pipeline`). See below. |
| `replace` | boolean | omitted when false | `false` | `omitempty`: the agent never sends `"replace": false`. |

**Server (required):** a server MUST accept a body with `replace` absent and treat that as `false`.

### The `pipeline` object

`pipeline.Pipeline` is serialised with `inlineFriendlyMarshalJSON`: known fields are taken by their `yaml` tag names, unknown top-level keys from the original document are merged in from `RemainingFields`, known fields win on a name clash, and everything is marshalled as a Go map, so **object keys come out sorted** ([`pipeline.go` L15-L30](https://github.com/buildkite/go-pipeline/blob/v0.19.1/pipeline.go#L15-L30), [`json.go` L14-L73](https://github.com/buildkite/go-pipeline/blob/v0.19.1/json.go#L14-L73)). The exception is `env`, an ordered map that keeps source order ([`ordered/map.go` L319-L344](https://github.com/buildkite/go-pipeline/blob/v0.19.1/ordered/map.go#L319-L344)). Order matters to a server only in `env`, where later entries may have been interpolated from earlier ones.

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `steps` | array | always | Never `null`; an empty or missing list is sent as `[]` (with a local warning). The go-pipeline comment says "Server side expects a sequence" ([`pipeline.go` L63-L67](https://github.com/buildkite/go-pipeline/blob/v0.19.1/pipeline.go#L63-L67)). |
| `env` | object of string to string | omitted when the key is absent | An explicit `env: {}` is sent as `{}`: `omitempty` skips only nil pointers here ([`json.go` L75-L98](https://github.com/buildkite/go-pipeline/blob/v0.19.1/json.go#L75-L98)). Interpolated values; source order preserved. Client (observed in a [local experiment](#local-experiments), dry-run probes): `env: {}` was sent as `"env": {}`. |
| `secrets` | array of secret objects | omitted when empty | Pipeline-level secrets, each `{"key", "environment_variable"?}`. The string shorthand `- NAME` is expanded to `{"key":"NAME","environment_variable":"NAME"}`, and the map shorthand `{ENV: key}` to one object per entry ([`secrets.go` L20-L90](https://github.com/buildkite/go-pipeline/blob/v0.19.1/secrets.go#L20-L90)). Client (observed in a [local experiment](#local-experiments), run `ok`): the string form was expanded this way. |
| `checkout` | object | omitted when the key is absent | Pipeline-level checkout settings. An explicit `checkout: {}` is sent as `{}`. Client (observed in a [local experiment](#local-experiments), dry-run probes). |
| any other key | any | as written | Unknown top-level keys pass through, interpolated (for example `agents`, `notify`). |

Steps are normalised by go-pipeline ([`steps.go` L59-L171](https://github.com/buildkite/go-pipeline/blob/v0.19.1/steps.go#L59-L171)). The full step schema belongs to go-pipeline and the Buildkite pipeline syntax; the normalisations a server will see are:

- **Command steps** ([`step_command.go` L17-L129](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command.go#L17-L129)): `commands` / `command` (string or list) become one `command` string joined with `\n`, always present, even if empty, for plugin-only steps. `name` becomes `label`; `id` / `identifier` become `key`. `artifacts` / `artifact_paths` (a `;`-separated string or a list) become an `artifact_paths` list; `type: "script"` and `type: "command"` are recognised. Optional `signature: {"algorithm", "signed_fields", "value"}`. The typed fields `key`, `label`, `command`, `plugins`, `secrets`, `env`, `signature`, `matrix`, `cache`, `checkout` and `artifact_paths` are re-serialised from go-pipeline's model rather than passed through: for example step `env` values are coerced to strings, so `A: 1` is sent as `"A": "1"`. Other keys (`agents`, `if`, `depends_on`, `timeout_in_minutes`, `retry`, `soft_fail`, `skip`, …) pass through as parsed. Client (observed in a [local experiment](#local-experiments), dry-run probes): `env: {A: 1}` was sent as `{"A": "1"}`, and `block: ~` as `{"block": null}`.
- **Plugins** become a list of one-key objects whose key is the canonical source (for example `docker#v5.0.0` becomes `github.com/buildkite-plugins/docker-buildkite-plugin#v5.0.0`) and whose value is the configuration, or `null` when there is none or it is empty ([`plugin.go` L26-L60](https://github.com/buildkite/go-pipeline/blob/v0.19.1/plugin.go#L26-L60)). Client (observed in a [local experiment](#local-experiments), run `ok`): `docker#v5.0.0` was sent under its canonical source.
- **Wait steps** are the string `"wait"` (or the original scalar such as `"waiter"`) when written as a scalar or as an empty map, otherwise their map ([`step_wait.go` L15-L35](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_wait.go#L15-L35)). **Input / block steps** keep their scalar (`"block"`, `"input"`, `"manual"`) or map ([`step_input.go` L18-L38](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_input.go#L18-L38)). **Trigger steps** are their map. **Group steps** carry `group` (from `group`, `label` or `name`), `key`, a nested `steps` array and other keys.
- **Unknown steps** (an unrecognised `type`, no inferable type, or a map that failed to decode) are sent as written, after interpolation ([`step_unknown.go` L19-L31](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_unknown.go#L19-L31)). **Client:** the agent does not guarantee that each element of `steps` is a known step type; unknown ones arrive as arbitrary JSON.
- `if_changed` never appears. `skip` may have been added by the agent (see [processing step 6](#client-side-processing-that-shapes-the-payload)).

Example: the first POST body of run `ok` invoked with `--replace`, reformatted for reading; Client (observed in a [local experiment](#local-experiments)). It used `--replace` and no signing key, and `if_changed` matched nothing. The source YAML used `name`, `commands`, `artifacts: "a/*;b/*"`, `if_changed`, a `docker#v5.0.0` plugin, `$FOO` and `$$RUNTIME`, a string-form secret and `env: {FOO: bar-$BUILDKITE_BRANCH}` with `BUILDKITE_BRANCH=main`. The agent escapes `<` in `<tag>` as `\u003c` on the wire.

```json
{
  "uuid": "abd74a7c-5e45-4c1c-a10b-b193b20fc5a2",
  "pipeline": {
    "env": { "FOO": "bar-main" },
    "secrets": [
      { "environment_variable": "DB_PASSWORD", "key": "DB_PASSWORD" }
    ],
    "steps": [
      {
        "artifact_paths": ["a/*", "b/*"],
        "command": "echo bar-main\necho $RUNTIME \u003ctag\u003e",
        "label": ":hammer: build",
        "plugins": [
          { "github.com/buildkite-plugins/docker-buildkite-plugin#v5.0.0": { "image": "alpine" } }
        ],
        "skip": "No changed files matched if_changed."
      },
      "wait",
      { "block": "Deploy?" },
      { "build": { "env": { "X": "y" } }, "trigger": "other" },
      { "group": "g", "steps": [ { "command": "echo nested" } ] }
    ]
  },
  "replace": true
}
```

A command step signed with a JWKS key additionally carries a `signature` (illustrative; `value` shortened):

```json
{
  "command": "echo hello",
  "signature": {
    "algorithm": "EdDSA",
    "signed_fields": ["artifact_paths", "command", "env", "matrix", "plugins", "repository_url"],
    "value": "eyJhbGciOiJFZERTQSIsImtpZCI6InRlc3Qta2V5In0..<signature>"
  }
}
```

`signed_fields` is sorted ([`signature/sign.go` L113-L118](https://github.com/buildkite/go-pipeline/blob/v0.19.1/signature/sign.go#L113-L118)); `value` is a compact JWS with an empty payload segment (detached payload).

### Upload response

| Item | Notes |
|------|-------|
| Status | `202` for asynchronous processing; any other 2xx means "done". |
| `Location` | Required with 202; see [Location validation](#pipelineupload). |
| `Retry-After` | Optional with 202; decimal seconds before the first status poll; default 1. |
| Body | Ignored for 2xx. For errors, a JSON object with `message` is shown to the user (format owned by [BK-AGENT-001](001-transport-and-conventions.md)). |

```http
HTTP/1.1 202 Accepted
Location: /jobs/0190b6b2-8f3e-4c1d-9a6e-1a2b3c4d5e6f/pipelines/abd74a7c-5e45-4c1c-a10b-b193b20fc5a2
Retry-After: 1
Content-Length: 0
```

### Pipeline upload status response body

`api.PipelineUploadStatus` ([`api/pipelines.go` L17-L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L17-L20)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `state` | string | required | Exactly one of `pending`, `processing`, `applied`, `rejected`, `failed` (case-sensitive). Missing or empty fails the upload. |
| `message` | string | optional | Shown to the user for `rejected` and `failed`; ignored otherwise. Missing decodes as empty. |

Unknown fields are ignored. The optional `Retry-After` response header sets the wait before the next poll for `pending` / `processing` and for error responses.

```json
{ "state": "processing", "message": "" }
```

```json
{ "state": "rejected", "message": "Pipeline has too many steps" }
```

## Configuration and gates

None of these flags changes the HTTP shape of the two operations; they change only the payload or whether a request is made.

| Flag | Environment variable | Effect on the protocol |
|------|----------------------|------------------------|
| `--job` | `BUILDKITE_JOB_ID` | `{job_id}` in both paths. |
| `--agent-access-token`, `--endpoint`, `--no-http2`, `--debug-http`, `--trace-http` | `BUILDKITE_AGENT_ACCESS_TOKEN`, `BUILDKITE_AGENT_ENDPOINT`, … | Credential and transport ([BK-AGENT-001](001-transport-and-conventions.md), [BK-AGENT-002](002-authentication-and-credentials.md)). |
| `--replace` | `BUILDKITE_PIPELINE_REPLACE` | Sends `"replace": true`. |
| `--dry-run`, `--format` | `BUILDKITE_PIPELINE_UPLOAD_DRY_RUN`, `BUILDKITE_PIPELINE_UPLOAD_DRY_RUN_FORMAT` | No request at all. |
| `--no-interpolation` | `BUILDKITE_PIPELINE_NO_INTERPOLATION` | Payload strings keep `$VAR` references and `$$VAR` escapes; the `env` block is not interpolated; `BUILDKITE_COMMIT` is not resolved. |
| `--redacted-vars`, `--allow-secrets` | `BUILDKITE_REDACTED_VARS`, `BUILDKITE_AGENT_PIPELINE_UPLOAD_ALLOW_SECRETS` | Local refusal of pipelines containing secret values. |
| `--reject-parse-warnings` | `BUILDKITE_AGENT_PIPELINE_UPLOAD_REJECT_PARSE_WARNINGS` | Local refusal of pipelines with parse warnings. |
| `--apply-if-changed`, `--git-diff-base`, `--fetch-diff-base`, `--changed-files-path` | `BUILDKITE_AGENT_APPLY_IF_CHANGED` or `BUILDKITE_AGENT_APPLY_SKIP_IF_UNCHANGED`, `BUILDKITE_GIT_DIFF_BASE`, `BUILDKITE_FETCH_DIFF_BASE`, `BUILDKITE_CHANGED_FILES_PATH` | Whether steps gain `skip`. |
| `--jwks-file`, `--jwks-key-id`, `--signing-aws-kms-key`, `--signing-gcp-kms-key`, `--debug-signing` | `BUILDKITE_AGENT_JWKS_FILE`, `BUILDKITE_AGENT_JWKS_KEY_ID`, `BUILDKITE_AGENT_AWS_KMS_KEY`, `BUILDKITE_AGENT_GCP_KMS_KEY`, `BUILDKITE_AGENT_DEBUG_SIGNING` | Adds `signature` to command steps. |
| experiment `interpolation-prefers-runtime-env` | `BUILDKITE_AGENT_EXPERIMENT` | Changes interpolated values only. |

Flag definitions: [`clicommand/pipeline_upload.go` L113-L202](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L113-L202). The constants `defaultAttempts = 60`, `defaultSleepDuration = 5s` and `defaultSleepAfterUploadDuration = 1s` are not configurable ([`agent/pipeline_uploader.go` L19-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L19-L23)). The agent sends no capability flag announcing asynchronous upload support; it is signalled only by the `async=true` query parameter on every upload.

## Local experiments

Statements marked "observed in a local experiment" are **Client** evidence from running the real agent at the baseline commit against a stub server. They support the source reading; they say nothing about the real Buildkite backend.

**Build.** In the agent checkout at `1b991151183e6b644b1cb8a1710281e62d161e31`, with Go module cache populated: `go build -o /path/to/bk .`. This writes only the output binary and leaves the working tree unchanged.

**Stub server.** A single-threaded Python `http.server` on `127.0.0.1` that prints each request's method, path, headers and JSON body. Its behaviour per run:

| Run | `POST …/pipelines?async=true` | `GET …/pipelines/{uuid}` |
|-----|-------------------------------|--------------------------|
| `ok` | 202, `Location: /jobs/{job}/pipelines/{uuid}` (job taken from the request path, uuid from the body), `Retry-After: 1` | first: 200 `{"state":"processing","message":""}` with `Retry-After: 1`; then 200 `{"state":"applied","message":""}` |
| `sync` | 200, empty body | not expected |
| `reject` | as `ok` | 200 `{"state":"rejected","message":"Pipeline has too many steps"}` |
| `e404` | as `ok` | first two: 404 `{"message":"not found"}` with `Retry-After: 1`; then `applied` |
| `e422post` | 422 `{"message":"Step 1 is missing a command"}` | not expected |
| `e500` | first two: 500 `{"message":"boom"}` with `Retry-After: 1`; then as `ok` | `applied` |
| `nolocation` | first two: 202 with no `Location`; then 200 | not expected |

**Invocation.** With a clean environment (`env -i PATH=… HOME=…`):

```bash
bk pipeline upload --endpoint http://127.0.0.1:PORT --agent-access-token t --job job-1 simple.yml
```

where `simple.yml` is `steps: [{command: echo hi}]`. Run `ok` used `--endpoint http://127.0.0.1:PORT/v3` with `BUILDKITE_BRANCH=main` and `BUILDKITE_CHANGED_FILES_PATH=/dev/null` set, and this two-document file:

```yaml
env:
  FOO: bar-$BUILDKITE_BRANCH
secrets:
  - DB_PASSWORD
steps:
  - name: ":hammer: build"
    commands:
      - echo $FOO
      - echo $$RUNTIME <tag>
    artifacts: "a/*;b/*"
    if_changed: "nomatch/**"
    plugins:
      - docker#v5.0.0:
          image: alpine
  - wait
  - block: "Deploy?"
  - trigger: other
    build:
      env:
        X: y
  - group: g
    steps:
      - command: echo nested
---
steps:
  - command: echo doc2
```

The example body in [Wire format](#the-pipeline-object) is the first POST of run `ok` with `--replace` added to the invocation; that run also showed the job-ID check failing when the stub returned a `Location` whose job segment did not match the request.

**Results recorded.** Request order, `X-Buildkite-Backoff-Sequence` values, UUID constancy across retries, wall-clock time per run (`e500` 11 s, `nolocation` 10 s, `e404` 3 s), exit status (0 for `ok`, `sync`, `e404`, `e500`, `nolocation`; 1 for `reject`, `e422post`) and the agent's log lines.

**Dry-run probes.** Run `bk pipeline upload --dry-run --agent-access-token x p.yml` in a clean environment (`env -i PATH=… HOME=…`) with these `p.yml` contents and read standard output: `env: {}` plus one step; `checkout: {}` plus one step; a two-document file whose first document declares `env: {A: one}` and whose second runs `echo $A`; a comment-only file; a step with `env: {A: 1}` followed by `- block: ~`; a step `echo $$X`, with and without `--no-interpolation`. Omitting `--agent-access-token` shows the required-flag failure.

<details><summary>Stub server (Python 3, standard library only; usage: <code>python3 -I server.py PORT RUN</code>)</summary>

```python
"""Fake Agent API for observing pipeline upload traffic.

Scenario via argv[2]:
  ok        POST -> 202 + Location + Retry-After 1; GET -> processing once, then applied
  sync      POST -> 200 empty
  reject    POST -> 202; GET -> rejected with message
  nolocation POST -> 202 without Location (first two times), then 200
  e404      POST -> 202; GET -> 404 twice, then applied
  e422post  POST -> 422 {"message": "..."}
  e500      POST -> 500 twice then 202; GET -> applied
"""
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(sys.argv[1])
SCENARIO = sys.argv[2]
state = {"post": 0, "get": 0}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _dump(self, body):
        print(json.dumps({
            "method": self.command,
            "path": self.path,
            "headers": {k: v for k, v in self.headers.items()},
            "body": json.loads(body) if body else None,
            "raw_has_u003c": "\\u003c" in body,
        }, indent=1), flush=True)

    def _send(self, code, obj=None, headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        data = b""
        if obj is not None:
            data = json.dumps(obj).encode()
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n).decode()
        self._dump(body)
        state["post"] += 1
        p = state["post"]
        uuid = json.loads(body)["uuid"]
        parts = self.path.split("?")[0].split("/")
        job = parts[parts.index("jobs") + 1]
        loc = {"Location": f"/jobs/{job}/pipelines/{uuid}", "Retry-After": "1"}
        if SCENARIO == "sync":
            return self._send(200)
        if SCENARIO == "e422post":
            return self._send(422, {"message": "Step 1 is missing a command"})
        if SCENARIO == "e500" and p <= 2:
            return self._send(500, {"message": "boom"}, {"Retry-After": "1"})
        if SCENARIO == "nolocation":
            if p <= 2:
                return self._send(202)
            return self._send(200)
        return self._send(202, None, loc)

    def do_GET(self):
        self._dump("")
        state["get"] += 1
        g = state["get"]
        if SCENARIO == "reject":
            return self._send(200, {"state": "rejected", "message": "Pipeline has too many steps"})
        if SCENARIO == "e404" and g <= 2:
            return self._send(404, {"message": "not found"}, {"Retry-After": "1"})
        if SCENARIO == "ok" and g == 1:
            return self._send(200, {"state": "processing", "message": ""}, {"Retry-After": "1"})
        return self._send(200, {"state": "applied", "message": ""})


HTTPServer(("127.0.0.1", PORT), H).serve_forever()
```

</details>

## Open questions

- **Q-010-01:** What does the real server return for a repeated POST whose `uuid` it has already accepted, or already applied: 202 with the same `Location`, 200, or an error such as 409/422? The agent needs any 2xx (202 with a valid `Location`) to continue; any non-429 4xx fails the step even though the change was applied.
- **Q-010-02:** What distinguishes `rejected` from `failed` on the server (validation versus internal error)? Both are terminal and treated the same by the agent. Is a `failed` change partially applied?
- **Q-010-03:** Does the real server ever answer 404 on the status route between accepting a change and recording it? The agent retries 404 there, which suggests the server might, but there is no direct evidence.
- **Q-010-04:** Does any server still answer the async route with a non-202 2xx (synchronous processing)? The client comment says the API "currently does not" but keeps the path for flexibility. Relatedly, what happens server-side for the legacy synchronous route `POST /jobs/{id}/pipelines` without `async=true`, which this agent never calls?
- **Q-010-05:** Where exactly are uploaded steps inserted: directly after the uploading step, or after steps inserted by earlier uploads from the same job? What exactly does `replace` remove (unstarted steps only, including blocked or waiting ones; earlier uploaded steps)?
- **Q-010-06:** What validation happens synchronously (422 on POST) and what asynchronously (`rejected`)? Where is the 500-step-per-upload limit from the help text enforced, and with which status and message?
- **Q-010-07:** Does the server check signatures at upload time (for example, refusing unsigned steps for pipelines that require signing), or only store them for agent-side verification? How does it handle a `skip` field added by `if_changed`, and would it accept `if_changed` if an older agent sent it?
- **Q-010-08:** Which statuses does the server use for an upload from a job that has finished, been cancelled, or whose token has expired (401, 403, 404, 422)? The agent fails at once on any of these during POST, but retries them for the whole polling budget during GET.
- **Q-010-09:** Does the server guarantee that changes from one job are applied in acceptance order when several uploads overlap (parallel `pipeline upload` invocations in one job)?
- **Q-010-10:** How should a server treat redirects? Go's HTTP client follows 301/302/303 on POST by switching to GET and dropping the body, which would hit the status route shape incorrectly. Ownership of redirect policy sits with [BK-AGENT-001](001-transport-and-conventions.md).
- **Q-010-11:** Are any values of `message` meaningful for `pending`, `processing` or `applied`, for example warnings about the uploaded pipeline? The agent ignores them.
