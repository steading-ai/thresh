---
id: BK-AGENT-008
title: Job Logs
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/chunks.go
    - api/client.go
    - api/jobs.go
    - api/agents.go
    - api/tracing.go
    - api/retryable.go
    - core/client.go
    - core/job_controller.go
    - agent/log_streamer.go
    - agent/log_streamer_test.go
    - agent/job_runner.go
    - agent/run_job.go
    - agent/agent_worker.go
    - agent/control_plane_tracing.go
    - agent/control_plane_job_logs.go
    - agent/control_plane_tracing_test.go
    - agent/job_runner_env_test.go
    - agent/fake_api_server_test.go
    - agent/integration/test_helpers.go
    - agent/integration/job_runner_integration_test.go
    - env/control_plane_otlp.go
    - clicommand/agent_start.go
    - clicommand/global.go
    - internal/agenthttp/auth.go
    - internal/agenthttp/client.go
    - agent/job_log_tmpfile_test.go
    - internal/job/tracing_test.go
    - internal/process/buffer.go
    - internal/process/timestamper.go
    - internal/process/process.go
    - internal/shell/logger.go
    - internal/redact/redact.go
    - internal/job/executor.go
    - internal/job/otlp_job_logger.go
    - internal/job/otlp_job_logger_test.go
    - internal/job/tracing.go
    - internal/experiments/experiments.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-008: Job Logs

## Summary

A job's log reaches Buildkite through one control-plane operation, [`logs.chunk.upload`](#logschunkupload): the agent cuts the job's output into chunks and posts each one, gzip-compressed, to `POST /jobs/{job_id}/chunks`. Every job the agent runs uses this path. It is unconditional: no flag, feature or mode turns it off, and a job with no output sends no chunks at all.

The agent can also export job telemetry over OTLP to a collector named in the registration response. This is optional. The [`telemetry.otlp.logs.export`](#telemetryotlplogsexport) operation mirrors job output as OpenTelemetry log records, and [`telemetry.otlp.traces.export`](#telemetryotlptracesexport) exports the job's spans. Both are `external-http` operations: the control plane supplies only the destination and credentials, and the OpenTelemetry SDK in the job's bootstrap process does the sending. OTLP log export adds to chunk upload and does not replace it. When it is enabled, job output goes both ways.

The agent process (`buildkite-agent start`) initiates chunk upload. The bootstrap process (`buildkite-agent bootstrap`), and any `buildkite-agent` subcommand running inside the job, initiates OTLP export. The job payload fields that size and pace chunking are defined in [BK-AGENT-006](006-job-acquisition.md). The `chunks_failed_count` reported at finish is defined in [BK-AGENT-007](007-job-execution-lifecycle.md). Transport, headers and the HTTP client timeout are in [BK-AGENT-001](001-transport-and-conventions.md), and credentials are in [BK-AGENT-002](002-authentication-and-credentials.md).

## Interaction sequences

### Chunk pipeline

Bytes travel from the job process, through the agent's in-memory buffer and the log streamer, to three upload workers. The streamer cuts chunks in order. The workers upload them concurrently, so chunks can reach the server out of order, and a failed chunk leaves a gap while later chunks succeed.

```mermaid
sequenceDiagram
    autonumber
    participant P as Job process (bootstrap)
    participant T as Timestamper
    participant B as process.Buffer
    participant L as Log loop (streamJobLogsAfterProcessStart)
    participant S as LogStreamer.Process
    participant Q as Queue (cap 1024)
    participant W as Workers ×3
    participant API as Agent API

    P->>T: stdout/stderr bytes (already redacted)
    T->>B: bytes plus APC timestamp codes (bk t=ms)
    loop every chunks_interval_seconds (rejittered every 32 ticks)
        L->>B: ReadAndTruncate()
        B-->>L: pending bytes (may be empty)
        L->>S: Process(bytes)
        S->>Q: chunk{seq=n, offset, size ≤ chunks_max_size_bytes} (blocks if full)
    end
    par each worker
        W->>Q: receive next chunk
        W->>API: POST /jobs/{id}/chunks?sequence=n&offset=o&size=s (gzip body)
        alt 2xx
            API-->>W: any body (ignored)
        else 4xx
            API-->>W: error
            W->>W: give up, chunksFailedCount++
        else 5xx, other status, or network error
            API-->>W: error
            W->>W: sleep (exponential subsecond + jitter), resend identical chunk
            Note over W: at most 12 attempts, at most 1 h per chunk
            W->>W: on exhaustion, chunksFailedCount++
        end
    end
```

### Final flush and ordering relative to finish

All chunk uploads, including retries, end (in success or failure) before the agent calls `job.finish`. The failure count sent at finish is therefore final. If the streamer cannot start, the agent sends neither chunks nor `job.finish`.

```mermaid
sequenceDiagram
    autonumber
    participant R as JobRunner.Run
    participant S as LogStreamer
    participant W as Workers
    participant API as Agent API

    R->>API: job.start (BK-AGENT-007)
    R->>S: Start(): validate chunks_max_size_bytes
    alt chunks_max_size_bytes = 0
        S-->>R: error
        Note over R,API: Run returns before cleanup is deferred, no chunks, no job.finish
    else valid
        S->>W: spawn 3 workers
        alt refused before bootstrap (signature, allowlist, pre-bootstrap hook, env)
            Note over R: log loop never starts, refusal text stays in the buffer
        else bootstrap runs
            Note over R: periodic Process() calls
            R->>R: process exits (log loop returns on Done)
        end
        R->>S: cleanup: Process(ReadAndTruncate()) final flush
        R->>S: Stop(): close queue
        S->>W: drain remaining chunks (with retries)
        W-->>S: all workers exit
        S-->>R: Stop returns
        R->>R: wait helper goroutines, executor cleanup, post-bootstrap hook, delete temp files
        R->>API: job.finish {chunks_failed_count: FailedChunks()}
    end
```

### Control-plane OTLP

The control plane delivers OTLP policy once, in the registration response. The agent turns it into standard `OTEL_EXPORTER_OTLP_*` variables in each job's bootstrap environment. The bootstrap's OpenTelemetry SDK then exports straight to the collector. The Agent API is not involved after registration.

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (start)
    participant API as Agent API
    participant J as JobRunner
    participant BS as Bootstrap (OTel SDK)
    participant C as OTLP collector

    A->>API: agent.register (features include control-plane-otlp-tracing, control-plane-otlp-job-logs)
    API-->>A: {otel: {enabled, job_logs, exporter}} or legacy {tracing: {...}}
    A->>A: ApplyControlPlaneOTel
    alt local opt-out for a signal
        Note over A: signal disabled, server policy ignored for it
    else local OTLP destination for a signal
        Note over A: signal enabled, server exporter discarded
    end
    Note over J: per job
    alt job backend env already names an OTLP destination
        Note over J: server exporter not injected for that signal
    else
        J->>BS: env OTEL_EXPORTER_OTLP_{TRACES,LOGS}_{ENDPOINT,PROTOCOL,HEADERS}
    end
    J->>BS: env BUILDKITE_JOB_LOGS_OTLP, BUILDKITE_OPENTELEMETRY_TRACING
    alt unsupported protocol
        Note over BS: warning, that exporter is not created, no export
    else exporter created
        par job output
            BS->>J: redacted output (feeds logs.chunk.upload)
        and OTLP logs (if job logs enabled)
            BS->>C: one log record per line, synchronous export
            alt collector slow or unreachable
                Note over BS,C: output writes wait on SDK timeout and retry, errors go to the OTel handler
            end
        and OTLP traces (if tracing enabled)
            BS->>C: spans, batched export
        end
    end
```

## State machines

### Log streamer

```mermaid
stateDiagram-v2
    [*] --> Created: NewLogStreamer (queue cap 1024)
    Created --> Failed: Start with chunks_max_size_bytes = 0
    Created --> Running: Start (3 workers)
    Running --> Running: Process(bytes) enqueues chunks
    Running --> Stopped: Stop (close queue, wait for workers)
    Stopped --> Stopped: Process returns errStreamerStopped, Stop is a no-op
    Failed --> [*]: Run returns error, job never finished
    Stopped --> [*]
```

### Chunk

```mermaid
stateDiagram-v2
    [*] --> Queued: Process assigns sequence, offset, size
    Queued --> Uploading: a worker dequeues it
    Queued --> Dropped: worker context cancelled (not counted)
    Uploading --> Uploaded: 2xx
    Uploading --> Failed: 4xx (no retry)
    Uploading --> Waiting: 5xx, other status, network error
    Waiting --> Uploading: after backoff (identical request)
    Waiting --> Failed: 12 attempts, 1 h deadline, or context cancelled
    Uploaded --> [*]
    Failed --> [*]: chunksFailedCount++
    Dropped --> [*]
```

## Operations

### `logs.chunk.upload`

**Request.** `POST {endpoint}/jobs/{job_id}/chunks?sequence={n}&offset={o}&size={s}`. The job ID is path-escaped, with `.` encoded as `%2E` ([`api/client.go` L552-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L552-L554)). See [BK-AGENT-001](001-transport-and-conventions.md) for how the endpoint and URL are joined ([`api/chunks.go` L22-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L22-L46)).

**Credential.** `Authorization: Token <token>`, set by the authenticating transport ([`internal/agenthttp/auth.go` L50-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L50-L60)). If the job payload carries a `token`, the job runner builds a client with that job token. Otherwise it uses the agent access token ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)). Token semantics are in [BK-AGENT-002](002-authentication-and-credentials.md).

**Headers.** The request is built with `newFormRequest`, which is not multipart despite its name ([`api/client.go` L305-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L305-L329)). **Client:** the agent sets exactly these application headers. Go's `net/http` transport also adds `Content-Length` and `Accept-Encoding: gzip`, because the agent's transport is a clone of `http.DefaultTransport` with compression left on ([`internal/agenthttp/client.go` L69-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L69-L71)).

| Header | Value | Presence |
|--------|-------|----------|
| `User-Agent` | agent user agent | when configured (always, in practice) |
| server `request_headers` | from register or ping ([BK-AGENT-002](002-authentication-and-credentials.md)) | when the server has set any |
| `Content-Type` | `text/plain` | always |
| `Content-Encoding` | `gzip` | always |
| `Authorization` | `Token …` | always |

Unlike `newRequest` ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)), the request carries no `Accept: application/json` and no `Buildkite-Timeout-Milliseconds`, even though a 1 h deadline is set on the context.

**Query parameters.** All three are unsigned decimal integers (`%d` of `uint64`):

| Parameter | Meaning |
|-----------|---------|
| `sequence` | Ordinal of the chunk within the job's log. The agent's job runner starts at 1 and adds 1 per chunk. The number is taken before the chunk is enqueued, so if the context is cancelled while `Process` waits on a full queue, that number is used up without a chunk. A later final flush then shows a gap in `sequence` while offsets stay contiguous ([`agent/log_streamer.go` L140-L146](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L140-L146)). |
| `offset` | Byte offset of the chunk's first byte in the uncompressed log stream: the sum of `size` over all earlier chunks. The first chunk has offset 0. |
| `size` | Length of the chunk's uncompressed data in bytes. From the agent's log streamer, always between 1 and `chunks_max_size_bytes`. |

So for consecutive chunks from the log streamer, `offset[n+1] = offset[n] + size[n]` and, in the normal case, `sequence[n+1] = sequence[n] + 1`. Offsets are the reliable measure of contiguity. [`agent/log_streamer_test.go` L44-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer_test.go#L44-L90) pins this down: 46 bytes with a 10-byte maximum produce sequences 1–5, offsets 0/10/20/30/40 and sizes 10/10/10/10/6.

The `core` library's `JobController.WriteLog` starts `sequence` at **0**, not 1 ([`core/job_controller.go` L31-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L31-L53)). `WriteLog` also differs in other ways. It does not split its input, so one call sends one chunk whose `size` can be 0 or larger than `chunks_max_size_bytes`. It advances `sequence` and `offset` only after a successful upload, so a failed write leaves no gap. `JobController.Finish` always reports `chunks_failed_count` as 0 ([`core/job_controller.go` L61-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L61-L64)). The `buildkite-agent` binary does not use it (nothing in the repository calls `core.NewController`), but it is a published Go API for third-party clients. See Q-008-01.

**Body.** The raw chunk bytes, gzip-compressed (`klauspost/compress/gzip`, default level), as the whole request body ([`api/chunks.go` L23-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L23-L32)). It is not multipart and not form-encoded. The uncompressed bytes are an arbitrary slice of the log stream. Chunk boundaries do not respect lines, UTF-8 code points, ANSI escape sequences or the agent's own timestamp codes, so any of these can be split across two chunks. The body is compressed again on every retry attempt.

**Response.** Any 2xx is success. The body is drained and ignored ([`api/client.go` L348-L386](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L386)). The test servers answer 200 ([`agent/fake_api_server_test.go` L351-L381](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L351-L381)) or 201 ([`agent/integration/test_helpers.go` L177-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/test_helpers.go#L177-L208)). A non-2xx body is decoded as an error message only for the agent log ([BK-AGENT-001](001-transport-and-conventions.md)).

- **Server (required):** the server MUST decode `Content-Encoding: gzip` request bodies on this endpoint, and MUST answer 2xx once it has accepted a chunk. Any other answer makes the agent retry or count the chunk as failed.
- **Server (inferred):** a retried chunk can arrive after later chunks, and chunk boundaries can fall inside a multi-byte character or escape sequence, so the log is defined by (`offset`, `size`), not by arrival order. This rests on the three concurrent workers and the boundary behaviour above. Nothing in the client checks it: the agent's own fake server appends in arrival order and marks out-of-order chunks as a TODO ([`agent/fake_api_server_test.go` L374-L375](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L374-L375)).

**Retry and failure.** The callback in the job runner calls `core.Client.UploadChunk` ([`agent/job_runner.go` L226-L248](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L226-L248)), which wraps the API call in a `roko` retrier ([`core/client.go` L362-L394](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L362-L394)):

- **Client:** up to 12 attempts with `ExponentialSubsecond(2s)` delays plus jitter in [0, 1 s). The delay before retry *k* (k = 1…11) is `2000^((k−1)/16 + 1)` ms: about 2.0, 3.2, 5.2, 8.3, 13.4, 21.5, 34.6, 55.6, 89.4, 143.8 and 231.3 s, which sums to about 608 s of sleep before jitter ([roko `retrier.go` L83-L93 and `DoWithContext`](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L83-L93)). Each call also gets its own fresh 1 h context deadline, so the cap applies per chunk, not per job ([`core/client.go` L373-L374](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L373-L374)). Each attempt is further bounded by the API client's HTTP timeout ([BK-AGENT-001](001-transport-and-conventions.md)).
- **Client:** any response from 400 to 499, **including 429**, ends retrying at once ("Buildkite rejected the chunk upload"). This differs from the generic `api.IsRetryableStatus`, which retries 429 ([`api/retryable.go` L30-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L30-L39)). Every other failure is retried: 5xx, other non-2xx statuses, transport errors and timeouts. The agent does not read `Retry-After`.
- **Client:** once a chunk has failed for good, the worker increments `chunksFailedCount`, logs "Giving up on uploading chunk N" to the agent log, and moves on to the next chunk ([`agent/log_streamer.go` L204-L210](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L204-L210)). Later chunks are still sent, and nothing about the failure goes into the job log. `FailedChunks()` becomes `chunks_failed_count` in `job.finish` ([`agent/run_job.go` L627](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L627), [BK-AGENT-007](007-job-execution-lifecycle.md)).
- **Server (required):** the server MUST use 5xx (or no response) for conditions it wants the agent to retry. A 4xx, including 429, makes the agent drop the chunk for good. See Q-008-04.
- **Server (inferred):** the server should tolerate gaps in the byte range and use `chunks_failed_count` at finish to tell that the log is incomplete.

**Deduplication and idempotency.** **Client:** a retry resends exactly the same `sequence`, `offset`, `size` and uncompressed data. Only the gzip framing is regenerated. If an attempt times out after the server has stored the chunk, the server sees the same chunk twice. **Server (inferred):** the server should treat a chunk as idempotent on (job, `offset`, `size`) or (job, `sequence`) and answer 2xx to an exact duplicate. A 4xx would count a chunk that is already stored as failed. See Q-008-02.

**Preconditions.** `job.start` has succeeded: the streamer starts only after it ([`agent/run_job.go` L96-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L96-L117)). **Postconditions.** The agent's job runner never sends a chunk after `job.finish` ([see ordering](#final-flush-and-ordering-relative-to-finish)). The fake test server rejects chunks with 422 unless the job is `running` ([`agent/fake_api_server_test.go` L369-L372](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L369-L372)). That is test evidence only, not a server contract. See Q-008-05.

**Call sites.** [`agent/job_runner.go` L231](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L231) (the agent) and [`core/job_controller.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L41-L46) (library). Both go through [`core/client.go` L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L382).

### `telemetry.otlp.logs.export`

**Kind.** `external-http`: OTLP/gRPC or OTLP/HTTP to a collector chosen by the control plane or the operator. The Agent API does not receive it.

**Sender.** The job's bootstrap process, when `BUILDKITE_JOB_LOGS_OTLP=true` ([`internal/job/executor.go` L230-L239](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L230-L239)). The job runner always sets that variable from the agent's effective `JobLogsOTLP`. Pipeline environment cannot enable it ([`agent/job_runner.go` L868-L870](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L868-L870)).

**Destination and credential.** The OpenTelemetry Go SDK reads them from the standard environment variables ([OTLP exporter configuration](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)). When registration supplies a logs exporter, the job runner sets `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` and, when present, `…_PROTOCOL` and `…_HEADERS` ([`agent/control_plane_tracing.go` L101-L136](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing.go#L101-L136)). Headers are encoded as `k=v` pairs joined by commas, with keys sorted and values path-escaped. A literal `+` becomes `%2B`. Any credential travels in these headers, for example `Authorization: Bearer …`.

**Protocol selection.** `OTEL_EXPORTER_OTLP_LOGS_PROTOCOL`, then `OTEL_EXPORTER_OTLP_PROTOCOL`, then `grpc`. `http/protobuf` and `http` select OTLP/HTTP. **Open:** with `otel` policy and no `protocol`, this means gRPC against an endpoint ending in `/v1/logs` (Q-008-08). Any other value fails exporter setup: the bootstrap prints a job-log warning "Failed to initialize OTLP job log exporter" and exports nothing ([`internal/job/otlp_job_logger.go` L62-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L62-L117), [L315-L345](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L315-L345)).

**Content.** **Client:** one log record per line of *redacted* bootstrap output, from two tee points ([`internal/job/executor.go` L1666-L1697](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1666-L1697)):

- Child-process output: hooks and the command.
- Bootstrap control output: `~~~` headers, comments, warnings and errors.

Lines are split on `\n`, and a trailing `\r` is stripped. A line with no newline is emitted in pieces of at most 64 KiB (`otlpLogRecordMaxBytes`). Buffered partial lines are flushed at span boundaries and on close ([L187-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L187-L284)). Each record has:

- a timestamp taken when the line started, and an observed timestamp taken at emit;
- severity `INFO`;
- a string body;
- the attributes `source=job`, `buildkite.organization.slug`, `buildkite.pipeline.slug`, `buildkite.branch`, `buildkite.queue`, `buildkite.agent`, `buildkite.agent.id`, `buildkite.build.id`, `buildkite.build.number`, `buildkite.job.id`, `buildkite.job.label` and `buildkite.job.key` ([L286-L308](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L286-L308)).

The resource carries `service.name` (default `buildkite-agent`), `service.version` and `deployment.environment=ci`. When tracing is enabled, a record carries the span context of the enclosing phase or hook span.

Records do **not** include:

- the agent's `\x1b_bk;t=` timestamp codes;
- lines the agent process itself writes into the chunk stream, such as "Warnings from Buildkite", signature verification and refusal messages ([Content of the log stream](#content-of-the-log-stream)).

**Delivery semantics.** **Client:** the logger uses the SDK's `SimpleProcessor`, which exports each record synchronously as it is emitted, on a context with no cancellation ([L105-L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L105-L110)). A slow or unreachable collector therefore slows the job's output writes, up to the SDK exporter's own timeout and retry budget ([otlploghttp v0.23.0 retry defaults](https://github.com/open-telemetry/opentelemetry-go/blob/exporters/otlp/otlplog/otlploghttp/v0.23.0/exporters/otlp/otlplog/otlploghttp/internal/retry/retry.go#L21-L26)). Export errors go to the global OTel error handler. They do not fail the job and do not affect chunk upload. On close, the logger flushes and shuts down with a 5 s timeout. **Server (inferred):** a collector the control plane names should accept records promptly, because its latency is added to the job's output path.

**Tests.** [`internal/job/otlp_job_logger_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger_test.go), [`agent/control_plane_tracing_test.go` L15-L97](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing_test.go#L15-L97), [`agent/job_runner_env_test.go` L294](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner_env_test.go#L294).

### `telemetry.otlp.traces.export`

**Kind.** `external-http`, as above.

**Sender.** The bootstrap process, and any `buildkite-agent` subcommand that runs with `BUILDKITE_OPENTELEMETRY_TRACING=true`. Each such process starts a global tracer provider with a batching span processor ([`clicommand/global.go` L686-L730](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L686-L730), [`internal/job/tracing.go` L68-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/tracing.go#L68-L139)). Protocol selection follows the same order as for logs, using the `TRACES` variables.

The agent process applies registration policy after its own tracer provider is already set up, so control-plane policy reaches only job processes. Hooks, plugins and the job command inherit the same `OTEL_EXPORTER_OTLP_TRACES_*` variables, so user tooling can export to the same collector ([`agent/job_runner.go` L839-L866](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L839-L866)).

**Trace context.** When tracing is on, the job's `traceparent` and `tracestate` fields ([BK-AGENT-006](006-job-acquisition.md)) are passed as `BUILDKITE_TRACING_TRACEPARENT` and `BUILDKITE_TRACING_TRACESTATE` ([`agent/job_runner.go` L819-L837](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L819-L837)). The bootstrap's root span becomes a child of that context ([`internal/job/tracing.go` L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/tracing.go#L155), [L173-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/tracing.go#L173-L189)). Other `buildkite-agent` subcommands run inside the job read their parent context from `TRACEPARENT` and `TRACESTATE` instead ([`clicommand/global.go` L714-L725](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L714-L725)). Protocol selection is tested in [`internal/job/tracing_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/tracing_test.go). The registration field `tracing.propagate_traceparent` is decoded, but nothing reads it at the baseline (Q-008-06).

## Control-plane OTLP policy

### Advertisement

**Client:** every agent advertises the features `control-plane-otlp-tracing` and `control-plane-otlp-job-logs` at registration, unconditionally ([`clicommand/agent_start.go` L268-L271](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L268-L271)). `opentelemetry-tracing` is advertised only when it is enabled locally. Feature negotiation is in [BK-AGENT-015](015-compatibility-and-capabilities.md).

### Resolution

`ApplyControlPlaneOTel` runs once per registered worker, on that worker's own copy of the configuration ([`clicommand/agent_start.go` L1419-L1453](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1419-L1453), [`agent/control_plane_job_logs.go` L18-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_job_logs.go#L18-L65), [`agent/control_plane_tracing.go` L46-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing.go#L46-L88)). **Client:**

1. If `otel` is absent, the legacy `tracing` object applies. If `tracing` is also absent, nothing changes.
2. If `otel` is present, it fully replaces `tracing`, even when it is disabled or `{}`. With `enabled: false` or a missing `enabled`, nothing is applied, and any local opt-ins stay as they are.
3. With `otel.enabled: true`, tracing is enabled through the legacy path with backend `opentelemetry`. The trace exporter is the `otel.exporter` endpoint joined with `v1/traces` (`url.JoinPath`, so a trailing slash is tolerated).
4. With `otel.job_logs: true` as well, job-log export is enabled. Its exporter is the same endpoint joined with `v1/logs`, with the same protocol and headers. `job_logs` defaults to false.
5. Legacy `tracing`: a `backend` other than `opentelemetry` makes the agent ignore the whole object and log a warning. Otherwise tracing is enabled, and `exporter.endpoint` is used **verbatim** as the signal-specific traces endpoint.

Local configuration always wins:

- An explicit local `opentelemetry-tracing=false` or `job-logs-otlp=false` (flag, config file or environment) disables that signal, whatever the server says.
- A local OTLP destination in the agent's environment discards the server exporter for that signal, while the signal itself stays enabled. For traces, the destination variables are `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS` and the `TRACES` endpoint or headers. For logs, they are the generic pair and the `LOGS` pair ([`env/control_plane_otlp.go` L34-L48](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/env/control_plane_otlp.go#L34-L48)). The variable counts as set even when its value is empty.
- Enabling a signal with no exporter makes the bootstrap export to whatever the SDK environment resolves to, which defaults to the SDK's localhost endpoint.

### Per-job delivery

**Client:** for each job, the exporter variables are skipped if the job's own environment from the backend already contains a destination variable for that signal. The agent never mixes a server credential with a pipeline endpoint, or the other way round ([`agent/job_runner.go` L449-L459](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L449-L459)). The variables are added after the job env files are written, so they stay out of `BUILDKITE_ENV_FILE`. They are still visible to every hook, plugin and command in the job.

- **Server (inferred):** any credential in the exporter headers is exposed to all job code, and the comment at [`api/tracing.go` L23-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L23-L29) says this delivery is intentional. The server therefore issues these headers knowing that every job on the agent can read them.
- **Open:** the agent reads the policy only at registration, and no ping or job field updates it, so the agent cannot rotate the credential without re-registering (Q-008-07).

## Log streamer behaviour

**Chunk sizing.** Each chunk holds at most `chunks_max_size_bytes` bytes, taken from the job payload ([`api/jobs.go` L21-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L21-L23)). The client has no default. If the value is 0 or missing, `Start` fails with "maximum chunk size must be more than 0" ([`agent/log_streamer.go` L86-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L86-L100)). That happens *after* `job.start` and before the deferred cleanup is registered, so `Run` returns an error and the job is never finished ([`agent/run_job.go` L96-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L96-L130), [`agent/agent_worker.go` L594-L596](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L594-L596)). **Server (required):** the job payload MUST carry `chunks_max_size_bytes > 0`. **Open:** the client sets no upper bound on it (Q-008-09).

Each `Process` call cuts its input into consecutive chunks of at most that size. One tick's worth of output can therefore produce several chunks, and empty input produces none ([`agent/log_streamer.go` L109-L160](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L109-L160)).

**Interval.** `chunks_interval_seconds`, or 1 s when it is 0 or negative. The loop starts only once the job process has started. It runs in blocks of 32 ticks at a fixed interval. Each block begins after a random delay in [0, interval), and blocks repeat every 33 intervals. Gaps between reads are therefore usually one interval and sometimes up to two ([`agent/run_job.go` L634-L749](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L634-L749)). [`agent/integration/job_runner_integration_test.go` L892-L940](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_runner_integration_test.go#L892-L940) checks that a 4 s job sends 4–5 chunks at 1 s and 2–3 at 2 s.

**Concurrency and queue.** There are three workers, a hard-coded value ([`agent/job_runner.go` L243-L247](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L243-L247)). The queue is a channel of capacity 1024. `Process` holds a mutex, so chunks are numbered and enqueued strictly in order, but dequeue and upload are concurrent. When the queue is full, `Process` blocks. The job process does not block: the output buffer grows without limit in memory ([`internal/process/buffer.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/buffer.go)).

**Maximum log size.** `log_max_size_bytes`, or 1 GiB (`defaultLogMaxSize`) when it is 0. **Client:** the agent does **not** truncate or stop. Once the bytes already queued exceed the limit, it writes one warning to the *agent* log, not the job log, and keeps streaming ([`agent/log_streamer.go` L119-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L119-L130)). The code comment says "This check is also performed on the server side" and "Buildkite cancels jobs whose logs exceed this limit". **Server (inferred):** the server enforces the limit itself. How it does so is Q-008-03.

**Process errors.** `Process` returns an error only when the streamer has stopped or the context is cancelled. On such an error, the log loop closes the output buffer, so later writes from the job process fail with `io.ErrClosedPipe` ([`agent/run_job.go` L711-L723](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L711-L723)).

**Final flush and `Stop`.** Cleanup runs on Run's parent context, which job cancellation does not cancel, rather than the child context the log loop uses. The workers use that same parent context, so they can still be cancelled if it is ([`agent/run_job.go` L557-L632](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L557-L632)):

1. Process whatever is left in the buffer. This includes output from before the process started, such as agent-written refusal messages when the job is rejected before bootstrap.
2. `Stop()`: mark the streamer stopped, close the queue, and block until every worker has drained the queue and finished retrying. `Stop` is idempotent, and `Process` after `Stop` returns `errStreamerStopped`.
3. Wait for helper goroutines, clean up the executor, run the post-bootstrap hook (its output goes to the agent log), and remove temporary files.
4. Call `job.finish` with `chunks_failed_count`.

`Stop` can therefore delay `job.finish` for a long time. The retry budget, about 10 min of sleep and at most 1 h, applies to each chunk separately. During an outage, three workers work through a backlog of up to 1024 queued chunks, so the delay grows with the backlog, roughly the number of queued chunks divided by three times the per-chunk budget. There is no overall cap on `Stop`. If the workers' context is cancelled, workers stop taking chunks. Chunks still queued are then neither uploaded nor counted in `chunks_failed_count`.

## Content of the log stream

**Client:** the uncompressed chunk stream is the concatenation of everything written to the job runner's `jobLogs` writer, passed through the timestamper ([`agent/job_runner.go` L283-L336](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L283-L336)).

- **Process output.** The bootstrap's stdout and stderr, through a PTY or pipes. That covers hooks, plugins, the command, and bootstrap control lines from the shell logger: `~~~ ` section headers, `# ` comments, `⚠️ Warning:` and `🚨 Error:` lines followed by `^^^ +++`. The bootstrap creates this logger with ANSI on, so comments, warnings and errors are wrapped in SGR colour codes (`\x1b[90m`, `\x1b[33m`, `\x1b[31m`, reset `\x1b[0m`) ([`internal/job/executor.go` L1695](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1695), [`internal/shell/logger.go` L66-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/shell/logger.go#L66-L101)). With a PTY, the agent waits at most 10 s after exit for the copy to drain ([`internal/process/process.go` L263-L280](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/process.go#L263-L280)).
- **Agent-injected lines.** The agent process writes these lines directly:
  - `+++ ⚠️ Warnings from Buildkite`, followed by each `job.warnings[].message`;
  - `invalid job environment: …`;
  - `~~~ ✅ Job signature verified`, then `signature: …`;
  - on signature failure, `… Job signature verification failed`, `error: …`, then `no signature in job` or `signature: …`, and `Job will be run without verification` when the behaviour is `warn` ([`agent/run_job.go` L438-L465](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L438-L465));
  - `+++ ⚠️ Cache settings detected on self-hosted agent`, then `cache paths: …`;
  - allowlist refusal text;
  - `Remote Git mirror is not permitted by --allowed-repositories; using canonical repository: …`, with credentials masked;
  - the pre-bootstrap rejection or timeout line;
  - `Error running job: …`;
  - Kubernetes `+++ Unknown container exit status` notices ([`agent/run_job.go` L143-L311](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L143-L311), [L467-L517](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L467-L517)).

  These lines do not pass through the bootstrap's redactor.
- **Timestamps.** Every line, and any line that keeps writing for more than 1 s since the last code, is prefixed with an APC code `ESC _ bk;t=<unix milliseconds> BEL` (`\x1b_bk;t=1700000000000\x07`) ([`core/job_controller.go` L66-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L66-L69), [`internal/process/timestamper.go` L46-L111](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/timestamper.go#L46-L111)). A new line begins after `\n` or after an erase-in-line sequence `ESC[K`, `ESC[1K` or `ESC[2K`, and codes are never inserted inside another ANSI sequence. This is always on: the `ansi-timestamps` experiment was promoted in v3.48.0, and no `timestamp-lines` option remains ([`internal/experiments/experiments.go` L41-L73](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L41-L73)). `JobController.WriteLog` inserts no timestamps. **Server (inferred):** the server should parse and strip or render `\x1b_bk;t=…\x07` codes, and expect them to be split across chunks.
- **Redaction.** It happens in the bootstrap before output reaches the agent ([`internal/job/executor.go` L1646-L1697](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1646-L1697)). The bootstrap replaces with `[REDACTED]`:
  - the values of environment variables whose names match `redacted-vars`. The defaults are `*_PASSWORD`, `*_SECRET`, `*_TOKEN`, `*_PRIVATE_KEY`, `*_SSH_KEY`, `*_ACCESS_KEY`, `*_SECRET_KEY`, `*_CONNECTION_STRING` and `*_API_KEY` ([`clicommand/global.go` L147-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L147-L163)). Values shorter than 6 bytes are not redacted;
  - the Go-escaped forms of those values;
  - anything that looks like a Buildkite-issued token prefix such as `bkaa_` or `bkaj_` ([`internal/redact/redact.go` L19-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/redact/redact.go#L19-L60));
  - values added during the job with `buildkite-agent redactor add`, which reaches the bootstrap through the local Job API, not the control plane.

  The server receives only redacted text and does no redaction protocol of its own.
- **Local copies (not protocol).** `enable-job-log-tmpfile` and `job-log-path` write a copy to a temporary file, removed at the end of the job. `write-job-logs-to-stdout` writes it to the agent's stdout. Neither affects what is uploaded. [`agent/job_log_tmpfile_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_log_tmpfile_test.go) checks that the tmpfile copy runs alongside chunk upload against a fake `/jobs/{id}/chunks` handler.

## Wire format

### Chunk upload request

```http
POST /v3/jobs/0190abcd-0000-0000-0000-000000000000/chunks?sequence=3&offset=200000&size=100000 HTTP/1.1
Authorization: Token bkaj_…
User-Agent: buildkite-agent/4.15.0 (…)
Content-Type: text/plain
Content-Encoding: gzip

<gzip stream of 100000 bytes of log data>
```

The `/v3` prefix shows the default endpoint ([BK-AGENT-001](001-transport-and-conventions.md)).

### Job payload fields consumed (owned by [BK-AGENT-006](006-job-acquisition.md))

| JSON name | Type | Client default when zero or absent | Notes |
|-----------|------|------------------------------------|-------|
| `chunks_max_size_bytes` | uint64 | none; 0 makes the job fail to run after start | Upper bound on uncompressed `size` |
| `chunks_interval_seconds` | int | 1 | Seconds between buffer reads |
| `log_max_size_bytes` | uint64 | 1073741824 | Warning only on the client |
| `token` | string | agent access token | Credential for chunk upload |

### Registration response fields (response owned by [BK-AGENT-003](003-agent-lifecycle.md))

From [`api/agents.go` L33-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L33-L34) and [`api/tracing.go` L7-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L7-L34):

| JSON path | Type | Presence | Notes |
|-----------|------|----------|-------|
| `tracing` | object, pointer | optional (`omitempty`) | Legacy policy; ignored when `otel` is present |
| `tracing.backend` | string | always within `tracing` | Must be `opentelemetry` or the whole object is ignored |
| `tracing.propagate_traceparent` | bool | optional | Decoded, unused (Q-008-06) |
| `tracing.exporter` | `OTLPExporter`, pointer | optional | `endpoint` is a signal-specific traces URL |
| `otel` | object, pointer | optional (`omitempty`) | Present (even `{}`) suppresses `tracing` |
| `otel.enabled` | bool | optional, default false | false applies nothing |
| `otel.job_logs` | bool | optional, default false | Enables `telemetry.otlp.logs.export` |
| `otel.exporter` | `OTLPExporter`, pointer | optional | `endpoint` is an OTLP base URL; `v1/traces` and `v1/logs` are appended |
| `*.exporter.endpoint` | string | required for use | Empty is treated as no exporter |
| `*.exporter.protocol` | string | optional | `grpc`, `http/protobuf` or `http`; omitted means grpc at the SDK |
| `*.exporter.headers` | map string→string | optional (`omitempty`) | Sent by the SDK as request headers; never logged |

Unknown fields are ignored (Go `encoding/json`).

```json
{
  "otel": {
    "enabled": true,
    "job_logs": true,
    "exporter": {
      "endpoint": "https://collector.example/prefix/",
      "protocol": "http/protobuf",
      "headers": { "Authorization": "Bearer <collector token>" }
    }
  }
}
```

This yields `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=https://collector.example/prefix/v1/traces` and `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=https://collector.example/prefix/v1/logs`, both with `…_PROTOCOL=http/protobuf` and `…_HEADERS=Authorization=Bearer%20%3Ccollector%20token%3E`. The header value is path-escaped, so a space becomes `%20` and `<`, `>` become `%3C`, `%3E` ([`agent/control_plane_tracing_test.go` L28-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing_test.go#L28-L37) for endpoint joining, [L180-L198](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing_test.go#L180-L198) for header encoding).

## Configuration and gates

| Setting | Effect on this protocol |
|---------|-------------------------|
| Job `chunks_max_size_bytes`, `chunks_interval_seconds`, `log_max_size_bytes` | Chunk size, read cadence and size warning |
| Job `token` | Chunk upload credential |
| `job-logs-otlp` / `BUILDKITE_JOB_LOGS_OTLP` | Local enable or opt-out for OTLP job logs ([`clicommand/agent_start.go` L461-L464](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L461-L464)) |
| `opentelemetry-tracing` / `BUILDKITE_OPENTELEMETRY_TRACING` | Local enable or opt-out for job traces; an explicit local `false` overrides registration policy |
| `telemetry-service-name` / `BUILDKITE_TELEMETRY_SERVICE_NAME` | `service.name` resource attribute on exported traces and OTLP job-log records, default `buildkite-agent` ([`clicommand/agent_start.go` L746-L750](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L746-L750), [`clicommand/global.go` L694-L700](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L694-L700), [`internal/job/otlp_job_logger.go` L85-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/otlp_job_logger.go#L85-L88)). The job runner passes it to the bootstrap only when tracing is enabled ([`agent/job_runner.go` L819-L821](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L819-L821)); otherwise the bootstrap's own default applies |
| `opentelemetry-metrics` / `BUILDKITE_OPENTELEMETRY_METRICS` | Agent metrics over OTLP to the operator's `OTEL_EXPORTER_OTLP_*` destination ([`clicommand/agent_start.go` L710-L714](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L710-L714)). Advertised as feature `opentelemetry-metrics`. Registration policy does not configure it, so it is outside this document's operations |
| `OTEL_EXPORTER_OTLP_*` in the agent environment | Overrides the server exporter for the matching signal |
| `OTEL_EXPORTER_OTLP_*` in the job's backend env | Suppresses injection of the server exporter for that job |
| `redacted-vars` / `BUILDKITE_REDACTED_VARS` | Which values are redacted before upload |
| `enable-job-log-tmpfile`, `job-log-path`, `write-job-logs-to-stdout` | Local copies only |
| Features `control-plane-otlp-tracing`, `control-plane-otlp-job-logs` | Always advertised; the server may send `tracing` / `otel` |

## Open questions

- **Q-008-01:** Is `sequence` or `offset` authoritative on the server, and does the server rely on `sequence` starting at 1? The agent starts at 1, and `core.JobController` starts at 0.
- **Q-008-02:** What does the server answer for a duplicate or overlapping chunk, for example after a retry where the first attempt succeeded? Anything other than 2xx is counted as failed by the agent.
- **Q-008-03:** How does the server enforce `log_max_size_bytes`: by rejecting chunks (which status?), truncating, or cancelling the job as the client comment says? The client keeps sending past the limit.
- **Q-008-04:** Is 429 (or any 4xx) used for chunk rate limiting? The agent drops such chunks without retrying and does not read `Retry-After`, unlike its other endpoints.
- **Q-008-05:** In which job states does the server accept chunks (running, canceling, after a timeout)? Does it accept chunks after `job.finish` for clients other than the agent, such as `core.JobController`?
- **Q-008-06:** What is `tracing.propagate_traceparent` meant to do? It is decoded but unused at the baseline, and trace-parent propagation depends only on tracing being enabled.
- **Q-008-07:** The agent reads OTLP exporter credentials only at registration and has no way to rotate them. Does the control plane re-issue them, for example by forcing re-registration, and do they expire?
- **Q-008-08:** With `otel` policy and no `protocol`, the bootstrap uses gRPC against an endpoint ending in `/v1/traces` or `/v1/logs`. Must the server always send `protocol` when its collector speaks OTLP/HTTP, and how does the gRPC exporter treat the path?
- **Q-008-09:** Is there a server-side maximum for `chunks_max_size_bytes` or for the request body? The client has no upper bound.
