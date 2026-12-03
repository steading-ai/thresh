---
id: BK-AGENT-009
title: Artifacts
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/artifacts.go
    - api/client.go
    - internal/artifact/api_client.go
    - internal/artifact/batch_creator.go
    - internal/artifact/uploader.go
    - internal/artifact/uploader_test.go
    - internal/artifact/bk_uploader.go
    - internal/artifact/bk_uploader_test.go
    - internal/artifact/searcher.go
    - internal/artifact/searcher_test.go
    - internal/artifact/downloader.go
    - internal/artifact/downloader_test.go
    - internal/artifact/download.go
    - internal/artifact/download_test.go
    - internal/artifact/s3_uploader.go
    - internal/artifact/s3_downloader.go
    - internal/artifact/gs_uploader.go
    - internal/artifact/gs_downloader.go
    - internal/artifact/artifactory_uploader.go
    - internal/artifact/artifactory_downloader.go
    - internal/artifact/azure_blob.go
    - internal/artifact/azure_blob_uploader.go
    - internal/artifact/azure_blob_downloader.go
    - internal/artifact/s3_test.go
    - internal/artifact/s3_uploader_test.go
    - internal/artifact/s3_downloader_test.go
    - internal/artifact/gs_uploader_test.go
    - internal/artifact/artifactory_uploader_test.go
    - internal/artifact/artifactory_downloader_test.go
    - internal/artifact/azure_blob_test.go
    - internal/agenthttp/client.go
    - internal/agenthttp/auth.go
    - internal/job/artifacts.go
    - internal/job/executor.go
    - internal/job/config.go
    - clicommand/artifact_upload.go
    - clicommand/artifact_download.go
    - clicommand/artifact_search.go
    - clicommand/artifact_shasum.go
    - clicommand/artifact_shasum_test.go
    - clicommand/artifact_errors_test.go
    - clicommand/capture_agent_error.go
    - clicommand/global.go
    - clicommand/agent_start.go
    - agent/job_runner.go
    - version/version.go
    - docs:pages/pipelines/configure/artifacts.md
    - docs:pages/apis/graphql/schemas/enum/artifactstates.md
    - docs:pages/apis/rest_api/artifacts.md
    - docs:pages/pipelines/configure/artifact_retention.md
    - docs:pages/platform/limits.md
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-009: Artifacts

## Summary

Artifacts are files a job publishes so that later jobs, people, or tools can retrieve them. The agent never talks to artifact storage on its own initiative: every artifact operation is started by a `buildkite-agent artifact …` subcommand running inside a job, either invoked by the job's own script or plugins, or by the job executor's artifact phase when the job environment carries `BUILDKITE_ARTIFACT_PATHS`.

The capability has two halves.

- **Publication** (`buildkite-agent artifact upload`). The agent globs local files, hashes them, asks the control plane to create artifact records in batches (`artifacts.batch.create`), uploads each file's bytes to storage (`artifacts.storage.upload` for Buildkite-hosted storage, or a customer-owned bucket for custom destinations), then reports each artifact's terminal state (`artifacts.batch.update`).
- **Retrieval** (`artifact download`, `artifact search`, `artifact shasum`). The agent asks the control plane which finished artifacts in a build match a query (`artifacts.search`). `search` and `shasum` only print metadata; `download` fetches each match from storage (`artifacts.storage.download` for Buildkite-hosted storage, or the custom bucket).

The capability is optional for a compatible server in the sense that a job that never calls these subcommands and has no `BUILDKITE_ARTIFACT_PATHS` never reaches these endpoints. A server that dispatches jobs with `BUILDKITE_ARTIFACT_PATHS` set, or whose users run the CLI, has to implement all three control-plane operations; if it wants artifacts in its own (Buildkite-hosted-style) storage it must also direct uploads through upload instructions and serve downloadable URLs.

**Client:** the executor's artifact phase runs even when the command failed, and it runs under the cancellation grace context, so it also runs while a job is being cancelled ([`internal/job/executor.go` L375-L378](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L375-L378)). A server can therefore receive create and update calls for a job whose command has already failed or that is being cancelled.

Citations of upstream documentation are supplementary evidence for **Server (inferred)** statements. They point at `buildkite/docs` commit `b116c8fd9f9beabcaf21ae151302f5654a9910df`.

**Client:** every control-plane call in this document authenticates with the token in `BUILDKITE_AGENT_ACCESS_TOKEN`, which inside a job is normally the job token. The job runner replaces the agent access token with the token from the job payload when one is present ([`agent/job_runner.go` L191-L196](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L196)) and exports whichever token is in effect (the job token if the payload carried one, otherwise the agent access token) to the job as `BUILDKITE_AGENT_ACCESS_TOKEN` along with `BUILDKITE_AGENT_ENDPOINT` ([`agent/job_runner.go` L637-L639](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L637-L639)). The artifact subcommands read that variable through `--agent-access-token` ([`clicommand/global.go` L34-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L39)) and build an ordinary API client from it ([`clicommand/artifact_upload.go` L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L153)). Token semantics belong to [BK-AGENT-002](002-authentication-and-credentials.md); transport, headers and error bodies to [BK-AGENT-001](001-transport-and-conventions.md).

**Client:** storage requests (`artifacts.storage.*`) are sent with a separate HTTP client that carries no credentials ([`internal/agenthttp/client.go` L40-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L40-L46)), so the job token and server-specified request headers never reach storage URLs.

## Interaction sequences

### Upload to Buildkite-hosted storage

The agent creates and uploads artifacts in chunks of 30. Each chunk is created immediately before it is uploaded so that presigned URLs in the instructions are fresh ([`internal/artifact/uploader.go` L208-L233](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L208-L233)). Chunks are processed strictly one after another; within a chunk, uploads run concurrently and state updates are flushed every second while uploads are still running.

```mermaid
sequenceDiagram
    autonumber
    participant CLI as artifact upload (job)
    participant API as Control plane
    participant S as Storage (instruction URLs)

    CLI->>CLI: Glob paths, hash (SHA-1, SHA-256), detect Content-Type
    loop For each chunk of up to 30 artifacts
        CLI->>API: POST /jobs/{job}/artifacts {id: batch UUID, artifacts[], upload_destination: "", multipart_supported}
        alt 2xx
            API-->>CLI: {id, artifact_ids[], upload_instructions, per_artifact_instructions}
        else 429, 5xx, transport error, timeout
            CLI->>API: Re-send the same body (same batch id), up to 10 attempts
        else Other 4xx (e.g. quota 403)
            CLI-->>CLI: Abort the whole upload, exit non-zero
        end
        par Each artifact (concurrency workers)
            alt Single action (form)
                CLI->>S: action.method action.url+action.path, multipart/form-data (data fields, then file)
                S-->>CLI: 2xx
            else actions[] (multipart)
                loop Each part (concurrently)
                    CLI->>S: action.method action.url, raw byte range
                    S-->>CLI: 2xx + ETag
                end
            end
        and Every 1 s, and once at the end of the chunk
            CLI->>API: PUT /jobs/{job}/artifacts {artifacts: [{id, state, multipart?, multipart_etags?}]}
            API-->>CLI: 2xx
        end
    end
```

### Multipart and failure paths

```mermaid
sequenceDiagram
    autonumber
    participant W as Upload worker
    participant U as State updater
    participant S as Storage
    participant API as Control plane

    W->>S: PUT part 1 (attempt 1)
    S-->>W: 503
    Note over W: wait 5 s, retry (max 10 attempts per part)
    W->>S: PUT part 1 (attempt 2)
    S-->>W: 200, ETag "e1"
    W->>U: part 1 done, ETag e1
    W->>S: PUT part 2 (attempts 1..10)
    S-->>W: 403 on every attempt
    W-->>W: cancel remaining parts of this artifact
    W->>U: part 2 failed
    U->>U: state = error
    U->>API: PUT /jobs/{job}/artifacts [{id, state: "error", multipart: true, multipart_etags: [{1, "e1"}]}]
    Note over W,U: Parts cancelled afterwards also fail and can set state = error again,<br/>so a second error update for the same artifact ID is possible
    U-->>U: record error, command exits non-zero after this chunk, later chunks are never created
```

### Upload to a custom destination

When the destination argument or `BUILDKITE_ARTIFACT_UPLOAD_DESTINATION` is set, the agent writes to the customer's bucket with its own credentials and ignores the upload instructions, but it still creates the records and reports their states ([`internal/artifact/uploader.go` L521-L571](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L521-L571)).

```mermaid
sequenceDiagram
    autonumber
    participant CLI as artifact upload (job)
    participant API as Control plane
    participant B as Customer bucket (S3, GCS, Artifactory, Azure Blob)

    CLI->>CLI: Compute url for each artifact from the destination
    CLI->>API: POST /jobs/{job}/artifacts {artifacts[] with url and upload_destination, upload_destination}
    API-->>CLI: {artifact_ids[]} (instructions, if any, are ignored)
    CLI->>B: Provider SDK or HTTP upload, with local credentials
    B-->>CLI: OK
    CLI->>API: PUT /jobs/{job}/artifacts [{id, state: "finished"}]
```

### Download

```mermaid
sequenceDiagram
    autonumber
    participant CLI as artifact download (job)
    participant API as Control plane
    participant S as Storage

    CLI->>API: GET /builds/{build}/artifacts/search?query=…&scope=…&state=finished[&include_retried_jobs=true]
    alt error (any status or transport)
        CLI->>API: retry every 5 s, up to 10 attempts
    end
    API-->>CLI: [ {id, path, url, upload_destination, sha256sum, …}, … ]
    alt empty array
        CLI-->>CLI: "no artifacts found", exit non-zero
    end
    par Each artifact (up to 10 × GOMAXPROCS workers)
        alt upload_destination is s3:// gs:// rt:// or an Azure Blob URL
            CLI->>S: Fetch {destination}/{path} with local cloud credentials (url ignored)
        else otherwise (Buildkite-hosted)
            CLI->>S: GET url (no Authorization, follows redirects)
            S-->>CLI: 2xx or 3xx body
            Note over CLI,S: on error: retry every 5 s, up to 5 attempts
        end
        CLI->>CLI: write temp file, rename to destination/path
    end
```

## State machines

### Agent-side tracker (one per artifact, per chunk)

Only `finished` and `error` are ever sent on the wire; `sent` is internal bookkeeping ([`internal/artifact/uploader.go` L820-L958](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L820-L958)).

```mermaid
stateDiagram-v2
    [*] --> pending: record created, work units queued
    pending --> pending: a part succeeds (ETag recorded), parts remain
    pending --> finished: last work unit succeeds
    pending --> error: any work unit fails after retries
    finished --> sent: PUT succeeds
    error --> sent: PUT succeeds
    sent --> error: another part of the same artifact fails later
    finished --> finished: PUT fails, retried at next tick or final flush
    error --> error: PUT fails, retried at next tick or final flush
    sent --> [*]
```

### Server-side record (inferred)

**Server (inferred):** the record is created by `artifacts.batch.create` in some non-terminal state, and becomes visible to searches with `state=finished` only after `artifacts.batch.update` reports `finished`. The client cannot observe the state names. Buildkite's documentation lists `new` ("registered but not yet uploaded"), `error`, `finished`, `deleted` and `expired` ([`pages/apis/graphql/schemas/enum/artifactstates.md`](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/apis/graphql/schemas/enum/artifactstates.md), [`pages/apis/rest_api/artifacts.md` L76](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/apis/rest_api/artifacts.md#L76)), and says expired artifacts cannot be downloaded ([`pages/pipelines/configure/artifact_retention.md` L26-L27](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/configure/artifact_retention.md#L26-L27)). See [Q-009-01](#open-questions).

```mermaid
stateDiagram-v2
    [*] --> new: artifacts.batch.create
    new --> finished: update state "finished"
    new --> error: update state "error"
    new --> new: no update ever arrives (agent crashed, cancelled, too-large file, chunk aborted)
    error --> error: repeated "error" update
    finished --> expired: retention window passes (docs)
    finished --> deleted: deletion (docs)
    expired --> [*]
    deleted --> [*]
    error --> [*]
```

## Operations

### artifacts.batch.create

**Method and path.** `POST /jobs/{job_id}/artifacts`, relative to the agent endpoint. `{job_id}` is escaped with `url.PathEscape` and then every `.` is replaced by `%2E` ([`api/artifacts.go` L127-L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L127-L143), [`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). The job ID comes from `--job` or `BUILDKITE_JOB_ID` ([`clicommand/artifact_upload.go` L104-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L104-L109)).

**Authentication.** `Authorization: Token <token>`, where the token is the job token when the job payload carried one and the agent access token otherwise ([`internal/agenthttp/auth.go` L52-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L52-L59)); see [BK-AGENT-002](002-authentication-and-credentials.md).

**Request headers.** The common API headers of [BK-AGENT-001](001-transport-and-conventions.md) (`User-Agent`, `Accept: application/json`, `Content-Type: application/json`, server-specified headers). Because the agent wraps the call in a 10 s context deadline on the first four attempts, `Buildkite-Timeout-Milliseconds` is sent on those attempts with roughly `10000` ([`api/client.go` L277-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L277-L284), [`internal/artifact/uploader.go` L216](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L216)).

**No-match and collection failures.** **Client:** if the paths match no files, `Upload` logs "No files matched paths" and returns success before any control-plane call, so the command exits 0 having sent nothing ([`internal/artifact/uploader.go` L187-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L187-L190)). Collection errors, such as a `--literal` path that does not exist (test `TestCollect_LiteralPathNotFound` in [`internal/artifact/uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader_test.go)), also fail before any API call.

**Request body.** An [`ArtifactBatch`](#artifactbatch-request-body-of-artifactsbatchcreate) with a fresh random UUID `id`, up to 30 [`Artifact`](#artifact-request-element) entries, the destination string, and `multipart_supported` ([`internal/artifact/batch_creator.go` L57-L77](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L57-L77)).

- **Client:** a file appears at most once per invocation: matches are de-duplicated by resolved absolute path; directories are skipped, and symlinks to files are uploaded as their target unless `--upload-skip-symlinks` ([`internal/artifact/uploader.go` L419-L444](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L419-L444)).
- **Client:** `path` is relative to the working directory, or to the filesystem root (volume root on Windows) when the pattern was absolute, and always uses `/` separators ([`internal/artifact/uploader.go` L446-L465](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L446-L465)).
- **Client:** `sha1sum` (40 hex digits) and `sha256sum` (64 hex digits) are computed over the whole file, `file_size` is the byte count read, and `content_type` is `--content-type` / `BUILDKITE_ARTIFACT_CONTENT_TYPE`, else derived from the extension, else `binary/octet-stream` ([`internal/artifact/uploader.go` L479-L519](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L479-L519), [L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L31)).
- **Client:** for Buildkite-hosted storage `url` is empty and therefore omitted ([`internal/artifact/bk_uploader.go` L59-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L59-L61)); for custom destinations the agent fills it in before creation ([`internal/artifact/uploader.go` L203-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L203-L206)); see [Custom destinations](#custom-destinations).
- **Client:** the per-artifact `upload_destination` is never set by the uploader, so it is omitted; the destination travels only in the batch-level `upload_destination`, which is always present (`""` for Buildkite-hosted storage).
- **Client:** `id`, `glob_path`, `job_id` and `created_at` are sent with zero values (`""`, `""`, `""`, `"0001-01-01T00:00:00Z"`), because the struct shared with search responses has no `omitempty` on them and the uploader never sets them. `absolute_path` carries the agent host's local absolute path.

**Response.** `2xx` with an [`ArtifactBatchCreateResponse`](#artifactbatchcreateresponse) JSON body.

- **Client:** `artifact_ids[i]` is assigned to the `i`-th artifact of the request; the instructions for that artifact are `per_artifact_instructions[artifact_ids[i]]` if present and non-null, otherwise `upload_instructions` ([`internal/artifact/batch_creator.go` L126-L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L126-L132)). The response `id` is decoded and not used.
- **Server (required):** the server MUST return `artifact_ids` with exactly one ID per request artifact, in request order. More IDs than artifacts index past the end of the slice and crash the agent. Fewer leave trailing artifacts with an empty ID and no instructions; for Buildkite-hosted storage that dereferences nil instructions in `CreateWork` ([`internal/artifact/bk_uploader.go` L63-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L63-L69)), and for custom destinations it produces a state update with `"id": ""`.
- **Server (required):** when the batch-level `upload_destination` is empty, the server MUST give every artifact usable instructions, either through `upload_instructions` or through a `per_artifact_instructions` entry. Missing instructions crash the uploader as above for files of 5 GiB or less, and fail with a "too large" error for bigger files.
- **Server (required):** for a file larger than 5 GiB (5 × 1024³ bytes), the server MUST return multipart `actions` if the upload is to succeed. Without them the agent fails before any byte is sent ([`internal/artifact/bk_uploader.go` L27-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L27-L33), [L65-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L65-L68), test [`TestFormUploadTooBig`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go#L294-L321)). That failure happens while building work for the chunk, so no artifact in that chunk receives a state update and later chunks are never created.
- **Server (inferred):** the server should only return multipart `actions` when the request set `multipart_supported: true`. The agent itself does not enforce this: it uses `actions` whenever they are present, regardless of the flag ([`internal/artifact/bk_uploader.go` L69-L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L69-L76)).

**Preconditions and postconditions.** **Client:** the agent sends no precondition of its own beyond the job ID; the call can arrive after the command has failed or during cancellation (see [Summary](#summary)). **Server (inferred):** the server accepts creates for a job the presented token may act on, including a job in its failure or cancellation grace period. This rests on the executor running the artifact phase in those situations, and on the agent treating any non-429 `4xx` as a terminal upload failure. After success, each returned ID names a record in a non-terminal state that is not yet returned by `state=finished` searches.

**Limits.** **Server (inferred):** Buildkite's documented limits are 5000 artifacts per job, 10 GiB per artifact, 50 GiB cumulative per `artifact upload` command in a job, 30 artifacts per upload batch (matching the agent's chunk size), and 600 artifact create or update calls per minute per organisation ([`pages/platform/limits.md` L73-L77, L84](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/platform/limits.md#L73-L84)). A 10 GiB per-artifact limit combined with the agent's 5 GiB single-form limit implies that files between 5 and 10 GiB are only uploadable with multipart instructions. The rate limit bears on [`artifacts.batch.update`](#artifactsbatchupdate), which can fire once a second per running upload, and on create's handling of `429`. How a server signals a breached limit is [Q-009-08](#open-questions).

**Retry, deduplication and idempotency.** **Client** ([`internal/artifact/batch_creator.go` L79-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L79-L121)):

- Up to 10 attempts with `roko.ExponentialSubsecond(500ms)` and no jitter: the waits after attempts 1–9 are about 0.50, 0.74, 1.09, 1.60, 2.36, 3.49, 5.14, 7.58 and 11.18 s (about 34 s in total).
- Attempts 1–4 run under a 10 s context deadline. From attempt 5 the deadline is removed and only the API client's default 60 s timeout applies ([BK-AGENT-001](001-transport-and-conventions.md)).
- Any `4xx` other than `429` stops retrying at once and fails the upload. The source comment names `403` as the quota-exceeded response. `429`, `5xx`, transport errors, deadline expiry and a `2xx` whose body fails to decode are all retried. `Retry-After` is not consulted.
- Every attempt re-sends the identical body, including the same batch `id`.
- **Server (inferred):** the server should treat the batch `id` as an idempotency key and return the original response for a repeated `id`, rather than creating a second set of records. The client relies on this: an attempt that times out after the server committed is re-sent verbatim, and the source comment states that a repeated ID "will just return the previous data and skip the upload" ([L65-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L65-L68)). A server without that behaviour leaves orphaned records that never receive an update. See [Q-009-04](#open-questions).

**Ordering and concurrency.** **Client:** batches for one invocation are created sequentially; batch `n+1` is created only after every artifact of batch `n` has been uploaded and its states flushed ([`internal/artifact/uploader.go` L223-L233](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L223-L233)). Separate `artifact upload` processes in the same job (for example a script and the artifact phase) run independently and may create batches concurrently for the same job.

**Error conditions.** **Client:** a create failure after retries ends the command with a non-zero exit. Artifacts in earlier chunks have already been uploaded and finalised; artifacts in later chunks are never created. The error text is also reported as a captured job error with code `buildkite.artifact_upload_failed` when error capture is enabled ([`clicommand/artifact_upload.go` L176-L191](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L176-L191), [`clicommand/capture_agent_error.go` L19-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L19-L35); captured errors belong to [BK-AGENT-007](007-job-execution-lifecycle.md)). A `403` stops after a single attempt because of the retry break at [`internal/artifact/batch_creator.go` L96-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L96-L101); test [`TestArtifactFailuresAreCaptured`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_errors_test.go#L14-L73) shows the resulting failure being captured, and does not count attempts.

**Gates.** `multipart_supported` is `!--no-multipart-artifact-upload`; see [Configuration and gates](#configuration-and-gates).

**Call sites.** All three control-plane operations reach the artifact package through a three-method interface ([`internal/artifact/api_client.go` L10-L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/api_client.go#L10-L14)). [`internal/artifact/batch_creator.go` L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/batch_creator.go#L95), reached only from [`internal/artifact/uploader.go` L212-L233](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L212-L233), reached only from [`clicommand/artifact_upload.go` L158-L177](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L158-L177). The executor's artifact phase runs the same subcommand as a child process ([`internal/job/artifacts.go` L63-L81](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/artifacts.go#L63-L81)).

### artifacts.storage.upload

This operation is an `external-http` request to a URL that the control plane chose in [`artifacts.batch.create`](#artifactsbatchcreate). It is used only when the destination is empty (Buildkite-hosted storage). The instruction language has two shapes, selected per artifact.

#### Instruction selection

**Client** ([`internal/artifact/bk_uploader.go` L63-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L63-L107)):

- If `actions` is non-empty, the artifact is uploaded in parts, one per action; `action` and `data` are ignored.
- Otherwise `action` and `data` describe a single form upload.
- `actions` is sorted in place by `part_number` before use, so the server may list actions in any order (test [`TestMultipartUploadAboveFormLimit`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go#L323-L354) supplies parts 2, 1).

#### Interpolation

**Client:** the only interpolation the agent performs is the literal substring `${artifact:path}`, replaced by every occurrence of the artifact's relative `path`, and only inside the values of `data` ([`internal/artifact/bk_uploader.go` L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L25), [L248-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L248-L258)). It is not applied to `data` keys, `url`, `method`, `path`, `file_input`, or anything in `actions`. No other `${…}` variables exist. Test [`TestFormUploading`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go#L22-L129) checks `"path": "${artifact:path}"` arriving as `llamas.txt`.

**Server (required):** because `url` and `path` are never interpolated, a shared `upload_instructions` template can only differentiate artifacts through `data` (for example an S3 POST policy `key` of `prefix/${artifact:path}`). Anything that must differ per artifact outside `data` MUST be sent in `per_artifact_instructions`.

#### Single form upload

**Client** ([`internal/artifact/bk_uploader.go` L204-L301](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L204-L301)):

- **Method:** `action.method`, verbatim.
- **URL:** `action.url` parsed, then its path component *replaced* by `action.path`; the URL's scheme, host and query are kept. An empty `path` therefore removes any path that `url` had. (`url.URL.String` adds the leading `/` when `path` lacks one and a host is present.) The form-upload test asserts the interpolated field and the file part ([`internal/artifact/bk_uploader_test.go` L41-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go#L41-L70)) but not the request path: its guard at L26 joins the method and path checks with `&&`.
- **Headers:** `Content-Type: multipart/form-data; boundary=…`, `User-Agent: buildkite-agent/<version>.<build> (<os>; <arch>)` ([`version/version.go` L76-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L76-L84)), and an exact `Content-Length`; the body is streamed, not chunked. No `Authorization`.
- **Body:** one form field per `data` entry, in Go map iteration order (unspecified, and varying between runs), followed by a single file part. The file part is last because S3 POST requires it. Its field name is `action.file_input`, its filename is the artifact's `path`, and its part `Content-Type` is `application/octet-stream` as set by Go's `mime/multipart`. The artifact's own `content_type` is **not** sent in this request unless the server put it into `data`.
- **Response:** any `2xx` is success and the body is ignored. Any other status fails the attempt, with the body included in the error.
- **Server (required):** `action.url`, `action.method` and `action.file_input` MUST be set; `action.path` MUST be the complete request path (it is not joined to the URL's path).
- **Server (inferred):** the storage endpoint should not depend on the order of the `data` fields, because the agent does not preserve it.

#### Multipart part upload

**Client** ([`internal/artifact/bk_uploader.go` L78-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L78-L189)):

- **Part sizing:** the agent splits the file into `N = len(actions)` contiguous ranges. Each range is `floor(size / N)` bytes, and the first `size mod N` ranges get one extra byte. Ranges are assigned to actions in ascending `part_number` order. The server therefore chooses the part count and the agent chooses the boundaries; part sizes never differ by more than one byte. Test [`TestMultipartUploading`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go#L131-L243) splits 18 bytes into 3 × 6.
- **Method and URL:** `action.method` and `action.url`, verbatim (including any query string such as presigned `partNumber`/`uploadId`). `path`, `file_input` and `data` are not used.
- **Headers:** `Content-Length` = part size (never chunked encoding), `Content-Type` = the artifact's `content_type`, Go's default `User-Agent`, no `Authorization`. No `Content-Range` is sent.
- **Body:** the raw bytes of the range.
- **Response:** a `2xx` with a non-empty `ETag` header. A non-`2xx` status, or a `2xx` without `ETag`, fails the attempt. The ETag string is kept verbatim, including its quotes, and paired with the action's `part_number`.
- **Server (required):** each action MUST carry `url`, `method` and a `part_number` that is unique within the artifact. The storage endpoint MUST return an `ETag` header on success.
- **Server (inferred):** with S3-style storage, the server must choose `N` so that every part is at least 5 MiB (except possibly the last), at most 5 GiB, and `N` ≤ 10 000. The agent does not check any of these limits; they are inferred from the source comment at [L28-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L28-L31) and from the ascending-ETag sort "required by S3" at [`internal/artifact/uploader.go` L904-L910](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L904-L910).

#### Transport, retries and redirects

- **Client:** each work unit (a whole form upload or a single part) is retried up to 10 attempts with a constant 5 s wait, on any error including `4xx` ([`internal/artifact/uploader.go` L788-L807](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L788-L807)). The request is rebuilt from the file on every attempt, but always against the same URL; the agent never asks the control plane for fresh instructions. A presigned URL that has expired therefore fails all 10 attempts.
- **Client:** the HTTP client has no overall timeout, permits HTTP/2 unless `--no-http2`, and honours proxy environment variables ([`internal/agenthttp/client.go` L12-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L12-L101)).
- **Client:** redirects follow Go's default policy. A `307`/`308` is not followed, because the streamed body cannot be replayed; the response is returned as-is and is a failure. A `301`/`302`/`303` is followed as a body-less `GET`, and a `2xx` from that `GET` is counted as a successful upload even though no content was stored. **Server (inferred):** storage URLs should not redirect uploads, since neither redirect class results in a stored upload.
- **Client:** when a work unit exhausts its retries, the other work units of the same artifact are cancelled, and the artifact's state becomes `error` ([`internal/artifact/uploader.go` L802-L807](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L802-L807), [L846-L852](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L846-L852)). Other artifacts in the chunk continue.
- **Client:** concurrency is `min(--concurrency, work units in the chunk)`. `--concurrency` defaults to `GOMAXPROCS`, and can be set with `BUILDKITE_ARTIFACT_UPLOAD_CONCURRENCY`, which the agent exports to jobs from `--artifact-upload-concurrency` ([`internal/artifact/uploader.go` L761-L772](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L761-L772), [`agent/job_runner.go` L760-L765](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L760-L765)).
- **Server (inferred):** presigned URLs must stay valid long enough for up to 30 artifacts to be uploaded at the configured concurrency, including up to 10 attempts 5 s apart. This is the stated reason for creating batches lazily ([`internal/artifact/uploader.go` L208-L211](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L208-L211)).

#### Call sites, gates and tests

- **Call sites:** work is built by `BKUploader.CreateWork` ([`internal/artifact/bk_uploader.go` L63-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader.go#L63-L107)) and run by the upload workers ([`internal/artifact/uploader.go` L774-L818](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L774-L818)). The `BKUploader` is selected only when the destination is empty ([`internal/artifact/uploader.go` L532-L539](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L532-L539)).
- **Gates:** an empty destination (no argument and no `BUILDKITE_ARTIFACT_UPLOAD_DESTINATION`). `--no-multipart-artifact-upload` affects only what the server is told, through `multipart_supported`. `--concurrency` sets the parallelism, and `--no-http2` disables HTTP/2.
- **Tests:** [`internal/artifact/bk_uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/bk_uploader_test.go) (form, multipart, missing file, too large, above form limit) and [`internal/artifact/uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader_test.go) (concurrency, progress, cancellation).

### artifacts.batch.update

**Method and path.** `PUT /jobs/{job_id}/artifacts`, with the same escaping and credential as [`artifacts.batch.create`](#artifactsbatchcreate) ([`api/artifacts.go` L145-L158](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L145-L158)). `Buildkite-Timeout-Milliseconds` is about `5000` on the first four attempts.

**Request body.** `{"artifacts": [ArtifactState, …]}`; see [ArtifactBatchUpdateRequest](#artifactbatchupdaterequest).

- **Client:** the only `state` values ever sent are `finished` and `error` ([`internal/artifact/uploader.go` L886-L898](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L886-L898)).
- **Client:** `multipart` is `true` exactly when the artifact had more than one work unit ([`internal/artifact/uploader.go` L672-L682](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L672-L682)), and is omitted otherwise. A multipart instruction with a single action therefore produces `multipart` omitted, but with a one-element `multipart_etags` ([Q-009-05](#open-questions)).
- **Client:** `multipart_etags` holds one entry per *successful* part, sorted ascending by `part_number` ([`internal/artifact/uploader.go` L854-L857](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L854-L857), [L904-L910](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L904-L910)). It is omitted when empty. An `error` update for a multipart artifact may carry the ETags of the parts that did succeed.
- **Client:** for custom destinations and single form uploads, each state is just `{"id", "state"}`.

**Response.** Any `2xx`; the body is not decoded.

**Batching and debouncing.** **Client** ([`internal/artifact/uploader.go` L820-L881](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L820-L881)):

- One state-updater goroutine per creation chunk. Every 1 s it sends, in one request, every artifact of the chunk that has reached `finished` or `error` since the last successful update. When the chunk's uploads end it does one final flush.
- A single request therefore holds at most 30 states (one creation chunk). At most one update request per chunk is in flight at a time.
- If an update fails after retries, the affected artifacts are not marked as sent, so they are re-sent on the next tick or the final flush. The error is still recorded, and the command exits non-zero at the end of the chunk even if a later re-send succeeded.

**Retry.** **Client:** the same schedule as create (10 attempts, `ExponentialSubsecond(500ms)`), with a 5 s per-attempt deadline for attempts 1–4 and the 60 s client default afterwards ([`internal/artifact/uploader.go` L912-L950](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L912-L950)). Unlike create, no status code stops the retries: `4xx` responses are retried too.

**Idempotency.** **Server (required):** the server MUST accept repeated updates for the same artifact ID with the same terminal state. The agent sends them in three ways: after a timeout that the server actually processed, when a state is re-sent after a failed update, and when a multipart artifact's remaining parts fail after cancellation and push an already-sent artifact back into `error` (the `sent → error` edge in the [tracker state machine](#agent-side-tracker-one-per-artifact-per-chunk)). Rejecting the duplicate with an error would make the command fail. **Client:** an artifact never moves from `error` to `finished`: a failed work unit does not decrement the pending count, so the artifact can never complete.

**What happens without an update.** **Client:** an artifact can be left without any state update when:

- the process is killed;
- the command's context is cancelled (the final flush reuses the cancelled context, so with a real HTTP client it fails immediately; test [`TestUploadCancelledWaitsForProgress`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader_test.go#L671-L713) uses a mock that ignores the context);
- the chunk fails while building work (a file over 5 GiB without `actions`);
- every update attempt fails.

**Server (inferred):** such records stay in their initial state. Because `artifacts.search` is always called with `state=finished`, they are invisible to `artifact download`, `search` and `shasum`. For multipart uploads, the storage-side multipart upload is never completed. Whether and when the server expires them, or aborts the storage-side upload, is not observable ([Q-009-07](#open-questions)).

**Server (inferred):** on `finished` with `multipart_etags`, the server completes the storage multipart upload with the given part/ETag list. On `error` for a multipart artifact, it should abort the storage multipart upload. Both rest on the field comment "we need the ETag from each uploaded part so that they can be joined together" ([`api/artifacts.go` L111-L114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L111-L114)).

**Call sites.** [`internal/artifact/uploader.go` L928](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L928), called from [L833-L835](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L833-L835) and [L872-L875](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L872-L875).

### artifacts.search

**Method and path.** `GET /builds/{build_id}/artifacts/search?<query>` ([`api/artifacts.go` L160-L180](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L160-L180)). `{build_id}` uses the same escaping as `{job_id}`. It comes from `--build`, which defaults to `BUILDKITE_BUILD_ID` from the job environment ([`clicommand/artifact_download.go` L80-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L80-L85)); `--build` may name another build.

**Authentication.** The same token as [`artifacts.batch.create`](#artifactsbatchcreate). **Client:** the agent places no restriction on `--build`, which may name any build ([`clicommand/artifact_download.go` L80-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L80-L85)), so any access control over which builds a token may search can only be enforced by the server. Which builds Buildkite allows is not observable from the client.

**Query parameters.** Encoded with `go-querystring` and `url.Values.Encode`, so keys are sorted and values are percent-encoded (`*` → `%2A`, as in [`clicommand/artifact_shasum_test.go` L14-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_shasum_test.go#L14-L25)). All fields are `omitempty` ([`api/artifacts.go` L97-L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L97-L105), [`api/client.go` L525-L545](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L525-L545)).

| Parameter | Sent when | Value | Source |
|-----------|-----------|-------|--------|
| `query` | non-empty (always, because the CLI requires it) | The user's path pattern, e.g. `pkg/*.tar.gz` | positional argument |
| `scope` | `--step` given | Step key, step label, or job ID, per the CLI help | `--step` |
| `state` | always | `finished` | hard-coded ([`internal/artifact/searcher.go` L44-L50](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/searcher.go#L44-L50)) |
| `include_retried_jobs` | flag set | `true` | `--include-retried-jobs` / `BUILDKITE_AGENT_INCLUDE_RETRIED_JOBS` |
| `include_duplicates` | `artifact search` only | `true` | hard-coded per command |

**Client:** `include_duplicates=true` is sent only by `artifact search` ([`clicommand/artifact_search.go` L139-L140](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_search.go#L139-L140)). `artifact download` ([`internal/artifact/downloader.go` L78-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L78-L79)) and `artifact shasum` ([`clicommand/artifact_shasum.go` L111-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_shasum.go#L111-L112)) omit it. Example from [`internal/artifact/searcher_test.go` L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/searcher_test.go#L22): `/builds/my-build/artifacts/search?query=llamas.txt&scope=my-build&state=finished`.

**Server (inferred):** `query` is matched against artifact `path` with glob-like wildcards, and `scope` restricts results to the jobs of one step (resolved by key, label or job ID). Without `include_retried_jobs`, only the latest attempt of each retried job counts. The first three rest on CLI help text and flag descriptions only ([`clicommand/artifact_download.go` L74-L96](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L74-L96)); see [Q-009-02](#open-questions) and [Q-009-03](#open-questions).

**Server (inferred):** without `include_duplicates`, Buildkite does not simply return one artifact per path. Its documentation shows an unscoped exact-name download failing with `400 Multiple artifacts were found for query: … Try scoping by the job ID or name.`, and says that a glob pattern downloads the most recent match ([`pages/pipelines/configure/artifacts.md` L163-L182](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/configure/artifacts.md#L163-L182)). **Client:** the searcher retries that `400` like any other error, so the command fails only after 10 attempts, about 45 s. See [Q-009-03](#open-questions) and [Q-009-08](#open-questions).

**Response.** `2xx` with a JSON **array** of [Artifact](#artifact-search-response-element) objects. An empty array is valid. Unknown fields are ignored.

| Consumer | Fields used |
|----------|-------------|
| `artifact download` | `path`, `url`, `upload_destination`, `sha256sum` (S3 only) ([`internal/artifact/downloader.go` L133-L140](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L133-L140), [L217-L277](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L217-L277)) |
| `artifact search` | `id` (`%i`), `path` (`%p`), `created_at` (`%c`), `job_id` (`%j`), `file_size` (`%s`), `sha1sum` (`%S`), `sha256sum` (`%T`), `url` (`%u`) ([`clicommand/artifact_search.go` L152-L166](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_search.go#L152-L166)) |
| `artifact shasum` | `path`, `sha1sum`, or `sha256sum` with `--sha256` (fails if empty) ([`clicommand/artifact_shasum.go` L117-L137](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_shasum.go#L117-L137)) |

- **Server (required):** the body MUST be a JSON array, not an object. `created_at`, if present and non-null, MUST be an RFC 3339 string, because Go's `time.Time` rejects other formats and the whole decode fails.
- **Server (required):** for artifacts uploaded to a custom destination, the server MUST return the batch's `upload_destination` in each artifact's `upload_destination`. The downloader chooses the fetch method from that field alone, and otherwise falls back to `url` (see [`artifacts.storage.download`](#artifactsstoragedownload)).
- **Client:** with no matches, `download` fails with "no artifacts found" (captured error code `buildkite.artifact_not_found`), and `search` fails unless `--allow-empty-results` is set. `shasum` fails unless there is exactly one match.

**Retry.** **Client:** up to 10 attempts with a constant 5 s wait, on any error including every non-`2xx` status and decode failures; no status stops the retries ([`internal/artifact/searcher.go` L38-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/searcher.go#L38-L52)). There is no per-attempt context deadline, so the client default of 60 s applies and no `Buildkite-Timeout-Milliseconds` is sent. A `404` for an unknown build therefore costs about 45 s before the command fails.

**Call sites.** [`internal/artifact/searcher.go` L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/searcher.go#L44), via `artifact download`, `artifact search` and `artifact shasum` as cited above.

### artifacts.storage.download

This operation is an `external-http` `GET` of the `url` returned by [`artifacts.search`](#artifactssearch). It is used for every artifact whose `upload_destination` does not start with `s3://`, `gs://` or `rt://` and is not an Azure Blob URL (`ParseAzureBlobLocation` requires an `https` scheme, a host ending in `.blob.core.windows.net`, and a path holding a container name followed by `/` ([`internal/artifact/azure_blob.go` L84-L104](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob.go#L84-L104))). An `https://…blob.core.windows.net` destination that fails any of these checks is rejected at upload as an invalid destination, and at download falls through to this `url` branch ([`internal/artifact/downloader.go` L217-L277](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L217-L277), [`internal/artifact/azure_blob.go` L106-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob.go#L106-L109)).

**Request.** **Client** ([`internal/artifact/download.go` L189-L263](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/download.go#L189-L263)):

- `GET url` exactly as returned.
- `User-Agent: buildkite-agent/…` is set.
- No `Authorization` header and no server-specified API headers are sent: the client is built without a token ([`internal/artifact/downloader.go` L264-L276](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L264-L276)).
- There is no overall timeout, and HTTP/2 is allowed unless `--no-http2`.

**Redirects.** **Client:** Go's default policy applies: up to 10 redirects are followed, and a `GET` stays a `GET`.

**Response.** **Client:**

- Any `2xx` **or** `3xx` final status is treated as success, and its body is written to the file. A `3xx` is only final when Go did not follow it, for example when it has no `Location` header.
- Any other status fails the attempt, with the status line as the error.
- The body is hashed with SHA-256 while it is written, and the digest is logged, but it is **not** compared with the search result's `sha256sum` on this path. Verification only happens on the custom-S3 multipart path ([`internal/artifact/s3_downloader.go` L123-L170](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_downloader.go#L123-L170)).

**Server (required):** `url` MUST be fetchable with an unauthenticated `GET`, either directly or after redirects. The agent has no way to attach the job token to it.

**Server (inferred):** a presigned storage URL, or a control-plane URL that redirects to one, both satisfy the agent. The test fixture uses an opaque `http://example.com/download`, and log redaction of `X-Amz-Signature` query strings suggests presigned S3 URLs in practice ([`internal/artifact/download_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/download_test.go)). See [Q-009-06](#open-questions).

**Local path.** **Client:** the file is written to `targetPath(path, destination)`:

- On non-Windows hosts, backslashes in `path` become `/`.
- Leading `..` and empty components are stripped.
- If the last component of the destination equals the first component of `path`, they are merged.

Writes go through an `os.Root` confined to the destination: a temp file is written, then renamed into place ([`internal/artifact/download.go` L92-L187](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/download.go#L92-L187); tests in [`internal/artifact/downloader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader_test.go)). If several results share a `path`, they are downloaded concurrently and the last rename wins.

**Retry.** **Client:** 5 attempts per artifact with a constant 5 s wait, on any error including `4xx` ([`internal/artifact/download.go` L79-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/download.go#L79-L90)). Each artifact is independent. The command fails at the end if any artifact failed, and the failure is reported as captured error code `buildkite.artifact_download_failed` ([`clicommand/artifact_download.go` L119-L141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L119-L141)).

**Concurrency.** **Client:** up to `min(10 × GOMAXPROCS, number of results)` artifacts are downloaded in parallel ([`internal/artifact/downloader.go` L111-L118](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L111-L118)).

**Call sites, gates and tests.** **Client:** the operation is reached from `Downloader.createDownloader`'s default branch ([`internal/artifact/downloader.go` L264-L276](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L264-L276)), which is called only by `artifact download` ([`clicommand/artifact_download.go` L104-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_download.go#L104-L120)). It is gated on `upload_destination` not naming a custom backend, and `--no-http2` applies. Tests: [`internal/artifact/download_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/download_test.go) (`targetPath`, URL redaction) and [`internal/artifact/downloader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader_test.go) (confinement, checksum mismatch).

### Custom destinations

Custom destinations are not control-plane operations, but they change what the control plane receives and has to return. The operation IDs `artifacts.storage.upload` and `artifacts.storage.download` cover only Buildkite-hosted storage, whose URLs come from the control plane and carry no credential (`none`). Traffic to a custom destination uses credentials from the job's environment (`external` in the vocabulary of [BK-AGENT-002](002-authentication-and-credentials.md)) and is described here rather than as an operation, because the control plane neither directs it nor sees it.

| Destination prefix | Upload | `url` the agent sends at create | Download |
|--------------------|--------|---------------------------------|----------|
| `s3://bucket/prefix` | AWS SDK transfer-manager upload (`manager.NewUploader(…).Upload`, which may itself use multipart; [`internal/artifact/s3_uploader.go` L117-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_uploader.go#L117-L145)), key `prefix/path` | `https://bucket.s3.amazonaws.com/prefix/path`, or under `BUILDKITE_S3_ACCESS_URL` ([`internal/artifact/s3_uploader.go` L80-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_uploader.go#L80-L91)) | AWS SDK ranged GETs (default), or a presigned GET when `--no-s3-multipart-download` ([`internal/artifact/s3_downloader.go` L72-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_downloader.go#L72-L113)) |
| `gs://bucket/prefix` | GCS client | `https://storage.googleapis.com/bucket/prefix/path`, adjustable by `BUILDKITE_GCS_ACCESS_HOST`, `_PATH_PREFIX`, `_PATH_SUFFIX` ([`internal/artifact/gs_uploader.go` L93-L124](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/gs_uploader.go#L93-L124)) | OAuth GET to `www.googleapis.com/storage/v1/b/…?alt=media` ([`internal/artifact/gs_downloader.go` L46-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/gs_downloader.go#L46-L63)) |
| `rt://repo/prefix` | HTTP PUT to `BUILDKITE_ARTIFACTORY_URL` | `BUILDKITE_ARTIFACTORY_URL/repo/prefix/path` ([`internal/artifact/artifactory_uploader.go` L98-L106](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/artifactory_uploader.go#L98-L106)) | Basic-auth GET ([`internal/artifact/artifactory_downloader.go` L53-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/artifactory_downloader.go#L53-L87)) |
| `https://<account>.blob.core.windows.net/container/prefix` | Azure SDK | Blob URL, with a read-only SAS token appended when `BUILDKITE_AZURE_BLOB_SAS_TOKEN_DURATION` is set ([`internal/artifact/azure_blob_uploader.go` L60-L89](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob_uploader.go#L60-L89)) | Azure SDK ([`internal/artifact/azure_blob_downloader.go` L37-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob_downloader.go#L37-L67)) |

- **Client:** the destination parsing and URL construction in the table are exercised by unit tests: S3 destination parsing, ACL and server-side-encryption resolution ([`s3_uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_uploader_test.go)) and the `BUILDKITE_S3_*` credential provider ([`s3_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_test.go)); GCS URL, path-suffix and object-key agreement ([`gs_uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/gs_uploader_test.go)); Artifactory destination and download-path parsing ([`artifactory_uploader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/artifactory_uploader_test.go), [`artifactory_downloader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/artifactory_downloader_test.go)); and Azure Blob location parsing and its rejection cases ([`azure_blob_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob_test.go)).
- **Client:** any other non-empty destination fails before contacting the control plane ([`internal/artifact/uploader.go` L568-L569](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/uploader.go#L568-L569)).
- **Client:** each custom upload is a single work unit, so its update is `{"id", "state"}` with no multipart fields. The retry and state-update rules above still apply.
- **Client:** the upload instructions in the create response are ignored for custom destinations. The server can omit them.
- **Client:** downloads from custom destinations never use the search result's `url`. They rebuild the location from `upload_destination` plus `path`, and use credentials from the job's environment.
- **Client:** the agent-computed `url` matters only to consumers other than the agent's downloader (for example `artifact search --format %u`). With the Azure SAS option it carries a read-only SAS token, and a destination string can itself carry an Azure SAS query: the CLI redacts URL queries in a custom destination from its error messages ([`clicommand/artifact_upload.go` L180-L185](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L180-L185)). Whether the server validates, rewrites or stores these values as given is [Q-009-09](#open-questions).

**Download semantics per backend.** **Client:**

- Before downloading anything, `Downloader.Download` creates one S3 client per distinct bucket among the `s3://` results. If any creation fails, the whole command fails, including Buildkite-hosted artifacts in the same result set ([`internal/artifact/downloader.go` L92-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L92-L95), [L191-L211](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L191-L211)).
- The default custom-S3 path downloads with ranged GETs, hashes the result, and fails on mismatch when the search result's `sha256sum` is non-empty ([`internal/artifact/s3_downloader.go` L123-L170](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_downloader.go#L123-L170); tests `TestS3Downloader_MultipartDownload_VerifyChecksumMismatch` and `…VerifyChecksumSkippedWhenAbsent` in [`s3_downloader_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_downloader_test.go#L171-L243)). **Server (required):** for such artifacts `sha256sum` MUST be either empty or the lowercase hex digest the agent sent at create.
- Retry mechanisms differ by backend. Custom-S3 multipart relies on the SDK's `PartBodyMaxRetries = 5` with no outer 5 s loop ([L134-L142](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/s3_downloader.go#L134-L142)). Azure uses the SDK's per-block `MaxRetries = 5` ([`internal/artifact/azure_blob_downloader.go` L63-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/azure_blob_downloader.go#L63-L67)). GCS, Artifactory and custom-S3 single-stream use the generic `Download` loop of 5 attempts 5 s apart.

## Wire format

### ArtifactBatch (request body of artifacts.batch.create)

Source: [`api/artifacts.go` L53-L58](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L53-L58).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `id` | string (UUID) | always | Random per chunk, reused verbatim on retries |
| `artifacts` | array of [Artifact](#artifact-request-element) | always | 1–30 elements |
| `upload_destination` | string | always | `""` for Buildkite-hosted storage, otherwise the raw destination argument |
| `multipart_supported` | bool | omitted when false | `true` unless multipart is disabled |

### Artifact (request element)

Source: [`api/artifacts.go` L9-L51](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L9-L51).

| JSON name | Type | Presence | Value at create |
|-----------|------|----------|-----------------|
| `id` | string | always | `""` |
| `path` | string | always | Relative, `/`-separated |
| `absolute_path` | string | always | Local absolute path on the agent host |
| `glob_path` | string | always | `""` (never populated by the uploader) |
| `file_size` | int64 | always | Bytes |
| `sha1sum` | string | always | 40 lowercase hex |
| `sha256sum` | string | always | 64 lowercase hex |
| `job_id` | string | always | `""` |
| `created_at` | RFC 3339 time | always | `"0001-01-01T00:00:00Z"` |
| `url` | string | omitted when empty | Empty for Buildkite-hosted; computed for custom destinations |
| `upload_destination` | string | omitted when empty | Never set at create |
| `content_type` | string | omitted when empty | Always non-empty in practice |

The Go field `UploadInstructions` is tagged `json:"-"` and never serialised.

```json
{
  "id": "0b8c1f3e-6a4d-4e0b-9c43-1f8c2d7a9e11",
  "artifacts": [
    {
      "id": "",
      "path": "pkg/app.tar.gz",
      "absolute_path": "/var/lib/buildkite-agent/builds/agent-1/org/pipe/pkg/app.tar.gz",
      "glob_path": "",
      "file_size": 7340032,
      "sha1sum": "3f786850e387550fdab836ed7e6dc881de23001b",
      "sha256sum": "a948904f2f0f479b8f8197694b30184b0d2ed1c1cd2a1ec0fb85d299a192a447",
      "job_id": "",
      "created_at": "0001-01-01T00:00:00Z",
      "content_type": "application/gzip"
    }
  ],
  "upload_destination": "",
  "multipart_supported": true
}
```

### ArtifactBatchCreateResponse

Source: [`api/artifacts.go` L60-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L60-L95).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `id` | string | optional | Decoded, unused |
| `artifact_ids` | array of string | required | Same length and order as the request's `artifacts` |
| `upload_instructions` | [Instructions](#instructions) or null | required for Buildkite-hosted unless every artifact has a per-artifact entry | Shared template; `${artifact:path}` is expanded in `data` values only |
| `per_artifact_instructions` | object: artifact ID → [Instructions](#instructions) | optional | Overrides the template for that ID; not interpolated |

#### Instructions

| JSON name | Type | Notes |
|-----------|------|-------|
| `action` | [Action](#action) | Used when `actions` is empty or absent |
| `actions` | array of [Action](#action) | Non-empty means multipart; one action per part |
| `data` | object string → string | Form fields for the single upload; ignored for multipart |

#### Action

| JSON name | Type | Single form | Multipart part |
|-----------|------|-------------|----------------|
| `url` | string | Scheme, host and query used; path replaced by `path` | Used verbatim |
| `method` | string | HTTP method | HTTP method |
| `path` | string | Replaces the URL path | Ignored |
| `file_input` | string | Form field name of the file part | Ignored |
| `part_number` | int | Ignored | Part number; echoed with the ETag; determines byte-range order |

Single-upload example (an S3 POST policy):

```json
{
  "id": "0b8c1f3e-6a4d-4e0b-9c43-1f8c2d7a9e11",
  "artifact_ids": ["9d3c7e52-1f0a-4f8e-8c2b-0e6f1a2b3c4d"],
  "upload_instructions": {
    "action": {
      "url": "https://artifacts.example.com",
      "method": "POST",
      "path": "/",
      "file_input": "file"
    },
    "data": {
      "key": "org/pipe/build/job/${artifact:path}",
      "Content-Type": "application/gzip",
      "policy": "eyJ…",
      "x-amz-signature": "…"
    }
  },
  "per_artifact_instructions": {}
}
```

Multipart example (per-artifact):

```json
{
  "id": "0b8c1f3e-6a4d-4e0b-9c43-1f8c2d7a9e11",
  "artifact_ids": ["9d3c7e52-1f0a-4f8e-8c2b-0e6f1a2b3c4d"],
  "upload_instructions": null,
  "per_artifact_instructions": {
    "9d3c7e52-1f0a-4f8e-8c2b-0e6f1a2b3c4d": {
      "actions": [
        {"url": "https://artifacts.example.com/k?partNumber=1&uploadId=U&X-Amz-Signature=…", "method": "PUT", "part_number": 1},
        {"url": "https://artifacts.example.com/k?partNumber=2&uploadId=U&X-Amz-Signature=…", "method": "PUT", "part_number": 2}
      ]
    }
  }
}
```

### ArtifactBatchUpdateRequest

Source: [`api/artifacts.go` L107-L125](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L107-L125).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `artifacts` | array of ArtifactState | always | 1–30 elements |
| `artifacts[].id` | string | always | From `artifact_ids` |
| `artifacts[].state` | string | always | `finished` or `error` |
| `artifacts[].multipart` | bool | omitted when false | `true` when the upload had more than one part |
| `artifacts[].multipart_etags` | array | omitted when empty | Sorted by `part_number` |
| `…multipart_etags[].part_number` | int | always | |
| `…multipart_etags[].etag` | string | always | Verbatim `ETag` header value, quotes included |

```json
{
  "artifacts": [
    {
      "id": "9d3c7e52-1f0a-4f8e-8c2b-0e6f1a2b3c4d",
      "state": "finished",
      "multipart": true,
      "multipart_etags": [
        {"part_number": 1, "etag": "\"a54357aff0632cce46d942af68356b38\""},
        {"part_number": 2, "etag": "\"0c78aef83f66abc1fa1e8477f296d394\""}
      ]
    },
    {"id": "1e2f3a4b-5c6d-7e8f-9a0b-1c2d3e4f5a6b", "state": "error"}
  ]
}
```

### Artifact (search response element)

The response decodes into the same struct as the request element. Fields the agent reads are marked.

| JSON name | Type | Read by agent | Notes |
|-----------|------|---------------|-------|
| `id` | string | `search %i` | |
| `path` | string | download, search, shasum | Required for download |
| `absolute_path` | string | no | |
| `glob_path` | string | no | |
| `file_size` | int64 | `search %s` | |
| `sha1sum` | string | `search %S`, shasum | |
| `sha256sum` | string | `search %T`, `shasum --sha256`, custom-S3 multipart verification | Empty means "not available"; otherwise must equal the lowercase hex digest sent at create |
| `job_id` | string | `search %j` | |
| `created_at` | RFC 3339 | `search %c` | Must parse if present |
| `url` | string | download (Buildkite-hosted), `search %u` | Must be fetchable without credentials |
| `upload_destination` | string | download backend selection | Must be echoed for custom destinations |
| `content_type` | string | no | |

```json
[
  {
    "id": "4600ac5c-5a13-4e92-bb83-f86f218f7b32",
    "job_id": "0190c3f2-7b6a-4d1e-9a8b-2c3d4e5f6a7b",
    "path": "pkg/app.tar.gz",
    "file_size": 7340032,
    "sha1sum": "3f786850e387550fdab836ed7e6dc881de23001b",
    "sha256sum": "a948904f2f0f479b8f8197694b30184b0d2ed1c1cd2a1ec0fb85d299a192a447",
    "created_at": "2026-11-30T12:00:00Z",
    "url": "https://artifacts.example.com/download/4600ac5c?X-Amz-Signature=…",
    "upload_destination": ""
  }
]
```

## Configuration and gates

| Setting | Scope | Effect on the wire |
|---------|-------|--------------------|
| `BUILDKITE_ARTIFACT_PATHS` (job env) | executor | Non-empty runs the artifact phase, which invokes `artifact upload` with these paths, wrapped in `pre-artifact`/`post-artifact` hooks, also after a failed command and during the cancellation grace period ([`internal/job/executor.go` L375-L378](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L375-L378), [`internal/job/artifacts.go` L10-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/artifacts.go#L10-L39), [`internal/job/config.go` L208-L212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/config.go#L208-L212)). Supplied in the job payload environment; see [BK-AGENT-006](006-job-acquisition.md) |
| destination argument / `BUILDKITE_ARTIFACT_UPLOAD_DESTINATION` | upload | Selects Buildkite-hosted or a custom destination; sent as `upload_destination` |
| `--no-multipart-artifact-upload` / `BUILDKITE_NO_MULTIPART_ARTIFACT_UPLOAD` | upload, agent | Omits `multipart_supported`. Setting it on `agent start` ([`clicommand/agent_start.go` L830-L831](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L830-L831)) exports the env var to every job ([`clicommand/global.go` L128-L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L128-L132), [`agent/job_runner.go` L760-L762](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L760-L762)) |
| `--concurrency` / `BUILDKITE_ARTIFACT_UPLOAD_CONCURRENCY`; agent `--artifact-upload-concurrency` | upload | Parallel storage requests per chunk |
| `--content-type` / `BUILDKITE_ARTIFACT_CONTENT_TYPE` | upload | Overrides `content_type` for all files |
| `--literal`, `--delimiter` (default `;`), `--glob-resolve-follow-symlinks`, `--upload-skip-symlinks` | upload | Change which files become `artifacts[]` entries ([`clicommand/artifact_upload.go` L116-L136](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/artifact_upload.go#L116-L136)) |
| `--build` / `BUILDKITE_BUILD_ID` | download, search, shasum | `{build_id}` path segment |
| `--step` | download, search, shasum | `scope` |
| `--include-retried-jobs` / `BUILDKITE_AGENT_INCLUDE_RETRIED_JOBS` | download, search, shasum | `include_retried_jobs=true` |
| `--no-s3-multipart-download` / `BUILDKITE_NO_S3_MULTIPART_DOWNLOAD` | download | Custom S3 only; no control-plane effect |
| `--no-http2` / `BUILDKITE_NO_HTTP2` | all | Also disables HTTP/2 for storage requests |

## Open questions

- **Q-009-01:** The documentation names `new`, `error`, `finished`, `deleted` and `expired`. Which transitions into `deleted` and `expired` exist, and can `new` or `error` records expire? The agent only ever sends `finished`/`error` and only ever searches `state=finished`.
- **Q-009-02:** What are the exact matching semantics of `query`: glob dialect, whether `*` crosses `/`, case sensitivity, and whether it matches `path` only? How is `scope` resolved when a value could be a step key, a label and a job ID at once?
- **Q-009-03:** When `include_duplicates` is absent, the documentation describes a `400` for an ambiguous exact-path query and "most recent" for a glob. What exactly makes a query ambiguous, which artifact is "most recent" for a path uploaded more than once, and how does `include_retried_jobs` interact with it?
- **Q-009-04:** How should a server treat a repeated batch `id`: return the stored response byte-for-byte, re-sign fresh URLs, or reject a repeat whose `artifacts` differ from the original? Is the key scoped to the job?
- **Q-009-05:** How does the server decide between single and multipart instructions (size threshold, part count)? How should it interpret an update with `multipart` omitted but `multipart_etags` present, which the agent produces for a one-action multipart instruction?
- **Q-009-06:** What `url` does the server return in search results for Buildkite-hosted artifacts: a presigned storage URL or a control-plane redirect? What is its lifetime? Nothing in the agent depends on which one it is.
- **Q-009-07:** The documentation says expired artifacts cannot be downloaded. What happens to records that never receive an update, and to their incomplete multipart uploads (expiry, abort, visibility in other APIs)?
- **Q-009-08:** Which status codes and error bodies does the server use for create failures such as quota exhaustion (the comment cites `403`), an unknown or finished job, or a breached documented limit (per-job count, per-artifact size, cumulative size, rate)? Which status does an ambiguous search return besides the documented `400`? Does update reject unknown artifact IDs, or IDs belonging to another job?
- **Q-009-09:** Does the server validate or rewrite `upload_destination` and the agent-computed `url` for custom destinations, and does it store SAS-bearing URLs as given?
