---
id: BK-AGENT-013
title: Cache Registry API
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/cache.go
    - api/cache_test.go
    - api/cache_internal_test.go
    - api/client.go
    - api/retryable.go
    - internal/agenthttp/auth.go
    - internal/agenthttp/client.go
    - internal/cache/cache.go
    - internal/cache/client.go
    - internal/cache/save.go
    - internal/cache/restore.go
    - internal/cache/restore_test.go
    - internal/cache/restore_log.go
    - internal/cache/restore_log_test.go
    - internal/cache/digest.go
    - internal/cache/download_budget.go
    - internal/cache/exec.go
    - internal/cache/exec_test.go
    - internal/cache/integration_test.go
    - internal/cache/archive/validate.go
    - internal/cache/configuration/cache.go
    - internal/cache/configuration/key_part.go
    - internal/cache/store/store.go
    - internal/cache/store/blob.go
    - internal/cache/store/s3.go
    - internal/cache/store/nsc.go
    - internal/cache/store/file.go
    - clicommand/cache_shared.go
    - clicommand/cache_save.go
    - clicommand/cache_save_test.go
    - clicommand/cache_restore.go
    - clicommand/cache_exec.go
    - clicommand/commands.go
    - clicommand/global.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-009
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-013: Cache Registry API

## Summary

The cache registry API lets a job save directories to a shared cache and restore them in later jobs. The `buildkite-agent cache save`, `cache restore` and `cache exec` subcommands initiate it from inside a job. The agent's worker loop never calls it, and only the three subcommands import `internal/cache`: a search for importers finds [`clicommand/cache_save.go` L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L11), [`clicommand/cache_restore.go` L13](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L13) and [`clicommand/cache_exec.go` L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_exec.go#L16). The command group is registered in [`clicommand/commands.go` L56-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L56-L65). The capability is optional: a server that never sees these subcommands invoked never receives these requests. No experiment or feature flag gates it.

The API has two planes:

- **Registry (control plane).** Seven JSON endpoints under `/cache_registries/{registry}` on the agent API endpoint. They resolve a registry's store type, look up entries by address (`target_paths` and `cache_key`), and record an entry's lifecycle: create, commit, retrieve, confirm and expire.
- **Blob store (data plane).** The archive bytes go directly between the agent and a store that the agent configures itself from `--cache-store-url` / `BUILDKITE_AGENT_CACHE_STORE_URL` (S3, Namespace `nsc`, or a local `file://` directory), using ambient credentials. **Client:** at the baseline, the agent decodes the `upload_instructions`, `download_instructions` and `multipart` fields from the registry but never reads them. No transfer is driven by server-issued instructions (see [Blob store transfers](#blob-store-transfers)).

Entries are content-addressed. The archive's SHA-256 digest is both the blob's identity on the wire and its object name in the store, and restore verifies the digest before touching the workspace.

Caching is fail-open by default. A failed save or restore is logged and the build continues, unless the user passes `--cache-fail-on-error` or the restore has already modified the target paths ([`internal/cache/cache.go` L99-L181](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/cache.go#L99-L181)).

### Response convention

The cache endpoints do not use the agent's general response handling ([BK-AGENT-001](001-transport-and-conventions.md)). **Client:** `cacheDo` sends through the shared HTTP stack but does not treat non-2xx as an error. It reports an error only for transport failures, status ≥ 500, a non-JSON `Content-Type` on a non-empty body, or an undecodable body. Each operation then classifies the status itself ([`api/cache.go` L395-L435](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L395-L435)):

| Operation | Success | Miss (not an error) | Every other status |
|-----------|---------|---------------------|--------------------|
| `cache.registry.get` | exactly 200 | — | error |
| `cache.entry.peek` | exactly 200 (exists) | 404 with `message` = `Cache entry not found` | error |
| `cache.entry.create` | exactly 200 | — | error |
| `cache.entry.commit` | exactly 200 | — | error |
| `cache.entry.retrieve` | exactly 200 (hit) | 404 with `message` = `Cache entry not found` | error |
| `cache.entry.expire` | any 2xx | — | error |
| `cache.entry.confirm` | any 2xx | — | error |

For peek and retrieve, a 404 whose `message` is `Cache registry not found` is an error with a distinct text. A 404 with any other message, or with none, is a generic "not found" error, and 400 is a "bad request" error ([`api/cache.go` L445-L465](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L445-L465); [`api/cache_test.go` L60-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L60-L121)). The message match is exact and case-sensitive ([`api/cache.go` L20-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L20-L25)).

- **Server (required):** a cache miss on peek or retrieve MUST be a 404 whose JSON body has `"message": "Cache entry not found"` exactly. Any other way of signalling a miss is reported to the user as a failure.
- **Server (required):** every response body with status < 500 MUST carry a JSON media type: `application/json` (any parameters, any case) or `application/<anything>+json`. A non-empty body of any other type is an error even on 200 ([`api/cache.go` L474-L484](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L474-L484); [`api/cache_internal_test.go` L5-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_internal_test.go#L5-L32); [`api/cache_test.go` L85-L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L85-L102)).
- **Client:** a body is skipped without a content-type check only when Go's HTTP stack reports it as `http.NoBody`, which happens when `Content-Length: 0` is sent or the HTTP/2 stream ends with the headers ([`api/cache.go` L415-L417](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L415-L417)). A chunked empty body must still be labelled JSON. A server that labels every response `application/json`, including empty ones, meets both cases.
- **Client:** response decoding is strict about types. `json.Unmarshal` fails the call when a field's JSON type does not match the Go type, even though unknown fields are ignored ([`api/cache.go` L431-L433](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L431-L433)). Examples are `"existed": "true"`, `"retention_days": "7"`, `"fallback": 1`, `"scopes": []`, `"upload_instructions": "url"`, or an `expires_at` that is not RFC 3339. On a 2xx or a 4xx other than 429, that error is not retried (see [Retry](#retry-timeouts-and-concurrency)), so the operation fails. **Server (required):** response fields MUST have the JSON types given in [Wire format](#wire-format), or be absent or `null`.
- **Client:** status ≥ 500 is an error before the body is read, so 5xx bodies are never inspected.

### Path construction

**Client:** `cachePath` escapes the registry slug with `url.PathEscape`, not the `railsPathEscape` used by other endpoints. A `.` in the slug is therefore sent literally, `/` becomes `%2F`, and `~` is sent unescaped ([`api/cache.go` L386-L393](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L386-L393); compare [`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). The format strings start with `/`, but `joinURLPath` trims leading slashes from the path and joins it to the endpoint with exactly one `/`, so the result is `{endpoint}/cache_registries/{registry}/…` ([`api/client.go` L547-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L547-L549)). The default registry is `~`, which yields `/cache_registries/~/retrieve` on the wire ([`internal/cache/restore_test.go` L199-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L199-L203)).

- **Server (required):** the server MUST route `/cache_registries/~/…` and treat the literal `~` as the default registry of the caller's cluster (the CLI help says so: [`clicommand/cache_shared.go` L31-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_shared.go#L31-L36)). How the server resolves it is open (Q-013-03).
- **Client:** registry slugs that contain `.` reach the server unescaped. The URL rules shared by every endpoint belong to [BK-AGENT-001](001-transport-and-conventions.md).

### Authentication

**Client:** every cache subcommand builds its client with `loadAPIClientConfig(cfg, "AgentAccessToken")`. The token comes from `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN` and the endpoint from `--endpoint` / `BUILDKITE_AGENT_ENDPOINT` ([`clicommand/cache_save.go` L98-L104](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L98-L104); [`clicommand/cache_restore.go` L142-L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L142-L143); [`clicommand/cache_exec.go` L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_exec.go#L82); [`clicommand/global.go` L34-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L53), [L599-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L631)). The token is sent as `Authorization: Token <token>` ([`internal/agenthttp/auth.go` L55-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L55-L60); [`api/cache_test.go` L30-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L30-L32)). Inside a job that variable holds the job-scoped access token. Its issuance and identity belong to [BK-AGENT-002](002-authentication-and-credentials.md). For all three subcommands, the configuration loader rejects an empty token before any request: `APIConfig.AgentAccessToken` carries `validate:"required"`, and the loader walks embedded fields ([`clicommand/global.go` L409-L415](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L409-L415), [L651-L668](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L651-L668)). The process then exits 1 with `Missing agent-access-token.`. This happens even for `cache exec`, whose other cache failures are fail-open. `cache save` repeats the check after loading, which makes its own check redundant. The cache API is therefore never called without an `Authorization` header.

- **Server (inferred):** the server derives everything it needs about the caller (cluster, pipeline, branch, build) from the job token, because no request body carries it. This rests on the absence of any such field in the request schemas, and on `scopes` with keys `pipeline`, `branch` and `build` appearing only in responses ([`internal/cache/restore_log.go` L73-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_log.go#L73-L84)).

The usual headers from [BK-AGENT-001](001-transport-and-conventions.md) apply: `User-Agent`, `Accept: application/json`, `Content-Type: application/json` when there is a body, and any `BUILDKITE_REQUEST_HEADER_*` headers ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)). `Buildkite-Timeout-Milliseconds` is sent only when the request context has a deadline. In the cache flows that is only `cache.entry.confirm`, whose context has a 5-second deadline.

### Retry, timeouts and concurrency

**Client:** every registry call in the save and restore flows is wrapped in the same `roko` retrier: at most 5 attempts, `ExponentialSubsecond(500ms)`, and `WithJitter()`, which adds a random 0–1 s to each wait. The waits before attempts 2–5 are about 500, 737, 1087 and 1603 ms plus jitter, about 3.9–7.9 s of sleeping in total. A source comment says "~3.4s" ([`internal/cache/restore.go` L133-L141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L133-L141)). Retry classification is `api.BreakOnNonRetryable` ([`api/retryable.go` L30-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L30-L39), [L99-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L99-L120); semantics owned by [BK-AGENT-014](014-error-handling-and-reliability.md)). Applied to `cacheDo`, it behaves as follows:

- Status 429 or ≥ 500 is retried.
- Any other status that produced an error stops at once: 400, 403, 404 with an unrecognised message, 201 on an exact-200 operation, or a non-JSON body on a 2xx or on a 4xx other than 429. `cacheDo`'s content-type and decode errors are plain errors, not `UndecodableResponseError`, so they are classified by the response status. A non-JSON or undecodable body is therefore fatal on a 2xx or on a 4xx other than 429, but a 429 with an HTML body is retried.
- A transport error with no response is retried when it is a timeout or a known connection error.
- `Retry-After` is not consulted.

Each attempt is bounded by the API client's default 60-second whole-request timeout. The cache commands never override it ([`internal/agenthttp/client.go` L12-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L12-L26); [`api/client.go` L87-L123](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L87-L123)). `cache.entry.confirm` alone has an extra 5-second deadline over its whole retry loop (see [`cache.entry.confirm`](#cacheentryconfirm)).

**Client:** `cache save` and `cache restore` process the selected caches with a pool of `--concurrency` workers (default 2; a value ≤ 0 means `GOMAXPROCS`). Each cache's calls run in sequence, so a server sees up to `concurrency` independent cache flows in parallel from one job step ([`internal/cache/cache.go` L99-L276](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/cache.go#L99-L276); [`clicommand/cache_shared.go` L49-L54](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_shared.go#L49-L54)). The first fatal failure cancels the shared context, which aborts the other workers' in-flight requests. A failure is fatal under `--cache-fail-on-error`. For restore, a failure after the target paths were modified (`errRestoreMutatedTargets`) is fatal even without that flag ([`internal/cache/cache.go` L120-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/cache.go#L120-L129)). `cache exec` handles exactly one cache.

## Interaction sequences

### Save

The order is peek, then registry lookup. The registry is fetched only when the entry does not already exist ([`internal/cache/save.go` L95-L183](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L95-L183)).

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (cache save)
    participant R as Registry API
    participant S as Blob store (agent-managed)

    Note over A: resolve cache_key parts, check target_paths exist
    alt not --force
        A->>R: POST /cache_registries/{r}/peek {target_paths, cache_key}
        alt 200 (exists)
            R-->>A: 200 {…}
            Note over A: "Cache already exists, not saving" — done
        else 404 "Cache entry not found"
            R-->>A: 404 {"message":"Cache entry not found"}
        end
    end
    A->>R: GET /cache_registries/{r}
    R-->>A: 200 {"store":"agent_managed"|"local_file", …}
    Note over A: validate store + --cache-store-url scheme
    Note over A: build zip archive, sha256 = D, size = N
    A->>R: PUT /cache_registries/{r}/store {target_paths, cache_key, blobs:[{digest D, file_size N, compression "zip"}], platform}
    R-->>A: 200 {"upload_id": U, "retention_days": T, …}
    alt not --force
        A->>S: Stat(D)
        S-->>A: size (or not found / error)
    end
    alt blob D already stored with size N (and not --force)
        Note over A: skip upload
    else
        A->>S: Upload(D, retention T days)
        S-->>A: ok
    end
    A->>R: PUT /cache_registries/{r}/commit {upload_id U, stats}
    R-->>A: 200 {…}
```

The steps are as follows:

1. **Peek** (skipped under `--force`). An existing entry ends the save successfully without archiving anything ([`internal/cache/save.go` L95-L142](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L95-L142); [`internal/cache/integration_test.go` L511-L539](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L511-L539)).
2. **Registry lookup.** The only field read is `store` ([`internal/cache/save.go` L144-L183](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L144-L183)).
3. **Archive.** The archive is a zip with an embedded manifest. Its format is agent-private and opaque to the server ([`internal/cache/archive/validate.go` L10-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/archive/validate.go#L10-L27)).
4. **Create.** One blob describes the archive. The agent derives the store object name from the digest itself, because the server does not echo one ([`internal/cache/save.go` L217-L262](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L217-L262)).
5. **Dedup and upload.** If the store already holds a blob under the digest with the same size, the upload is skipped. Any error from `Stat` means "not stored" ([`internal/cache/save.go` L269-L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L269-L315), [L379-L396](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L379-L396); [`internal/cache/integration_test.go` L544-L621](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L544-L621)). A skipped upload still creates and commits the entry.
6. **Commit.** `e_tags` is never sent ([`internal/cache/save.go` L331-L362](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L331-L362)).

Failure paths in the save flow. Every registry call runs in the same 5-attempt retry loop. "Fatal" means the save fails: a warning, or a non-zero exit under `--cache-fail-on-error`.

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (cache save)
    participant R as Registry API
    participant S as Blob store

    A->>R: any registry call (peek, GET registry, store, commit)
    alt 429 or 5xx or timeout / connection error
        R-->>A: 429 / 5xx
        Note over A: wait about 0.5 to 1.6 s plus 0 to 1 s jitter, retry (5 attempts max)
        Note over A: still failing after attempt 5, fatal
    else 404 "Cache registry not found" (peek)
        R-->>A: 404 {"message":"Cache registry not found"}
        Note over A: fatal, no retry
    else 400, 403, other 4xx, non-200 2xx, or non-JSON body
        R-->>A: e.g. 403 {"message":"…policy…"} on PUT …/store
        Note over A: fatal, no retry, no commit
    end
    Note over A,S: after a successful create
    A->>S: Upload(D)
    alt upload fails
        S-->>A: error
        Note over A: fatal, entry stays uncommitted, nothing sent to the registry
    else commit fails after retries
        A->>R: PUT …/commit {upload_id U}
        R-->>A: error status
        Note over A: fatal, blob is in the store, entry uncommitted
    end
```

**Client:** a failure after create (in upload or commit) leaves the created entry uncommitted. The agent sends nothing to abandon it.

The request sequence is pinned by [`clicommand/cache_save_test.go` L22-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save_test.go#L22-L163). Without `--force` it is `POST …/peek` followed, on a miss, by `GET …`, `PUT …/store` and `PUT …/commit`. With `--force` it is the same without peek. A 403 on `PUT …/store` (registry policy denial) ends the save without commit.

### Restore

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (cache restore)
    participant R as Registry API
    participant S as Blob store (agent-managed)

    A->>R: POST /cache_registries/{r}/retrieve {target_paths, cache_key[mandatory flags]}
    alt miss
        R-->>A: 404 {"message":"Cache entry not found", "restore_diagnostics":{…}}
        Note over A: report search, "Cache miss", done (no further calls)
    else hit (exact: fallback=false) or fallback hit (fallback=true)
        R-->>A: 200 {target_paths, cache_key, blobs:[{digest D}], store, fallback, scopes, upload_id U, retention_days T, …}
        Note over A: validate store + --cache-store-url
        A->>S: Download(D) (subject to --download-timeout budget)
        alt blob missing
            S-->>A: not found
            A->>R: POST …/expire {target_paths, cache_key, scopes, upload_id U}
            R-->>A: 2xx {"existed": true|false}
            Note over A: clean miss — targets untouched
        else downloaded
            Note over A: sha256(file) == D ?
            alt digest mismatch
                A->>R: POST …/expire {…, upload_id U}
                R-->>A: 2xx {"existed": …}
                Note over A: clean miss — targets untouched
            else digest ok
                opt fallback=false and store supports refresh
                    A->>S: RefreshRetention(D, T days)
                end
                Note over A: validate zip manifest
                alt archive unreadable
                    A->>R: POST …/expire {…, upload_id U}
                    R-->>A: 2xx
                    Note over A: clean miss — targets untouched
                else archive ok
                    Note over A: clean target_paths, extract
                    opt fallback=false
                        A->>R: POST …/confirm {target_paths, cache_key, scopes, upload_id U, stats} (≤5s total)
                        R-->>A: 2xx
                    end
                    Note over A: "Cache restored using exact|fallback key …"
                end
            end
        end
    end
```

Failure paths in the restore flow other than the corrupt-blob branches above. None of them calls expire, and none touches the target paths. By default each is a warning and the build continues ([`internal/cache/cache.go` L120-L139](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/cache.go#L120-L139)).

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent (cache restore)
    participant R as Registry API
    participant S as Blob store

    A->>R: POST …/retrieve
    alt 429 or 5xx or timeout / connection error
        R-->>A: 429 / 5xx
        Note over A: retry, up to 5 attempts, then "failed to retrieve cache"
    else 404 "Cache registry not found", other 404, 400, other status, non-JSON or mistyped body
        R-->>A: error
        Note over A: "failed to retrieve cache", no retry
    else 200 with unsupported store, or agent_managed without a usable --cache-store-url
        R-->>A: 200 {"store":"…"}
        Note over A: "invalid cache store configuration"
    else 200 with empty blobs
        R-->>A: 200 {"blobs":[]}
        Note over A: "cache entry has no blobs to download"
    else 200, then the download fails (not a missing blob)
        R-->>A: 200 {…}
        A->>S: Download(D)
        S-->>A: error, or --download-timeout budget exhausted
        Note over A: "failed to download cache", temp files removed
    end
```

The restore flow is implemented in [`internal/cache/restore.go` L87-L418](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L87-L418). The decision points are:

- **Miss.** 404 `Cache entry not found` returns with `CacheRestored=false` and makes no further calls. `restore_diagnostics` from the 404 body is still shown to the user, because the response body is decoded on 404 ([`internal/cache/restore.go` L156-L176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L156-L176); [`internal/cache/restore_test.go` L138-L243](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L138-L243)).
- **Store validation.** The `store` value from the retrieve response, not from `cache.registry.get`, selects the blob store on restore. Restore never calls `cache.registry.get` ([`internal/cache/restore.go` L190-L196](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L190-L196), [L546-L573](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L546-L573)).
- **Empty `blobs`.** A 200 with an empty `blobs` is an error ("cache entry has no blobs to download"), not an invalidation. The agent sends no expire for it ([`internal/cache/restore.go` L557-L559](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L557-L559); "hit without downloadable blob" case in [`internal/cache/restore_test.go` L188-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L188-L193)).
- **Corrupt or missing blob.** A missing blob (`store.ErrBlobNotFound`), a digest mismatch, or an unreadable archive each produce one `cache.entry.expire`, then a clean miss. The target paths are not touched ([`internal/cache/restore.go` L201-L294](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L201-L294); [`internal/cache/integration_test.go` L809-L933](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L809-L933), [L1167-L1250](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L1167-L1250), [L1283-L1370](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L1283-L1370)). Other download errors, including the `--download-timeout` budget running out, are reported as errors with no expire. By default they are fail-open.
- **Digest verification.** Verification runs only when `digest.algorithm` is `sha256`. Any other algorithm skips it silently ([`internal/cache/digest.go` L34-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/digest.go#L34-L71)).
- **Confirm.** Confirm runs only after a successful extract and only when `fallback` is false. A confirm failure never fails the restore ([`internal/cache/restore.go` L380-L397](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L380-L397); [`internal/cache/integration_test.go` L657-L691](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L657-L691), [L773-L807](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L773-L807)).

### Exec

**Client:** `cache exec --name N -- cmd…` composes the two flows. It sets neither `Concurrency` nor `Force`. `--force` is not an exec flag ([`clicommand/cache_exec.go` L96-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_exec.go#L96-L103)). The steps are as follows ([`internal/cache/exec.go` L36-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/exec.go#L36-L121)):

1. It resolves the key once and pins it as literal parts, so every part is sent with `mandatory: true` and `fallback_limit` is ignored.
2. It appends `.buildkite-cache-exec-<N>.v1.log` to `target_paths`. On the wire, an exec entry therefore has a different address from a plain `cache save` of the same cache ([`internal/cache/exec_test.go` L259-L288](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/exec_test.go#L259-L288)).
3. It runs restore. On a hit with a readable log it replays the output and makes no further calls.
4. Otherwise it runs the command and, if the command succeeds, runs save. Save's peek is not skipped ([`internal/cache/exec.go` L104-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/exec.go#L104-L113)).
5. A registry hit whose restored log is missing or unreadable falls through to step 4 ([`internal/cache/exec.go` L78-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/exec.go#L78-L91)). The server then sees retrieve (200), possibly confirm, then peek (200), and no new entry. Because peek reports that the entry exists, each later exec repeats this, running the command and saving nothing, until the entry is expired or replaced.

## State machines

The registry entry's lifecycle, as the client drives and observes it. Only the transitions the agent triggers are evidenced. Retention expiry and abandonment of uncommitted entries are inferred.

```mermaid
stateDiagram-v2
    [*] --> Created: cache.entry.create (200, new upload_id)
    Created --> Committed: cache.entry.commit {upload_id}
    Created --> Abandoned: upload or commit never completes
    Abandoned --> [*]: server-side cleanup (inferred)
    Committed --> Committed: confirm with matching upload_id (retention refreshed, inferred)
    Committed --> Committed: re-save at same address (replaced, new upload_id, last write wins)
    Committed --> Expired: expire with matching or empty upload_id (existed true)
    Committed --> Expired: retention lapses (expires_at, inferred)
    Expired --> [*]
    Expired --> Created: later save at same address
```

- **Client:** the agent only creates, commits, confirms and expires. It never polls entry state.
- **Server (inferred):** an entry becomes visible to peek and retrieve only once committed. The upstream test double hides uncommitted entries from both ([`internal/cache/integration_test.go` L106-L196](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L106-L196)). A server that exposed uncommitted entries would let restore download a blob that may not exist yet. The agent would then treat it as a missing blob and expire the entry.
- **Server (inferred):** re-saving under an existing address replaces the entry. The `cache save` help text says "Concurrent saves are last-write-wins" and that `--force` replaces the entire cache at the same address ([`clicommand/cache_save.go` L40-L51](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L40-L51)). The request carries no "force" signal, so the server cannot tell a forced save from an unforced one.

## Operations

### `cache.registry.get`

- **Method and path:** `GET /cache_registries/{registry}`. No body.
- **Client:** `api.(*Client).CacheRegistry` ([`api/cache.go` L228-L248](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L228-L248)).
- **Call site:** save only, after a peek miss or under `--force` ([`internal/cache/save.go` L144-L172](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L144-L172)).
- **Response:** [`CacheRegistryResp`](#cacheregistryresp). Exactly 200 is success.
- **Server (required):** the response MUST include `store` with one of `agent_managed` or `local_file`. Any other value, including empty, fails the save with "unsupported cache store" ([`internal/cache/save.go` L423-L444](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L423-L444); [`internal/cache/store/store.go` L7-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/store.go#L7-L31)).
- **Client:** `uuid` and `name` are decoded and ignored.
- **Errors:** a non-200 status is an error. Status 429 and ≥ 500 are retried. A missing registry has no special handling here, so whatever status the server returns is reported as "failed to get cache registry: <status>" (Q-013-03).

### `cache.entry.peek`

- **Method and path:** `POST /cache_registries/{registry}/peek`.
- **Client:** `api.(*Client).CacheEntryPeekExists` ([`api/cache.go` L250-L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L250-L270)).
- **Call site:** save when not `--force` ([`internal/cache/save.go` L95-L127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L95-L127)).
- **Request:** [`CacheEntryPeekReq`](#cacheentrypeekreq), with `target_paths` and `cache_key` (including `mandatory` flags) as configured.
- **Response:** [`CacheEntryPeekResp`](#cacheentrypeekresp). 200 means the entry exists. 404 with `Cache entry not found` means it does not.
- **Client:** apart from the status and `message`, the response body is ignored. A 200 with `{}` suffices ([`clicommand/cache_save_test.go` L57-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save_test.go#L57-L63)).
- **Server (inferred):** peek reports "exists" only for a committed entry at the exact address. This rests on the test double, which hides uncommitted entries and matches the full address. A positive peek makes the agent skip the save entirely. If peek matched on mandatory parts only, as retrieve's fallback does, a changed optional part would never be saved. Whether peek honours `mandatory` is open (Q-013-08).
- **Errors:** `Cache registry not found` returns an error immediately with no retry, and the save fails (fail-open by default). Status 400 and other 4xx are not retried. Status 429 and ≥ 500 are retried.

### `cache.entry.create`

- **Method and path:** `PUT /cache_registries/{registry}/store`.
- **Client:** `api.(*Client).CacheEntryCreate` ([`api/cache.go` L272-L292](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L272-L292)).
- **Call site:** [`internal/cache/save.go` L227-L251](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L227-L251).
- **Request:** [`CacheEntryCreateReq`](#cacheentrycreatereq): `target_paths`, `cache_key`, exactly one blob with `{algorithm: "sha256", value: <hex>}`, the archive size, `compression: "zip"`, and `platform` = `GOOS/GOARCH` ([`internal/cache/client.go` L100-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/client.go#L100-L107)).
- **Response:** [`CacheEntryCreateResp`](#cacheentrycreateresp). Exactly 200 is success. Status 201 is an error.
- **Server (required):** `upload_id` MUST be a non-empty string that `cache.entry.commit` accepts. The agent sends it back verbatim as the only commit parameter.
- **Server (inferred):** `retention_days` is the entry's TTL in days. This rests on the field comment "matching the registry entry's TTL". The agent passes it to the blob store's upload (`nsc --expires_in`). Zero or absent falls back to 72 h on nsc and is ignored by S3 and `file`.
- **Client:** `multipart`, `upload_instructions` and `message` are decoded and ignored (Q-013-01).
- **Retry and idempotency:** create is retried on 429, ≥ 500 and transport errors. The source comment says each call generates a fresh upload ID server-side, and that "orphaned temp rows + presigned URLs self-expire" ([`internal/cache/save.go` L219-L221](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L219-L221)).
  - **Server (inferred):** create is safe to repeat, and each call may return a new `upload_id`. This rests on the comment above. **Client:** the agent commits only the last `upload_id` it received.
- **Errors:** a policy denial is observed as 403 with a JSON `message`. It is not retried, and the save fails with "failed to create cache entry: failed to save: 403 Forbidden" ([`clicommand/cache_save_test.go` L64-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save_test.go#L64-L70), [L105-L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save_test.go#L105-L110)).
- **Postcondition:** an uncommitted entry exists with that `upload_id`. The agent then uploads the blob to the store under `<digest>`.

### `cache.entry.commit`

- **Method and path:** `PUT /cache_registries/{registry}/commit`.
- **Client:** `api.(*Client).CacheEntryCommit` ([`api/cache.go` L294-L314](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L294-L314)).
- **Call site:** [`internal/cache/save.go` L336-L357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L336-L357).
- **Request:** [`CacheEntryCommitReq`](#cacheentrycommitreq), with `upload_id` and `stats`. The request carries no registry address, only `upload_id`. `e_tags` is never populated ([`internal/cache/save.go` L342-L344](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L342-L344)).
- **Response:** [`CacheEntryCommitResp`](#cacheentrycommitresp). Exactly 200 is success. A 400 is an error ([`api/cache_test.go` L303-L319](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L303-L319)).
- **Server (required):** the server MUST NOT require `e_tags` for registries whose store is `agent_managed` or `local_file`. The agent never sends it ([`api/cache.go` L194-L201](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L194-L201)).
- **Server (required):** commit MUST succeed when the `stats` object is present. Save always sends it, and a rejected commit fails the save. **Server (inferred):** the server only logs `stats` and never rejects a request over its content. This rests on the field comment ([`api/cache.go` L203-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L203-L206)).
- **Retry and idempotency:** commit is retried on 429, ≥ 500 and transport errors. The source comment calls the server-side write "an unconditional overwrite with deterministic content" ([`internal/cache/save.go` L331-L333](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L331-L333)).
  - **Client:** if a commit succeeds but its response is lost, the agent retries it. Unless the server answers a repeated commit of the same `upload_id` with 200, a successful save is then reported as a failure (Q-013-10).
- **Postcondition:** the entry is visible to peek and retrieve.

### `cache.entry.retrieve`

- **Method and path:** `POST /cache_registries/{registry}/retrieve`.
- **Client:** `api.(*Client).CacheEntryRetrieve` ([`api/cache.go` L316-L337](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L316-L337)).
- **Call site:** restore and exec ([`internal/cache/restore.go` L137-L160](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L137-L160)).
- **Request:** [`CacheEntryRetrieveReq`](#cacheentryretrievereq), with `target_paths` and `cache_key`. A part is `mandatory` if and only if it is at or before the part that declares `fallback_limit`. Without that declaration every part is mandatory ([`internal/cache/configuration/key_part.go` L152-L180](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/configuration/key_part.go#L152-L180)). `platform` is not sent.
- **Response:** [`CacheEntryRetrieveResp`](#cacheentryretrieveresp). Exactly 200 is a hit, possibly by fallback. 404 with `Cache entry not found` is a miss, and the body MAY still carry `restore_diagnostics`.
- **Server (required)** for a 200:
  - `blobs` MUST contain at least one element. The agent downloads `blobs[0]` from the store under the object name `blobs[0].digest.value`.
  - `blobs[0].digest` MUST equal the digest from the create call that wrote the blob. Otherwise digest verification fails and the agent expires the entry.
  - `store` MUST be `agent_managed` or `local_file`.
  - `expires_at`, if present, MUST be an RFC 3339 string or `null`. Any other value fails the decode and, on 200, is not retried.
- **Client (invalidation and confirmation):**
  - The agent takes the address for expire and confirm from the 200's `target_paths` and `cache_key`, the resolved entry's own. When either is empty, the agent skips expire and confirm with a warning ([`internal/cache/restore.go` L435-L438](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L435-L438), [L498-L501](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L498-L501); [`internal/cache/restore_test.go` L450-L461](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L450-L461)).
  - On a fallback hit, `cache_key` is the stored entry's key, not the requested one: the `"fallback hit"` fixture requests `npm-v1-current` and receives `npm-v1-older` ([`internal/cache/restore_test.go` L169-L175](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L169-L175)).
- **Server (inferred):** fallback matching works as follows:
  - An entry matches when its `target_paths` (an order-insensitive set) and the mandatory parts of its `cache_key` match ([`clicommand/cache_restore.go` L29-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L29-L33)).
  - The search tries the full key, then successively shorter keys that keep all mandatory parts, across one or more scope candidates. Each attempt can be a `miss`, `hit`, `denied` (by a named policy rule) or `incomplete`. The search may stop when a budget runs out ([`internal/cache/restore_log_test.go` L16-L150](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_log_test.go#L16-L150)).
  - Exact ordering, scope derivation and budget are open (Q-013-05, Q-013-06).
  - A policy denial is reported as a miss (404 `Cache entry not found` with `denied` attempts), not as 403.
- **Client:** `expires_at`, `multipart`, `download_instructions` and `message` (on 200) have no behavioural effect. `fallback` controls whether the agent refreshes blob retention and whether it confirms. `retention_days` is passed to the store's refresh. `scopes` and `upload_id` are echoed.
- **Errors:** `Cache registry not found` and any other non-200/non-miss status is an error. Status 429 and ≥ 500 are retried. After the final failure, restore reports an error, which is fail-open by default.

### `cache.entry.expire`

- **Method and path:** `POST /cache_registries/{registry}/expire`.
- **Client:** `api.(*Client).CacheEntryExpire` ([`api/cache.go` L339-L361](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L339-L361)).
- **Call site:** `invalidateStaleEntry`, on a missing blob, digest mismatch or unreadable archive ([`internal/cache/restore.go` L428-L468](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L428-L468)).
- **Request:** [`CacheEntryExpireReq`](#cacheentryexpirereq). `target_paths`, `cache_key`, `scopes` and `upload_id` are copied verbatim from the retrieve response, not recomputed.
- **Response:** [`CacheEntryExpireResp`](#cacheentryexpireresp). Any 2xx is success. A non-2xx, such as 404 from a missing route, is an error and not an idempotent miss ([`api/cache_test.go` L385-L402](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L385-L402)).
- **Server (inferred):** expire is idempotent at the HTTP level. Expiring an absent entry, an entry whose scopes do not match, or an entry re-saved since `upload_id` returns 2xx with `existed: false`. This rests on the response type's comment, the upstream tests and the test double. The agent swallows every expire failure, so a non-2xx here costs only the invalidation, not the restore ([`api/cache.go` L139-L147](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L139-L147); [`api/cache_test.go` L357-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L357-L380)). The agent retries on 429, ≥ 500 and transport errors, so a retried expire can follow a successful one.
- **Server (inferred):** when `upload_id` is non-empty, the server expires the entry only if its current upload ID equals it, according to the request field's comment and the test double. This is an optimistic-concurrency guard, so a concurrent re-save survives even with identical content ([`api/cache.go` L133-L136](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L133-L136); [`internal/cache/restore_test.go` L325-L343](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L325-L343)). When `upload_id` is absent, the expire is unconditional.
- **Server (inferred):** `scopes` identifies the resolved entry's scope, and the server addresses the entry by the echoed scopes rather than re-resolving them from the caller's current policy, according to the field comments ([`api/cache.go` L95-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L95-L99), [L129-L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L129-L132); [`api/cache_test.go` L408-L467](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L408-L467); [`internal/cache/integration_test.go` L881-L933](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L881-L933)).
- **Client:** `existed` only changes what the agent reports: "invalidated stale entry" versus "entry may already have been removed or replaced by a newer save" ([`internal/cache/restore.go` L535-L544](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L535-L544); [`internal/cache/restore_test.go` L282-L297](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L282-L297)). An expire failure is logged and swallowed. Either way the restore is a clean miss.
- **Postcondition:** a later save's peek misses, so the save re-creates the entry. Expire is not bounded by any deadline beyond the job context and the per-attempt 60 s.

### `cache.entry.confirm`

- **Method and path:** `POST /cache_registries/{registry}/confirm`.
- **Client:** `api.(*Client).CacheEntryConfirm` ([`api/cache.go` L363-L384](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L363-L384)).
- **Call site:** `confirmRestoreSucceeded` ([`internal/cache/restore.go` L470-L533](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L470-L533)).
- **Request:** [`CacheEntryConfirmReq`](#cacheentryconfirmreq). The address, `scopes` and `upload_id` are echoed from the retrieve response. `stats` includes `cleanup_ms`.
- **Response:** [`CacheEntryConfirmResp`](#cacheentryconfirmresp). Any 2xx is success ([`api/cache_test.go` L469-L521](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L469-L521)).
- **Preconditions (client):**
  - The restore downloaded, digest-verified and extracted the archive.
  - `fallback` was false ([`internal/cache/restore_test.go` L392-L409](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L392-L409)).
  - The resolved address is non-empty.
- **Server (inferred):** confirm refreshes the entry's retention ("so the registry can refresh the entry's retention now that the backing blob is actually known to be good", [`api/cache.go` L149-L165](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L149-L165)). When `upload_id` is set, the refresh applies only if the entry has not been re-saved since ([`internal/cache/restore_test.go` L345-L386](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L345-L386)). A comment says the backend's former retention bump on retrieve ("`unless entry_result.fallback_used?`") was removed in favour of confirm ([`internal/cache/restore.go` L483-L486](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L483-L486)). This implies retrieve itself does not refresh retention (Q-013-07).
- **Server (inferred):** the server accepts any `stats` content (field comment). The agent swallows every confirm failure, so a rejection would only skip the retention refresh.
- **Timeouts:** the whole retry loop is bounded by `confirmRestoreTimeout` = 5 s, so an attempt that hangs uses up the budget and no retry follows ([`internal/cache/restore_test.go` L417-L448](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L417-L448)). The request therefore carries `Buildkite-Timeout-Milliseconds` ≤ 5000.
- **Errors:** every failure is logged and swallowed, and the restore still succeeds.
- **Idempotency:** **Server (inferred):** confirm may be repeated (retry after a lost response). Refreshing retention twice is harmless.

### Blob store transfers

These are `external-http` operations, or local process and file operations. They are not part of the registry API, but a backend has to provision for them. **Client:** the agent derives the store from the registry's `store` value and its own `--cache-store-url` ([`internal/cache/store/blob.go` L39-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/blob.go#L39-L71)):

| `store` | URL scheme | Backend (`stats.backend`) | Credentials |
|---------|-----------|---------------------------|-------------|
| `agent_managed` | `s3://bucket[/prefix][?region=&endpoint=&use_path_style=&concurrency=&part_size_mb=]` | `s3`: AWS SDK v2 transfer manager | ambient AWS default chain |
| `agent_managed` | `nsc://<namespace>` | `nsc`: shells out to the `nsc artifact` CLI | ambient `nsc` login |
| `agent_managed` | `file:///abs/path` or `file://~/path` (testing) | `file` | local filesystem |
| `local_file` | must be `file://…` | `file` | local filesystem |

`agent_managed` requires `--cache-store-url` with scheme `s3`, `nsc` or `file` ([`internal/cache/save.go` L423-L444](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L423-L444)). `local_file` passes validation without a URL but then fails to open the store unless the URL is `file://` ([`internal/cache/store/file.go` L69-L114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/file.go#L69-L114)). The object key is always the hex SHA-256 digest, prefixed by the S3 URL path if there is one.

**Server (inferred):** with `agent_managed`, the server never sees the blob bytes and cannot verify that an upload happened before commit. Integrity rests on the agent's digest check at restore. The save path deliberately does not refresh retention on a skipped upload, "so a good blob in use stays alive while a corrupt one ages out" ([`internal/cache/save.go` L276-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/save.go#L276-L284)). Blob lifetime in the store and entry lifetime in the registry are separate clocks, and the agent reconciles them only by expiring an entry whose blob is gone.

**Open:** the `upload_instructions` and `download_instructions` strings, `multipart`, and the "presigned URLs" mentioned in the create comment suggest a server-managed store mode that the baseline client does not implement (Q-013-01, Q-013-02).

#### `cache.blob.upload`

On S3, a managed upload (single PUT, or multipart above the SDK's part size), with default SDK concurrency and part size unless overridden by URL query ([`internal/cache/store/s3.go` L314-L397](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L314-L397)). On nsc, `nsc artifact upload <file> <digest> --expires_in <retention_days rounded up to hours, default 72h> --namespace <ns>` ([`internal/cache/store/nsc.go` L149-L198](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/nsc.go#L149-L198)). On file, an atomic temp-file and rename.

#### `cache.blob.download`

On S3, parallel ranged GETs (default 32 × 32 MiB), retried up to 3 times on 412 PreconditionFailed ([`internal/cache/store/s3.go` L31-L38](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L31-L38), [L158-L186](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L158-L186), [L408-L488](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L408-L488)). `NoSuchKey` maps to blob-not-found. On nsc, `nsc artifact download`, where stderr containing "not found" or "has expired" maps to blob-not-found ([`internal/cache/store/nsc.go` L200-L259](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/nsc.go#L200-L259)).

#### `cache.blob.stat`

Save dedup only. On S3, `HeadObject` ([`internal/cache/store/s3.go` L490-L508](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L490-L508)). On nsc, `nsc artifact describe -o json`, where only status `LIVE` counts ([`internal/cache/store/nsc.go` L261-L295](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/nsc.go#L261-L295)).

#### `cache.blob.refresh`

Restore with an exact hit only, after the digest verifies. On S3, a self-`CopyObject` with `MetadataDirective: REPLACE` and `CopySourceIfUnmodifiedSince: now-12h`. This resets `LastModified` for bucket lifecycle rules and ignores `retention_days` ([`internal/cache/store/s3.go` L399-L406](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L399-L406), [L510-L551](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/s3.go#L510-L551)). On nsc, `nsc artifact extend <digest> --ensure_minimum <retention>` ([`internal/cache/store/nsc.go` L297-L328](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/store/nsc.go#L297-L328)). The file store has no refresh. The refresh is best-effort ([`internal/cache/restore.go` L635-L654](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L635-L654)).

## Wire format

All schemas are defined in [`api/cache.go` L34-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L34-L226). Bodies are encoded with `encoding/json`. Unknown response fields are ignored. A missing response field decodes to its zero value. A value field without `omitempty` is always sent, even when it is zero (`false`, `0`, `""`, or `null` for a nil slice or map).

### Shared types

#### `CacheKeyPart`

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `value` | string | always | The resolved part: a literal, `GOOS`/`GOARCH`, an env value, or a checksum digest ([`internal/cache/configuration/key_part.go` L182-L217](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/configuration/key_part.go#L182-L217)). An env var that is not set resolves to `""`. |
| `mandatory` | bool | always | Must match for a hit. Parts at or before the `fallback_limit` part are true, later parts false. Without `fallback_limit`, all are true. |

`cache_key` is an ordered, non-empty array. Order is significant. The agent does not inspect `mandatory` in a response. It copies the retrieve response's `cache_key` verbatim into the expire and confirm requests ([`internal/cache/restore.go` L440-L445](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L440-L445), [L506-L512](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore.go#L506-L512)). If a retrieve response leaves out `mandatory`, that part is sent back as `"mandatory": false`. If the server compared `mandatory` on expire or confirm, a retrieve response that leaves it out would make those calls miss the entry (Q-013-11).

#### `CacheBlob` and `CacheDigest`

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `digest.algorithm` | string | always | The agent sends `"sha256"`. On restore, any other value skips verification. |
| `digest.value` | string | always | Lowercase hex SHA-256 of the archive file. Also the store object name. |
| `file_size` | int64 | always | Archive size in bytes. |
| `compression` | string | always | The agent always sends `"zip"`. A comment lists `"zstd" \| "zip"`. |

`blobs` always has exactly one element when sent. The array shape is "future-proofing for content-defined chunking" ([`api/cache.go` L48-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L48-L55)).

#### `target_paths`

`target_paths` is an array of path strings exactly as written in the cache configuration (for example `node_modules`, `~/.cache/x`, `./vendor`). It is not resolved to absolute paths. It is a set: entries are unique, and the help text calls it "order-insensitive". It is non-empty and cannot be a whole home, working or root directory ([`internal/cache/configuration/cache.go` L46-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/configuration/cache.go#L46-L69)). **Server (inferred):** an entry's address is the sorted `target_paths` set plus the ordered `cache_key` values, as the upstream test double composes it ([`internal/cache/integration_test.go` L65-L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/integration_test.go#L65-L76)).

#### `CacheStats`

`CacheStats` is sent on commit and confirm, and is informational only. A test comment says "The backend allowlists these exact keys" ([`api/cache_test.go` L523-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L523-L549)).

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `backend` | string | omitted when empty | `s3`, `nsc` or `file` |
| `total_ms` | int64 | always | |
| `archive_ms` | int64 | always | Build time (save) or extract time (restore). |
| `transfer_ms` | int64 | always | 0 when the upload was skipped. |
| `cleanup_ms` | int64 | omitted on save | Present on confirm. |
| `compressed_bytes` | int64 | always | |
| `uncompressed_bytes` | int64 | always | |
| `entry_count` | int64 | always | Files and directories in the archive. |
| `part_count` | int | always | 0 when the upload was skipped. |
| `concurrency` | int | always | 0 when the upload was skipped. |

### Requests

#### `CacheEntryPeekReq`

| JSON | Type | Presence |
|------|------|----------|
| `target_paths` | string[] | always |
| `cache_key` | CacheKeyPart[] | always |

#### `CacheEntryCreateReq`

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `target_paths` | string[] | always | |
| `cache_key` | CacheKeyPart[] | always | |
| `blobs` | CacheBlob[] | always | Exactly one element. |
| `platform` | string | always | `GOOS/GOARCH`, for example `linux/amd64`. Semantics are open (Q-013-04). |

```json
{
  "target_paths": ["node_modules"],
  "cache_key": [
    {"value": "node", "mandatory": true},
    {"value": "linux", "mandatory": true},
    {"value": "amd64", "mandatory": true},
    {"value": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", "mandatory": false}
  ],
  "blobs": [
    {"digest": {"algorithm": "sha256", "value": "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae"}, "file_size": 48213377, "compression": "zip"}
  ],
  "platform": "linux/amd64"
}
```

#### `CacheEntryCommitReq`

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `upload_id` | string | always | From create. |
| `e_tags` | string[] | omitted when empty | Never populated by the baseline agent. |
| `stats` | CacheStats | omitted when nil | Always set by save. |

```json
{"upload_id":"upload-123","stats":{"backend":"s3","total_ms":1,"archive_ms":2,"transfer_ms":3,"compressed_bytes":4,"uncompressed_bytes":5,"entry_count":6,"part_count":8,"concurrency":9}}
```

#### `CacheEntryRetrieveReq`

| JSON | Type | Presence |
|------|------|----------|
| `target_paths` | string[] | always |
| `cache_key` | CacheKeyPart[] | always |

#### `CacheEntryExpireReq`

| JSON | Type | Presence | Notes |
|------|------|----------|-------|
| `target_paths` | string[] | always | Echoed from retrieve. |
| `cache_key` | CacheKeyPart[] | always | Echoed from retrieve: the resolved entry's key. |
| `scopes` | object<string,string> | omitted when nil or empty | Echoed verbatim. |
| `upload_id` | string | omitted when empty | Echoed. Acts as a concurrency guard. |

#### `CacheEntryConfirmReq`

`CacheEntryConfirmReq` has the same fields as `CacheEntryExpireReq`, plus `stats` (CacheStats, omitted when nil, always set by restore and including `cleanup_ms`).

### Responses

#### `CacheRegistryResp`

| JSON | Type | Read by agent | Notes |
|------|------|---------------|-------|
| `uuid` | string | no | |
| `name` | string | no | |
| `store` | string | yes | `agent_managed` or `local_file`. |

#### `CacheEntryPeekResp`

| JSON | Type | Read by agent |
|------|------|---------------|
| `target_paths`, `cache_key`, `blobs`, `store` | — | no |
| `message` | string | yes, on 404 only |

#### `CacheEntryCreateResp`

| JSON | Type | Read by agent | Notes |
|------|------|---------------|-------|
| `upload_id` | string | yes | Required for commit. |
| `retention_days` | int64 | yes | Blob retention passed to the store upload. 0 means the store default. |
| `multipart` | bool | no | Q-013-01 |
| `upload_instructions` | string[] | no | Q-013-01. The test fixture uses the placeholder `"curl -X PUT..."` ([`api/cache_test.go` L166-L171](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache_test.go#L166-L171)). |
| `message` | string | no | |

#### `CacheEntryRetrieveResp`

| JSON | Type | Presence | Read by agent | Notes |
|------|------|----------|---------------|-------|
| `target_paths` | string[] | expected on 200 | yes | Echoed on expire and confirm. |
| `cache_key` | CacheKeyPart[] | expected on 200 | yes | The resolved entry's key. Displayed with parts joined by `-`, and echoed verbatim on expire and confirm. A missing `mandatory` is echoed as `false` (Q-013-11). |
| `blobs` | CacheBlob[] | ≥ 1 on 200 | yes | `[0]` is used. |
| `expires_at` | RFC 3339 time | optional | recorded only | Must parse if present. |
| `retention_days` | int64 | optional | yes | Drives the store's retention refresh. |
| `store` | string | on 200 | yes | Selects the blob store. |
| `fallback` | bool | on 200 | yes | `true` means the match came from fallback. It suppresses the blob refresh and confirm, and the hit is reported as a fallback. |
| `multipart` | bool | — | no | Q-013-01 |
| `download_instructions` | string[] | — | no | Q-013-01 |
| `message` | string | on 404 | yes | Miss classification. |
| `scopes` | object<string,string> | `null` or absent when unscoped | yes | Keys seen: `pipeline`, `branch`, `build`. Echoed verbatim. |
| `upload_id` | string | omitted for legacy entries | yes | Echoed as a concurrency guard. |
| `restore_diagnostics` | object | optional, on 200 and 404 | yes (display) | See below. |

`restore_diagnostics` ([`api/cache.go` L107-L122](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L107-L122); rendering in [`internal/cache/restore_log.go` L11-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_log.go#L11-L71)):

| JSON | Type | Notes |
|------|------|-------|
| `cache_key` | string[] | The requested key values. Shown when `attempts` is empty. |
| `scope_candidates` | object[] | Each candidate is listed as "not searched" when `attempts` is empty. |
| `attempts[].cache_key` | string[] | The key values tried. |
| `attempts[].scopes` | object | The scope tried. Empty means "any scope". |
| `attempts[].outcome` | string | `miss`, `hit`, `denied` or `incomplete` have special rendering. Any other string is shown verbatim. |
| `attempts[].rule` | string | Omitted when empty. On `denied`, an absent rule means default deny. |
| `budget_exhausted` | bool | |
| `search_incomplete` | bool | Turns a miss into "search incomplete". |

The agent escapes all diagnostic strings before logging them, so a server cannot inject log group markers through them ([`internal/cache/restore_log.go` L86-L89](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_log.go#L86-L89)). When diagnostics are absent, the agent reports "search diagnostics unavailable", which supports older registries.

A fallback hit:

```json
{
  "target_paths": ["cache"],
  "cache_key": [{"value": "npm"}, {"value": "v1"}, {"value": "older"}],
  "blobs": [{"digest": {"algorithm": "sha256", "value": "2c26b4…e7ae"}, "file_size": 1024, "compression": "zip"}],
  "store": "agent_managed",
  "fallback": true,
  "scopes": {"pipeline": "ci", "branch": "main"},
  "upload_id": "upload-1",
  "retention_days": 7,
  "expires_at": "2026-12-09T00:00:00Z",
  "restore_diagnostics": {
    "cache_key": ["npm", "v1", "current"],
    "scope_candidates": [{"pipeline": "ci"}],
    "attempts": [
      {"cache_key": ["npm", "v1", "current"], "scopes": {"pipeline": "ci"}, "outcome": "miss"},
      {"cache_key": ["npm", "v1"], "scopes": {"pipeline": "ci"}, "outcome": "hit"}
    ],
    "budget_exhausted": false,
    "search_incomplete": false
  }
}
```

A miss, including a policy denial:

```json
{
  "message": "Cache entry not found",
  "restore_diagnostics": {
    "cache_key": ["npm", "v1", "current"],
    "scope_candidates": [{"pipeline": "ci"}],
    "attempts": [{"cache_key": ["npm", "v1", "current"], "scopes": {"pipeline": "ci"}, "outcome": "denied", "rule": "forks-read-only"}],
    "budget_exhausted": false,
    "search_incomplete": false
  }
}
```

#### `CacheEntryExpireResp`

| JSON | Type | Notes |
|------|------|-------|
| `message` | string | Ignored. |
| `existed` | bool | `true` only when an entry was actually deleted. An absent value reads as `false`. |

#### `CacheEntryCommitResp`

Contains `message` (string) only, which is ignored. `{}` is accepted.

#### `CacheEntryConfirmResp`

Contains `message` (string) only, which is ignored. `{}` is accepted.

## Configuration and gates

**Client:** there is no experiment, feature flag or agent-level setting. The `cache` command group is always registered ([`clicommand/commands.go` L56-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L56-L65)). The protocol is shaped by the following flags, all from [`clicommand/cache_shared.go` L23-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_shared.go#L23-L62) unless noted:

| Flag | Environment | Default | Protocol effect |
|------|-------------|---------|-----------------|
| `--registry` | `BUILDKITE_AGENT_CACHE_REGISTRY` | `~` | `{registry}` path segment. Empty is also mapped to `~` ([`internal/cache/client.go` L93-L98](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/client.go#L93-L98)). |
| `--cache-store-url` | `BUILDKITE_AGENT_CACHE_STORE_URL` | — | Selects and configures the blob store. Required for `agent_managed`. |
| `--name` (repeatable) | `BUILDKITE_CACHE_NAMES` | all caches | Which caches are processed. Exactly one for `exec`. |
| `--cache-config-file` | `BUILDKITE_CACHE_CONFIG_FILE` | `.buildkite/cache.yml` or `.yaml` | Source of `cache_key` and `target_paths`. |
| `--concurrency` | `BUILDKITE_CACHE_CONCURRENCY` | 2 | Parallel cache flows. |
| `--cache-fail-on-error` | `BUILDKITE_AGENT_CACHE_FAIL_ON_ERROR` | false | Failures become a non-zero exit and cancel sibling flows. |
| `--force` (save only) | — | false | Skips peek and the store dedup `Stat`, and always uploads ([`clicommand/cache_save.go` L82-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L82-L87)). |
| `--download-timeout` (restore only) | `BUILDKITE_CACHE_RESTORE_DOWNLOAD_TIMEOUT` | 0 (off) | Shared download-active budget. Applies to blob downloads only, never to registry calls ([`internal/cache/download_budget.go` L10-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/download_budget.go#L10-L45); [`internal/cache/restore_test.go` L812-L907](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/cache/restore_test.go#L812-L907)). |
| `--agent-access-token` | `BUILDKITE_AGENT_ACCESS_TOKEN` | — | `Authorization: Token …` |
| `--endpoint` | `BUILDKITE_AGENT_ENDPOINT` | `https://agent-edge.buildkite.com/v3` | Base URL. |
| `--no-http2`, `--debug-http`, `--trace-http` | | | Transport only. See [BK-AGENT-001](001-transport-and-conventions.md). |

`cache_key` parts may read the job environment (`{ env: VAR }`; `{ agent: branch | pipeline | step }` reads `BUILDKITE_BRANCH`, `BUILDKITE_PIPELINE_SLUG`, `BUILDKITE_STEP_KEY` or `BUILDKITE_STEP_ID`). The values the server places in the job environment ([BK-AGENT-006](006-job-acquisition.md)) therefore flow into cache addresses. **Open:** nothing in the agent sets `BUILDKITE_AGENT_CACHE_REGISTRY` or `BUILDKITE_AGENT_CACHE_STORE_URL`. Whether the server supplies them in the job environment, or only agent hooks and operators do, is unknown (Q-013-09).

**Client:** failures of `cache save` and `cache restore` are also reported through the job's captured-error mechanism, with codes `buildkite.cache_save_failed` and `buildkite.cache_restore_failed` ([`clicommand/cache_save.go` L123-L128](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_save.go#L123-L128); [`clicommand/cache_restore.go` L162-L167](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L162-L167)). That transport belongs to [BK-AGENT-007](007-job-execution-lifecycle.md).

## Open questions

- **Q-013-01:** What are `upload_instructions` and `download_instructions` (`[]string`), and `multipart`, on create and retrieve? The baseline agent decodes but never reads them. The only hints are a test placeholder (`"curl -X PUT..."`) and a comment about "presigned URLs [that] self-expire". They probably serve a server-managed store mode (one string per part?) that a later agent will implement. Contrast the artifact upload instructions in [BK-AGENT-009](009-artifacts.md).
- **Q-013-02:** When does the server require `e_tags` on commit? The schema says "required for non-local store adapters and ignored for local ones". The agent never sends it, and a comment defers it to "backend-managed multipart uploads, which land in a later milestone". Which `store` values require it, and what status does a commit without it receive?
- **Q-013-03:** How is `~` resolved (cluster default registry from the job token?), and what does the server return for a missing registry on `GET /cache_registries/{r}`, create, commit, expire and confirm? Only peek and retrieve classify `Cache registry not found`.
- **Q-013-04:** What does the server do with `platform`, which is sent on create only? Retrieve and peek do not send it, so it cannot be part of the lookup address unless the server derives it some other way.
- **Q-013-05:** How are scopes (`pipeline`, `branch`, `build`) derived for save and for the restore search, and how are policy rules (`denied`, `rule`) evaluated? A forced save "does not bypass registry access policies". Which status does a denied create return in general (403 is observed in one test)?
- **Q-013-06:** What are the fallback search order, the search budget behind `budget_exhausted` / `search_incomplete`, and the meaning of the `incomplete` outcome?
- **Q-013-07:** Does retrieve itself touch retention or `expires_at`, or only confirm? Source comments say the old retrieve-time bump guard was "now-removed".
- **Q-013-08:** Does peek match exactly, or honour `mandatory` like retrieve? The agent skips the save on any 200.
- **Q-013-09:** Are the `BUILDKITE_AGENT_CACHE_REGISTRY` and `BUILDKITE_AGENT_CACHE_STORE_URL` environment variables ever supplied by the server in the job environment, or only by agent hooks and operators? Nothing in the agent sets them.
- **Q-013-10:** Is commit of an already-committed `upload_id` idempotent (200)? What happens to an uncommitted entry, and to an earlier `upload_id` when create is retried?
- **Q-013-11:** Do expire and confirm compare the `mandatory` flags of the echoed `cache_key`, or only the `value` sequence? The agent echoes whatever retrieve returned, so a retrieve response that leaves out `mandatory` produces all-`false` flags on expire and confirm.
