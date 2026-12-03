---
id: BK-AGENT-011
title: Build Meta-data, Annotations, Steps and Build Control
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/meta_data.go
    - api/annotations.go
    - api/steps.go
    - api/builds.go
    - api/client.go
    - api/client_internal_test.go
    - api/retryable.go
    - api/uuid.go
    - clicommand/meta_data_set.go
    - clicommand/meta_data_set_test.go
    - clicommand/meta_data_set_batch.go
    - clicommand/meta_data_set_batch_test.go
    - clicommand/meta_data_get.go
    - clicommand/meta_data_get_test.go
    - clicommand/meta_data_exists.go
    - clicommand/meta_data_keys.go
    - clicommand/annotate.go
    - clicommand/annotate_test.go
    - clicommand/annotation_remove.go
    - clicommand/step_get.go
    - clicommand/step_update.go
    - clicommand/step_cancel.go
    - clicommand/step_cancel_test.go
    - clicommand/build_cancel.go
    - clicommand/build_cancel_test.go
    - clicommand/cancel_signal.go
    - clicommand/commands.go
    - clicommand/errors.go
    - clicommand/global.go
    - agent/job_runner.go
    - internal/job/checkout.go
    - internal/job/checkout_metadata.go
    - internal/job/integration/executor_tester.go
    - internal/shell/logger.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-014
status: reviewed
---

# BK-AGENT-011: Build Meta-data, Annotations, Steps and Build Control

## Summary

This specification covers the endpoints a running job uses to read and change the build it belongs to: the build meta-data key/value store, build and job annotations, step attributes, step cancellation, and build cancellation. Every operation here is initiated by a `buildkite-agent` CLI subcommand that a job's command, hook or plugin runs inside the job environment; the long-running agent process never calls them itself. Each subcommand is a separate, short-lived process that builds its own API client, makes one logical request (with retries), prints a result and exits.

The operations are optional from the protocol's point of view: a job that never runs these subcommands never reaches them. There is one exception that every job with a checkout reaches. **Client:** during checkout, the job executor itself runs `buildkite-agent meta-data exists buildkite:git:commit` and, if that does not exit 0, pipes `git log -1` output into `buildkite-agent meta-data set buildkite:git:commit`, unless checkout is skipped or the environment has `BUILDKITE_COMMIT_RESOLVED=true` ([`internal/job/checkout_metadata.go` L11-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L11-L71)). A failure there does not fail the job: it is reported as the optional warning `git-commit-resolution-failed`, which `--disable-warnings-for git-commit-resolution-failed` downgrades to a plain log line ([`internal/shell/logger.go` L104-L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/shell/logger.go#L104-L110), [`internal/job/checkout.go` L98-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout.go#L98-L100)). Any job with a checkout therefore exercises [`metadata.exists`](#metadataexists) and usually [`metadata.set`](#metadataset). No Go code in the agent sets `BUILDKITE_COMMIT_RESOLVED`; it is only read ([`internal/job/checkout_metadata.go` L25-L30](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L25-L30)), so it must arrive in the server-supplied job environment or from the user. Its origin, and what the server guarantees about `buildkite:git:commit` when it is `true`, are [Q-011-14](#open-questions).

| Operation | Method and path | CLI subcommand |
|-----------|-----------------|----------------|
| [`metadata.set`](#metadataset) | `POST /jobs/{job_id}/data/set` | `meta-data set` |
| [`metadata.set_batch`](#metadataset_batch) | `POST /jobs/{job_id}/data/set-batch` | `meta-data set-batch` |
| [`metadata.get`](#metadataget) | `POST /{jobs\|builds}/{id}/data/get` | `meta-data get` |
| [`metadata.exists`](#metadataexists) | `POST /{jobs\|builds}/{id}/data/exists` | `meta-data exists` |
| [`metadata.keys`](#metadatakeys) | `POST /{jobs\|builds}/{id}/data/keys` | `meta-data keys` |
| [`annotations.create`](#annotationscreate) | `POST /jobs/{job_id}/annotations` | `annotate` |
| [`annotations.remove`](#annotationsremove) | `DELETE /jobs/{job_id}/annotations/{context}?scope={scope}` | `annotation remove` |
| [`step.export`](#stepexport) | `POST /steps/{step_id_or_key}/export` | `step get` |
| [`step.update`](#stepupdate) | `PUT /steps/{step_id_or_key}` | `step update` |
| [`step.cancel`](#stepcancel) | `POST /steps/{step_id_or_key}/cancel` | `step cancel` |
| [`build.cancel`](#buildcancel) | `POST /builds/{build_id}/cancel` | `build cancel` |

The subcommands are registered under the `annotation`, `build`, `meta-data` and `step` command groups and the top-level `annotate` command ([`clicommand/commands.go` L18-L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L18-L44), [L99-L108](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L99-L108), [L137-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L137-L145)).

### Credential and endpoint

**Client:** every subcommand here reads its token from `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN` and its base URL from `--endpoint` / `BUILDKITE_AGENT_ENDPOINT`, both required ([`clicommand/global.go` L34-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L53), [L409-L415](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L409-L415), [L599-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L631)). The job runner places its own client's token in the job environment under that name ([`agent/job_runner.go` L636-L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L640), [L1056-L1060](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1056-L1060)), and that client uses the job token from the accepted job when the server supplied one, otherwise the agent access token ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)). In normal operation the credential is therefore the **job token**; its issuance, format and lifetime belong to [BK-AGENT-002](002-authentication-and-credentials.md). Server-specified request headers are also exported to the job environment so that these subprocesses repeat them; header construction, URL joining and error bodies belong to [BK-AGENT-001](001-transport-and-conventions.md).

**Server (required):** the server MUST accept the job token on every operation in this document. Which builds, jobs and steps a given job token may reach is not established by the client; see [Q-011-04](#open-questions).

### Shared client mechanics

These apply to every operation below and are not repeated per operation.

- **Client:** path parameters are escaped with `railsPathEscape`, which is `url.PathEscape` followed by replacing `.` with `%2E` ([`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554); [`api/client_internal_test.go` L5-L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_internal_test.go#L5-L11) shows `path.segment/containing#various?characters%lol` → `path%2Esegment%2Fcontaining%23various%3Fcharacters%25lol`). Every path segment is escaped this way, including `.` and `/`. **Server (required):** the server MUST percent-decode path segments, including `%2E` and `%2F`, before matching job IDs, build IDs, annotation contexts and step keys, so that it matches the value the client was given.
- **Client:** when a request has a body, it is JSON with `Content-Type: application/json`; when it has none (`metadata.keys`, `annotations.remove`, `build.cancel`), the body is empty and no `Content-Type` is sent ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)).
- **Client:** any 2xx status is success. For operations whose client passes no response destination (`metadata.set`, `metadata.set_batch`, `annotations.create`, `annotations.remove`, `step.update`) the response body is never read as JSON, so any body, including an empty `204`, is accepted ([`api/client.go` L348-L387](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L387)). [`clicommand/annotate_test.go` L18-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate_test.go#L18-L27) returns syntactically invalid JSON on success and the command still succeeds; [`clicommand/meta_data_set_batch_test.go` L97-L133](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch_test.go#L97-L133) returns `204`.
- **Client:** for operations that decode a response (`metadata.get`, `metadata.exists`, `metadata.keys`, `step.export`, `step.cancel`, `build.cancel`), a 2xx body that fails to decode as JSON, including an empty body, becomes an `UndecodableResponseError`, which the retry predicate treats as retryable ([`api/client.go` L377-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L377-L382), [`api/retryable.go` L41-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L41-L57)). **Server (required):** these six operations MUST return, on success, a body that decodes as a JSON value of the right shape for the operation; a `204` or empty `200` makes the client retry until it exhausts its attempts and then fail. A JSON `null` also decodes without error and leaves the zero value (empty string, `false`, or no keys), so it is accepted but carries no information ([`api/client.go` L380-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L380-L382)).
- **Client:** unless an operation says otherwise, each retry callback calls `api.BreakOnNonRetryable`, which stops retrying on any HTTP status other than 429 and 5xx, and on network errors not in its retryable list; it retries 429, 5xx, undecodable responses and retryable network errors ([`api/retryable.go` L28-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L28-L39), [L87-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L87-L120)). None of these callers honours `Retry-After`. The cross-cutting classification belongs to [BK-AGENT-014](014-error-handling-and-reliability.md).
- **Client:** retries use `roko` v1.4.0. `WithMaxAttempts(n)` counts total attempts, not retries. The interval is computed before each attempt and slept after a failed one ([`retrier.go` L277-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L300)). Jitter is added only when `WithJitter()` is given, as a uniform value in [0 s, 1 s) ([`retrier.go` L122-L127](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L122-L127), [L198-L205](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L198-L205)). `DoFunc`/`DoFunc2` return the values of the last attempt, which is how `meta-data get` sees the final HTTP status ([`retrier.go` L302-L329](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L302-L329)).
- **Client:** a failed subcommand prints `buildkite-agent: fatal: <error>` to stderr and exits 1, unless it returns a `SilentExitError` with its own code ([`clicommand/errors.go` L75-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/errors.go#L75-L91)).

The retry policies differ per caller:

| Operation | Attempts | Interval between attempts | Worst-case total wait | Stop condition |
|-----------|----------|---------------------------|-----------------------|----------------|
| `metadata.set` | 10 | `ExponentialSubsecond(2s)`: about 2, 3.2, 5.2, 8.3, 13.4, 21.5, 34.6, 55.6, 89.4 s | about 233 s | `BreakOnNonRetryable` |
| `metadata.set_batch` | 10 | as `metadata.set` | about 233 s | **401 or 404 only** |
| `metadata.get` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `metadata.exists` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `metadata.keys` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `annotations.create` | 5 | 1 s + jitter [0, 1) s | under 8 s | `BreakOnNonRetryable` |
| `annotations.remove` | 5 | 1 s + jitter [0, 1) s | under 8 s | `BreakOnNonRetryable` |
| `step.export` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `step.update` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `step.cancel` | 10 | constant 5 s | 45 s | `BreakOnNonRetryable` |
| `build.cancel` | 5 | 1 s + jitter [0, 1) s | under 8 s | `BreakOnNonRetryable` |

The `ExponentialSubsecond` intervals follow `2000 ** (n/16 + 1)` ms for the _n_-th failed attempt, counting from 0 ([`retrier.go` L69-L93](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L69-L93)); the caller's own comment lists the same sequence ([`clicommand/meta_data_set.go` L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L109)).

## Interaction sequences

### Meta-data handshake between two jobs

A common use is to pass a value from an earlier job to a later job in the same build. The later job is typically ordered after the first with a `wait` or `depends_on`, which the server enforces when it dispatches jobs; the meta-data API itself offers no blocking read.

```mermaid
sequenceDiagram
    autonumber
    participant A as Job A (buildkite-agent meta-data set)
    participant S as Agent API
    participant B as Job B (buildkite-agent meta-data get)

    A->>A: validate key and value non-blank, redact secrets
    A->>S: POST /jobs/{job_a}/data/set {"key":"release","value":"v1.2.3"}
    alt 2xx
        S-->>A: 2xx (body ignored), exit 0
    else 429 or 5xx or retryable network error
        S-->>A: 503
        A->>S: retry (up to 10 attempts, exponential 2 s .. 89 s), then fatal exit 1 if still failing
    else other 4xx (e.g. 404 unknown job, 422)
        S-->>A: 422
        A->>A: fatal "failed to set meta-data", exit 1, no retry
    end
    Note over S: value stored on Job A's build (inferred)
    Note over S,B: server dispatches Job B after Job A (wait / depends_on)
    B->>S: POST /jobs/{job_b}/data/get {"key":"release"}
    alt key present
        S-->>B: 200 {"key":"release","value":"v1.2.3"}
        B->>B: print "v1.2.3\n", exit 0
    else key absent
        S-->>B: 404
        alt --default given
            B->>B: print default + "\n", exit 0
        else no --default
            B->>B: fatal "failed to get meta-data", exit 1
        end
    else 429 or 5xx
        S-->>B: 503
        B->>S: retry (up to 10 attempts, every 5 s)
    end
```

### Checkout commit hand-off

```mermaid
sequenceDiagram
    autonumber
    participant E as Job executor (checkout phase)
    participant S as Agent API

    alt BUILDKITE_COMMIT_RESOLVED=true or checkout skipped
        E->>E: skip
    else
        E->>S: POST /jobs/{job}/data/exists {"key":"buildkite:git:commit"}
        alt 200 {"exists":true}
            E->>E: skip (already sent by an earlier job)
        else 200 {"exists":false} or any error
            E->>E: git log -1 --format=...
            E->>S: POST /jobs/{job}/data/set {"key":"buildkite:git:commit","value":"commit <sha>\nabbrev-commit ...\nAuthor: ...\n\n    <message>"}
            S-->>E: 2xx
        end
    end
```

Any failure of the `exists` subprocess, not only `{"exists":false}`, leads to a `set` ([`internal/job/checkout_metadata.go` L32-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L32-L37)).

### Step update

```mermaid
sequenceDiagram
    autonumber
    participant J as Job (buildkite-agent step update)
    participant S as Agent API

    J->>J: read value (arg or STDIN), redact secrets
    J->>J: idempotency_uuid := new UUID (once, outside the retry loop)
    J->>S: PUT /steps/{step_id_or_key} {"idempotency_uuid":"u1","build_id":"b1","attribute":"label","value":"New"}
    alt 2xx
        S-->>J: 2xx (body ignored), exit 0
    else 429 / 5xx / lost response
        S-->>J: 502
        J->>S: PUT /steps/{step_id_or_key} same body, same idempotency_uuid "u1" (every 5 s, up to 10 attempts)
        Note over S: server deduplicates on idempotency_uuid (inferred)
        S-->>J: 2xx
    else other 4xx
        S-->>J: 422
        J->>J: fatal "failed to change step", exit 1
    end
```

### Step cancel and build cancel

```mermaid
sequenceDiagram
    autonumber
    participant J as Job (buildkite-agent step cancel / build cancel)
    participant S as Agent API
    participant O as Other agents running the step's jobs

    J->>S: POST /steps/{step_id_or_key}/cancel {"build_id":"b1","force":true,"force_grace_period":15}
    alt 2xx
        S-->>J: 200 {"uuid":"<step uuid>"}
        J->>J: log "Successfully cancelled step: <uuid>"
        S-)O: cancellation delivered through job cancel polling / ping (BK-AGENT-007)
        Note over S: if force, unfinished jobs move to canceled after force_grace_period seconds (inferred)
    else 429 / 5xx
        J->>S: retry every 5 s, up to 10 attempts
    else other 4xx
        J->>J: fatal "failed to cancel step", exit 1
    end

    J->>S: POST /builds/{build_id}/cancel (no body)
    alt 2xx
        S-->>J: 200 {"uuid":"<build uuid>"}
        Note over S,J: the calling job is itself part of the build and will be told to cancel (inferred)
    else 429 / 5xx
        J->>S: retry 1-2 s apart, up to 5 attempts
    end
```

How a cancelled job learns of its cancellation is owned by [BK-AGENT-007](007-job-execution-lifecycle.md).

## Operations

### metadata.set

- **Method and path:** `POST /jobs/{job_id}/data/set` ([`api/meta_data.go` L26-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L26-L36)).
- **Credential:** job token (see [Credential and endpoint](#credential-and-endpoint)).
- **ID source:** **Client:** `{job_id}` is `--job`, defaulting to `BUILDKITE_JOB_ID`, and is required ([`clicommand/meta_data_set.go` L40-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L40-L61)). A job can therefore write to the build of any job ID it names; whether the server allows a job token to name another job is [Q-011-04](#open-questions).
- **Request body:** a [`MetaData`](#metadata-object) object `{"key": ..., "value": ...}`.
- **Client-side validation:**
  - **Client:** the value comes from the second positional argument; if fewer than two positional arguments are given, the entire STDIN is read as the value, byte for byte, including trailing newlines ([L69-L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L69-L78)).
  - **Client:** a key or value that is empty or whitespace-only is rejected before any request is made ([L80-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L80-L86); [`clicommand/meta_data_set_test.go` L64-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_test.go#L64-L86)). Because of this, the `omitempty` tags on `key` and `value` never drop a field on this path: the CLI never sends a `set` without both. The value is otherwise sent untrimmed ([`clicommand/meta_data_set_test.go` L13-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_test.go#L13-L62)).
  - **Client:** occurrences of secret values from environment variables matching `--redacted-vars` (default patterns such as `*_PASSWORD`, `*_SECRET`, `*_TOKEN`) are replaced before sending, with a warning ([L88-L96](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L88-L96); [`clicommand/global.go` L147-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L147-L156)). The server sees only the redacted value.
  - **Client:** there is no client-side limit on key format or value size.
- **Response:** **Client:** any 2xx; body ignored.
- **Retry:** 10 attempts, exponential, `BreakOnNonRetryable` ([L107-L124](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L107-L124)). Any non-429 4xx, including 404 for an unknown job, fails immediately with `failed to set meta-data`.
- **Server semantics:**
  - **Server (inferred):** meta-data is stored per build: the job ID selects the build it belongs to. This rests on the flag help "Which job's build should the meta-data be set on" and on reads from other jobs in the same build ([upstream docs](https://buildkite.com/docs/pipelines/configure/build-meta-data)).
  - **Server (inferred):** setting an existing key replaces its value (last writer wins). No version, precondition or compare-and-set field exists in the request, and the checkout hand-off relies on a read-then-write race being harmless.
  - **Server (inferred):** upstream documentation limits each value to 100 kilobytes and reserves keys starting with `buildkite:` for values that Buildkite provides ([upstream docs](https://buildkite.com/docs/pipelines/configure/build-meta-data)). The job executor nevertheless writes `buildkite:git:commit` ([`internal/job/checkout_metadata.go` L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L11)). A rejected write only produces a warning, so the job is not affected, but its comment says this key is how commit information (commit, author, subject, body) reaches Buildkite for display ([L13-L17](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L13-L17)). **Server (required):** for that commit information to arrive, the server MUST accept this write. The exact limits and reserved-key rules are [Q-011-01](#open-questions).
- **Idempotency:** **Client:** a retry resends the same key and value with no request identifier. Re-applying an identical value is harmless, but a retry that lands after another job's write to the same key overwrites it.
- **Call sites:** `meta-data set` ([L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set.go#L113)); the checkout executor through a `meta-data set` subprocess ([`internal/job/checkout_metadata.go` L64-L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L64-L68)).

### metadata.set_batch

- **Method and path:** `POST /jobs/{job_id}/data/set-batch` ([`api/meta_data.go` L38-L49](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L38-L49)).
- **Credential and ID source:** as [`metadata.set`](#metadataset); `--job` defaults to `BUILDKITE_JOB_ID` and is required ([`clicommand/meta_data_set_batch.go` L36-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L36-L56)).
- **Request body:** a [`MetaDataBatch`](#metadatabatch-object), `{"items": [{"key": ..., "value": ...}, ...]}`. `items` has no `omitempty`.
- **Client-side validation:**
  - **Client:** at least one positional argument is required. Each argument is split at the first `=`, so values may contain `=`; an argument without `=`, or with an empty or whitespace-only key or value, aborts the whole command before any request ([L61-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L61-L69), [L105-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L105-L121); [`clicommand/meta_data_set_batch_test.go` L19-L92](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch_test.go#L19-L92)). Items are sent in argument order. Duplicate keys are not detected.
  - **Client:** each value is redacted as for `metadata.set` ([L71-L81](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L71-L81)). There is no client-side limit on item count or size; values cannot come from STDIN.
- **Response:** **Client:** any 2xx; body ignored. The test server returns `204 No Content`.
- **Retry:** **Client:** 10 attempts with the same exponential intervals as `metadata.set`, but this caller does **not** use `BreakOnNonRetryable`. It breaks only on `401` and `404`; every other failure, including `400`, `403`, `422`, other 4xx and non-retryable network errors, is retried until attempts run out ([L123-L146](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L123-L146); [`clicommand/meta_data_set_batch_test.go` L164-L216](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch_test.go#L164-L216)). A server that rejects a batch with a validation error should expect the same request about ten times over roughly four minutes.
- **No fallback:** **Client:** a `404` fails the command at once with `failed to set meta-data batch`; the client does not fall back to per-key `metadata.set`. A server that answers `404` here makes `meta-data set-batch` fail with no fallback.
- **Server semantics:**
  - **Server (inferred):** the client's doc comment states "The operation is transactional: all items succeed or none do" ([`api/meta_data.go` L38-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L38-L39)). Nothing in the client depends on atomicity, but the client documents the batch as transactional, so users of the command may rely on all-or-nothing application.
  - **Server (inferred):** per-item storage semantics match `metadata.set`. Ordering within a batch with duplicate keys, and the maximum batch size, are [Q-011-02](#open-questions).
- **Idempotency:** as `metadata.set`: a retried batch rewrites the same values.
- **Call site:** `meta-data set-batch` only ([L132](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_set_batch.go#L132)).

### metadata.get

- **Method and path:** `POST /jobs/{job_id}/data/get` or `POST /builds/{build_id}/data/get` ([`api/meta_data.go` L51-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L51-L71)). It is a `POST` with a body, not a `GET`.
- **Scope and ID selection:** **Client:** the scope is `build` with `{id}` = `--build` if `--build` (or `BUILDKITE_METADATA_BUILD_ID`) is non-empty, otherwise `job` with `{id}` = `--job` (or `BUILDKITE_JOB_ID`) ([`clicommand/meta_data_get.go` L41-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L41-L59), [L71-L77](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L71-L77)). Neither flag is required, so with both unset the client requests `POST /jobs//data/get` ([`api/client.go` L547-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L547-L549)). The agent never sets `BUILDKITE_METADATA_BUILD_ID` itself; where it comes from is [Q-011-05](#open-questions).
- **Request body:** `{"key": "<key>"}` (`value` omitted because empty). The key is required but is not checked for whitespace.
- **Response (200):** a [`MetaData`](#metadata-object) object. **Client:** the response is decoded into the same struct that carried the request key, and only `value` is used; the CLI prints it followed by a newline ([L114-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L114-L115)). A 200 without `value` prints an empty line. **Server (required):** the server MUST return the stored value in `value` on 200.
- **Missing key:** **Server (required):** for `--default` to take effect, a missing key MUST be reported as `404`, the only status that triggers it. **Client:** `404` is non-retryable, so it ends the loop after one attempt. Then:
  - If `--default` was given on the command line, even as an empty string (checked with `IsSet`, not by value), the CLI prints the default plus a newline and exits 0. It logs `No meta-data value exists with key …, returning the supplied default …` at debug level only, so stderr stays empty by default ([L94-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L94-L109); [`clicommand/meta_data_get_test.go` L11-L51](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get_test.go#L11-L51) asserts stdout `fallback\n` and an empty stderr). `--default` has no environment-variable source.
  - Otherwise it fails with `failed to get meta-data: …` and exits 1 ([L111](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L111)).
  - **Client:** the default applies to _any_ 404, not only a missing key. An unknown job or build ID, or the empty-ID path above, also returns the default if the server answers 404. See [Q-011-03](#open-questions).
- **Other statuses:** **Client:** 429, 5xx and undecodable responses are retried every 5 s for up to 10 attempts; if the last attempt is still a 5xx, the default is _not_ used and the command fails ([L79-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L79-L93)). Other 4xx fail at once.
- **Server semantics:** **Server (inferred):** with job scope, the key is looked up in the job's build; with build scope, in the named build. Special keys such as `buildkite:webhook` are generated on request by the server ([upstream docs](https://buildkite.com/docs/pipelines/configure/build-meta-data#special-meta-data)).
- **Preconditions and ordering:** **Server (inferred):** a read sees a value only once the writing job's `metadata.set` has returned; the client has no wait or polling for a key to appear, so ordering between jobs comes from build step dependencies, not from this API.
- **Call site:** `meta-data get` only ([L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_get.go#L84)).

### metadata.exists

- **Method and path:** `POST /jobs/{job_id}/data/exists` or `POST /builds/{build_id}/data/exists` ([`api/meta_data.go` L73-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L73-L94)).
- **Scope and ID selection:** identical to [`metadata.get`](#metadataget), including the optional `--build` / `BUILDKITE_METADATA_BUILD_ID` override and the unvalidated empty ID ([`clicommand/meta_data_exists.go` L41-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L41-L71)).
- **Request body:** `{"key": "<key>"}`.
- **Response (200):** a [`MetaDataExists`](#metadataexists-object) object, `{"exists": true|false}`. A missing `exists` field decodes as `false`.
- **Exit codes:** **Client:** `exists: true` exits 0; `exists: false` exits 100 silently; any error, including a `404`, prints a fatal message and exits 1 ([L88-L96](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L88-L96); help text [L15-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L15-L26)).
- **Missing key:** **Server (inferred):** an absent key is answered with `200 {"exists": false}` rather than `404`. The basis is the CLI help, which promises exit status 100 for a missing key ([L15-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L15-L26)); only `exists: false` produces that code, while a `404` produces exit 1. The checkout hand-off treats both outcomes as "not present", so it is not affected either way.
- **Retry:** 10 attempts, constant 5 s, `BreakOnNonRetryable` ([L73-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L73-L87)).
- **Preconditions and ordering:** read-only; the checkout hand-off's exists-then-set is not atomic, so two jobs can both see `false` and both write. If the server applies last-writer-wins, the later write stands (inferred); the two values can differ if each job resolved `BUILDKITE_COMMIT` to a different commit.
- **Call sites:** `meta-data exists` ([L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L78)); the checkout executor through a subprocess ([`internal/job/checkout_metadata.go` L32-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L32-L37)). The integration test harness mocks the checkout caller's `meta-data exists` subprocess to exit 0 ([`internal/job/integration/executor_tester.go` L289-L295](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/integration/executor_tester.go#L289-L295)); no test exercises the HTTP request.

### metadata.keys

- **Method and path:** `POST /jobs/{job_id}/data/keys` or `POST /builds/{build_id}/data/keys`, with no request body ([`api/meta_data.go` L96-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L96-L115)).
- **Scope and ID selection:** identical to [`metadata.get`](#metadataget) ([`clicommand/meta_data_keys.go` L40-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_keys.go#L40-L70)).
- **Response (200):** a JSON array of strings, for example `["foo","release"]`. **Client:** the CLI prints each key on its own line in the order received, each followed by a newline ([L90-L92](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_keys.go#L90-L92)). `[]` or `null` prints nothing. **Server (required):** the body MUST decode as a JSON array of strings; `null` also decodes and lists no keys, while an object fails to decode and is retried as undecodable.
- **Retry:** 10 attempts, constant 5 s, `BreakOnNonRetryable` ([L72-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_keys.go#L72-L85)).
- **Server semantics:** **Server (inferred):** the response lists every key set on the build, possibly including `buildkite:`-prefixed keys. Ordering is unspecified by the client.
- **Preconditions and ordering:** read-only; no ordering or concurrency requirement is visible in the client.
- **Call site:** `meta-data keys` only ([L77](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_keys.go#L77)).

### annotations.create

- **Method and path:** `POST /jobs/{job_id}/annotations` ([`api/annotations.go` L19-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/annotations.go#L19-L29)).
- **ID source:** **Client:** `--job`, defaulting to `BUILDKITE_JOB_ID`, required ([`clicommand/annotate.go` L59-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L59-L71), [L100-L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L100-L105)). Upstream documentation shows `--scope job --job <other job uuid>` to attach a job-scoped annotation to a different, already-run job ([upstream docs](https://buildkite.com/docs/pipelines/configure/annotations#create-a-job-scoped-annotation)).
- **Request body:** an [`Annotation`](#annotation-object) object. Field sources and defaults ([L78-L114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L78-L114)):

  | Field | CLI source | CLI default | Sent when |
  |-------|-----------|-------------|-----------|
  | `body` | first positional argument, else STDIN if readable | empty | non-empty |
  | `context` | `--context` / `BUILDKITE_ANNOTATION_CONTEXT` | empty | non-empty |
  | `style` | `--style` / `BUILDKITE_ANNOTATION_STYLE` | empty | non-empty |
  | `append` | `--append` / `BUILDKITE_ANNOTATION_APPEND` | `false` | `true` |
  | `priority` | `--priority` / `BUILDKITE_ANNOTATION_PRIORITY` | `3` | non-zero, so normally always |
  | `scope` | `--scope` / `BUILDKITE_ANNOTATION_SCOPE` | `build` | non-empty, so normally always |

- **Client-side validation:**
  - **Client:** the body is read from the argument if non-empty; otherwise from STDIN only if STDIN is readable (a pipe or file); otherwise it is empty ([L129-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L129-L144)). It is sent byte for byte, whitespace included ([`clicommand/annotate_test.go` L66-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate_test.go#L66-L156)).
  - **Client:** the body is redacted, then rejected if its length exceeds 1 MiB (1 048 576 bytes) with `annotation body size (<n>B) exceeds maximum (1048576B)` before any request ([L20-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L20-L23), [L146-L159](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L146-L159), [L200-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L200-L206); [`clicommand/annotate_test.go` L53-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate_test.go#L53-L64)). The comment calls this "Buildkite-imposed", so **Server (inferred):** the server enforces the same limit.
  - **Client:** `style`, `context` length, `priority` range and `scope` values are not validated. Flag help gives the accepted values: style `success`, `info`, `warning` or `error`; context up to 100 characters; priority `1` to `10`, higher shown first; scope `build` or `job`. **Server (inferred):** the server validates these and rejects bad values with a 4xx, which the client does not retry.
  - **Client:** a body of `0` length is valid and omits `body`. The help text says this updates only the style of an existing annotation ([L45-L50](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L45-L50)).
  - **Client:** `--priority 0` omits `priority` because of `omitempty`; the server then applies its own default.
- **Response:** **Client:** any 2xx; body ignored ([L174-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L174-L193)).
- **Retry:** 5 attempts, 1 s plus jitter, `BreakOnNonRetryable`.
- **Server semantics:**
  - **Server (inferred):** annotations are keyed by (build, scope, context) and, for `scope=job`, the job. A create with an existing key replaces the body, or appends to it when `append` is true; an omitted `body` with a `style` changes only the style ([L45-L50](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L45-L50)). This rests on help text, not on client behaviour.
  - **Server (inferred):** an omitted `context` selects a default context named `default`. The help says a blank context uses "the default context", and `annotation remove` sends the literal `default` when no context is given ([`clicommand/annotation_remove.go` L45-L50](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotation_remove.go#L45-L50)). See [Q-011-06](#open-questions).
- **Idempotency:** **Client:** there is no request identifier. A retry after a lost 2xx response re-sends the same request; with `append: true` this can duplicate the appended text. See [Q-011-07](#open-questions).
- **Call site:** `annotate` only ([L181](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotate.go#L181)).

### annotations.remove

- **Method and path:** `DELETE /jobs/{job_id}/annotations/{context}?scope={scope}` with no body ([`api/annotations.go` L31-L49](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/annotations.go#L31-L49)).
- **Parameters:** **Client:** `{job_id}` is `--job` / `BUILDKITE_JOB_ID`, required. `{context}` is `--context` / `BUILDKITE_ANNOTATION_CONTEXT`, default `default`, required, path-escaped as described above. `scope` is `--scope` / `BUILDKITE_ANNOTATION_SCOPE`, default `build`, and is always set as a query parameter, even when empty (`?scope=`) ([`clicommand/annotation_remove.go` L31-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotation_remove.go#L31-L63)). Help text gives `build` or `job` as the values.
- **Response:** **Client:** any 2xx; body ignored.
- **Retry:** 5 attempts, 1 s plus jitter, `BreakOnNonRetryable` ([L73-L92](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotation_remove.go#L73-L92)).
- **Server semantics:** **Server (inferred):** removes the annotation with that context and scope on the job's build (or on the job, for `scope=job`). What a remove of a non-existent annotation returns is [Q-011-08](#open-questions); the client treats any 4xx other than 429 as a final failure and exits 1.
- **Idempotency:** **Client:** a retried delete after a lost 2xx sees whatever the server returns for an already-removed annotation, so a 404 there would turn a successful removal into a reported failure.
- **Call site:** `annotation remove` only ([L80](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/annotation_remove.go#L80)).

### step.export

- **Method and path:** `POST /steps/{step_id_or_key}/export` ([`api/steps.go` L19-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L19-L35)).
- **Parameters:** **Client:** `{step_id_or_key}` is `--step`, defaulting to `BUILDKITE_STEP_ID`, required; the flag accepts a step UUID or a step key ([`clicommand/step_get.go` L34-L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L34-L67)).
- **Request body:** a [`StepExportRequest`](#stepexportrequest-object): `attribute` from the first positional argument, `build_id` from `--build` / `BUILDKITE_BUILD_ID`, `format` from `--format` / `BUILDKITE_STEP_GET_FORMAT`; each is omitted when empty ([L77-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L77-L82)).
  - **Client:** with no attribute, the help says the entire step is returned. For complex values (objects, arrays) the help says `--format` must be given and that only JSON is supported; the client does not validate the format value ([L15-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L15-L32)).
- **Response (200):** a [`StepExportResponse`](#stepexportresponse-object), `{"output": "<string>"}`. **Client:** `output` is printed followed by a newline ([L103-L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L103-L105)). **Server (required):** the body MUST decode as a JSON object whose `output` is a string; the server renders the attribute into that string. A JSON object or array as the value of `output` fails to decode and is retried as undecodable. A `null` body also decodes and prints an empty line.
- **Retry:** 10 attempts, constant 5 s, `BreakOnNonRetryable` ([L84-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L84-L101)).
- **Server semantics:**
  - **Server (inferred):** `{step_id_or_key}` is first tried as a step UUID; otherwise it is a step key resolved within the build named by `build_id`. The `--build` help says the build is "only required when targeting a step using its key", and because `--build` defaults to `BUILDKITE_BUILD_ID` it is normally present ([L55-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L55-L60)). Resolution when `build_id` is absent is [Q-011-09](#open-questions).
  - **Server (inferred):** upstream documentation lists the readable attributes as `agents`, `command`, `concurrency_key`, `concurrency_limit`, `depends_on`, `env`, `if`, `key`, `label`, `notify`, `outcome`, `parallelism`, `state`, `timeout` and `type`; `outcome` is one of `passed`, `hard_failed`, `soft_failed` or `errored` ([upstream docs](https://buildkite.com/docs/agent/cli/reference/step)). See [Q-011-10](#open-questions).
- **Preconditions and ordering:** read-only; no ordering or concurrency requirement is visible in the client.
- **Call site:** `step get` only ([L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_get.go#L90)).

### step.update

- **Method and path:** `PUT /steps/{step_id_or_key}` ([`api/steps.go` L46-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L46-L56)).
- **Parameters:** **Client:** `{step_id_or_key}` and `build_id` are sourced as for [`step.export`](#stepexport) ([`clicommand/step_update.go` L48-L83](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L48-L83)). The default target is the calling job's own step.
- **Request body:** a [`StepUpdate`](#stepupdate-object) object.
  - **Client:** `attribute` is the first positional argument and is required. `value` is the second positional argument; if it is absent, the whole of STDIN is read as the value ([L90-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L90-L99)). The value is redacted ([L104-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L104-L112)). Unlike `meta-data set`, an empty value is not rejected; it is then omitted from the body by `omitempty`.
  - **Client:** `append` comes from `--append` / `BUILDKITE_STEP_UPDATE_APPEND` and is omitted when false.
  - **Client:** `idempotency_uuid` is a fresh random UUID string from `github.com/pborman/uuid` `uuid.New()`, generated once per command invocation, outside the retry loop, so every retry of one update carries the same value ([L114-L126](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L114-L126); [`api/uuid.go` L1-L7](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/uuid.go#L1-L7)). A second invocation with identical arguments gets a different UUID.
  - **Client:** attributes are not validated. The help examples use `label`, `priority`, `parallelism` and `notify` (the last with a JSON array value and `--append`) ([L18-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L18-L46)). Upstream documentation lists `label`, `notify` and `priority` as updatable ([upstream docs](https://buildkite.com/docs/agent/cli/reference/step)). See [Q-011-11](#open-questions).
- **Response:** **Client:** any 2xx; body ignored.
- **Retry:** 10 attempts, constant 5 s, `BreakOnNonRetryable` ([L128-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L128-L145)).
- **Idempotency and server semantics:**
  - **Server (inferred):** the server treats a repeated `idempotency_uuid` as the same change and applies it at most once. The client's comment says the UUID "will identify this change" and is kept constant across retries for that reason. Without deduplication, a retried `--append` would append twice. The deduplication window and the response to a replay are [Q-011-12](#open-questions).
  - **Server (inferred):** with `append: true` the value is added to the current attribute (string concatenation for `label`, list concatenation for `notify`); otherwise it replaces it. This rests on help examples only.
  - **Server (inferred):** changing a label can leave an orphaned commit status under the old label (help text [L26-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L26-L34)), which implies the server reissues notifications from the updated step.
- **Call site:** `step update` only ([L133](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_update.go#L133)).

### step.cancel

- **Method and path:** `POST /steps/{step_id_or_key}/cancel` ([`api/steps.go` L68-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L68-L84)).
- **Parameters:** **Client:** `{step_id_or_key}` is `--step` / `BUILDKITE_STEP_ID`, required; with no flag the command cancels the calling job's own step. `--build` / `BUILDKITE_BUILD_ID` is a hidden flag ([`clicommand/step_cancel.go` L31-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L31-L70)).
- **Request body:** a [`StepCancel`](#stepcancel-object) object. None of its fields is `omitempty`, so all three are always sent: `build_id` (possibly `""`), `force` (possibly `false`) and `force_grace_period` ([L89-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L89-L93)).
  - **Client:** `force` comes from `--force` / `BUILDKITE_STEP_CANCEL_FORCE`, default `false`.
  - **Client:** `force_grace_period` is an integer number of seconds from `--force-grace-period-seconds` / `BUILDKITE_STEP_CANCEL_FORCE_GRACE_PERIOD_SECONDS`. Its default is the agent's default cancel-signal timeout plus cancel-cleanup timeout, 10 s + 5 s = 15 ([L64-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L64-L69); [`clicommand/cancel_signal.go` L10-L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L10-L11)). It is sent even when `force` is false. A negative value is rejected before any request ([L77-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L77-L79)).
- **Response (200):** a [`StepCancelResponse`](#stepcancelresponse-object), `{"uuid": "<uuid>"}`. **Client:** the UUID is only logged (`Successfully cancelled step: <uuid>`) ([L101-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L101-L112); [`clicommand/step_cancel_test.go` L17-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel_test.go#L17-L42)). **Server (required):** the body MUST decode as a JSON object of this shape (`null` also decodes, leaving `uuid` empty); the field's content is not checked.
- **Retry:** 10 attempts, constant 5 s, `BreakOnNonRetryable` ([L95-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L95-L115)). A `400` fails at once with `failed to cancel step` ([`clicommand/step_cancel_test.go` L44-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel_test.go#L44-L64)).
- **Server semantics:**
  - **Server (inferred):** cancels every unfinished job of the step (help: "Cancel all unfinished jobs for a step"). Without `force`, running jobs are asked to cancel and are allowed to finish uploading artifacts; with `force`, unfinished jobs are moved to a canceled state after `force_grace_period` seconds even if their agents have not reported back. The `--force-grace-period-seconds` help says "′--force′ must also be supplied for this to take affect", so `force_grace_period` is ignored when `force` is false (flag help, [L59-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L59-L69)). Upstream documentation adds that a forced cancel can clear lost or hung jobs before their agents would be marked lost ([upstream docs](https://buildkite.com/docs/agent/cli/reference/step#canceling-a-step)).
  - **Server (inferred):** cancelling an already-cancelled or finished step should succeed, because a retry after a lost 2xx would otherwise fail. See [Q-011-13](#open-questions).
  - Delivery of the cancellation to the agents running those jobs is owned by [BK-AGENT-007](007-job-execution-lifecycle.md).
- **Call site:** `step cancel` only ([L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/step_cancel.go#L101)).

### build.cancel

- **Method and path:** `POST /builds/{build_id}/cancel`, no request body ([`api/builds.go` L12-L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/builds.go#L12-L28)).
- **Parameters:** **Client:** `{build_id}` is `--build`, defaulting to `BUILDKITE_BUILD_ID`, required; the help describes it as the build UUID and the default target is the calling job's own build ([`clicommand/build_cancel.go` L28-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel.go#L28-L46)).
- **Response (200):** a [`Build`](#build-object) object, `{"uuid": "<uuid>"}`; extra fields are ignored. The test server returns `{"status": "canceled", "uuid": "1"}` ([`clicommand/build_cancel_test.go` L17-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel_test.go#L17-L39)). **Client:** the UUID is only logged (`Successfully cancelled build <uuid>`). **Server (required):** the body MUST decode as a JSON object of this shape (`null` also decodes, leaving `uuid` empty).
- **Retry:** 5 attempts, 1 s plus jitter, `BreakOnNonRetryable` ([L55-L83](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel.go#L55-L83)). A persistent `500` fails ([`clicommand/build_cancel_test.go` L41-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel_test.go#L41-L59)).
- **Server semantics:**
  - **Server (inferred):** the build moves to a canceling or canceled state, and its unfinished jobs, typically including the caller's own job, are cancelled through the usual job cancellation path ([BK-AGENT-007](007-job-execution-lifecycle.md)). There is no `force` option here.
  - **Server (inferred):** as with `step.cancel`, cancelling an already-cancelled build should succeed so that retries are safe; see [Q-011-13](#open-questions). Which builds a job token may cancel is [Q-011-04](#open-questions).
- **Preconditions and ordering:** no precondition is checked by the client; it does not wait for the build to reach a terminal state.
- **Call site:** `build cancel` only ([L66](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/build_cancel.go#L66)).

## Wire format

All objects are JSON. **Client:** response decoding uses Go's `encoding/json`, which ignores unknown fields and treats missing fields as zero values; requests use the `omitempty` rules shown.

### MetaData object

Request body of `metadata.set`, `metadata.get`, `metadata.exists`; element of `MetaDataBatch.items`; response of `metadata.get` ([`api/meta_data.go` L9-L13](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L9-L13)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `key` | string | omitted when empty | CLI never sends an empty key for set; get/exists send the key as given |
| `value` | string | omitted when empty | Always present on set (CLI rejects blank values); absent on get/exists requests |

```json
{"key": "release", "value": "v1.2.3"}
```

### MetaDataBatch object

Request body of `metadata.set_batch` ([`api/meta_data.go` L21-L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L21-L24)).

| JSON name | Type | Presence | Notes |
|-------|------|----------|-------|
| `items` | array of `MetaData` | always | At least one item from the CLI; order of arguments preserved |

```json
{"items": [{"key": "duration:spec/a.rb", "value": "2.341"}, {"key": "greeting", "value": "hello world"}]}
```

### MetaDataExists object

Response of `metadata.exists` ([`api/meta_data.go` L15-L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L15-L19)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `exists` | boolean | required by the server | Missing decodes as `false` |

```json
{"exists": false}
```

### Annotation object

Request body of `annotations.create` ([`api/annotations.go` L9-L17](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/annotations.go#L9-L17)).

| JSON name | Type | Presence | Default from CLI | Notes |
|-----------|------|----------|------------------|-------|
| `body` | string | omitted when empty | none | Markdown; at most 1 048 576 bytes after redaction |
| `context` | string | omitted when empty | none | Up to 100 characters per flag help |
| `style` | string | omitted when empty | none | `success`, `info`, `warning`, `error` per flag help |
| `append` | boolean | omitted when false | `false` | |
| `priority` | integer | omitted when 0 | `3` | `1`–`10` per flag help, higher shown first |
| `scope` | string | omitted when empty | `build` | `build` or `job` per flag help |

```json
{"body": "All tests passed! :rocket:", "context": "junit", "style": "success", "priority": 3, "scope": "build"}
```

### StepExportRequest object

Request body of `step.export` ([`api/steps.go` L8-L13](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L8-L13)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `attribute` | string | omitted when empty | Absent means the whole step |
| `build_id` | string | omitted when empty | From `--build` / `BUILDKITE_BUILD_ID` |
| `format` | string | omitted when empty | Only `json` is documented |

```json
{"attribute": "outcome", "build_id": "01890b2e-0000-0000-0000-000000000000"}
```

### StepExportResponse object

Response of `step.export` ([`api/steps.go` L15-L17](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L15-L17)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `output` | string | required by the server | Printed verbatim with a trailing newline |

```json
{"output": "hard_failed"}
```

### StepUpdate object

Request body of `step.update` ([`api/steps.go` L37-L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L37-L44)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `idempotency_uuid` | string | always from the CLI | Random UUID, constant across retries of one invocation |
| `build_id` | string | omitted when empty | From `--build` / `BUILDKITE_BUILD_ID` |
| `attribute` | string | always from the CLI | Required positional argument |
| `value` | string | omitted when empty | From argument or STDIN; not validated |
| `append` | boolean | omitted when false | |

```json
{"idempotency_uuid": "3b241101-e2bb-4255-8caf-4136c566a962", "build_id": "01890b2e-0000-0000-0000-000000000000", "attribute": "notify", "value": "[{\"slack\": \"my-workspace#my-channel\"}]", "append": true}
```

### StepCancel object

Request body of `step.cancel` ([`api/steps.go` L58-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L58-L62)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `build_id` | string | always, may be `""` | From hidden `--build` / `BUILDKITE_BUILD_ID` |
| `force` | boolean | always | Default `false` |
| `force_grace_period` | integer (seconds) | always | Default `15`; non-negative |

```json
{"build_id": "01890b2e-0000-0000-0000-000000000000", "force": true, "force_grace_period": 30}
```

### StepCancelResponse object

Response of `step.cancel` ([`api/steps.go` L64-L66](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L64-L66)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `uuid` | string | expected | Logged only |

```json
{"uuid": "b0db1550-e68c-428f-9b4d-edf5599b2cff"}
```

### Build object

Response of `build.cancel` ([`api/builds.go` L8-L10](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/builds.go#L8-L10)).

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `uuid` | string | expected | Logged only; other fields ignored |

```json
{"uuid": "01890b2e-0000-0000-0000-000000000000", "status": "canceled"}
```

## Configuration and gates

No experiment, agent mode or feature flag changes these operations.

**Client:** of the identifiers these commands read by default, the agent sets only `BUILDKITE_JOB_ID` (with the endpoint and token) in the job environment ([`agent/job_runner.go` L1056-L1060](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1056-L1060)). No Go code in the agent sets `BUILDKITE_BUILD_ID`, `BUILDKITE_STEP_ID` or `BUILDKITE_STEP_KEY`; they must arrive in the server-supplied job environment ([BK-AGENT-006](006-job-acquisition.md)). Without them, `step get`, `step update`, `step cancel` and `build cancel` fail their required-flag validation unless the user passes `--step` or `--build`; `step.export` and `step.update` omit `build_id`; and `step.cancel` sends `"build_id": ""`. **Server (required):** for `step` and `build cancel` commands run without `--step` or `--build`, the job environment MUST carry `BUILDKITE_STEP_ID` and `BUILDKITE_BUILD_ID`. The inputs that change what goes on the wire are environment variables and flags of the CLI subcommands:

| Variable | Flag | Operations | Effect |
|----------|------|------------|--------|
| `BUILDKITE_AGENT_ACCESS_TOKEN` | `--agent-access-token` | all | `Authorization: Token` credential ([BK-AGENT-002](002-authentication-and-credentials.md)); normally the job token |
| `BUILDKITE_AGENT_ENDPOINT` | `--endpoint` | all | Base URL |
| `BUILDKITE_JOB_ID` | `--job` | meta-data, annotations | Job in the path |
| `BUILDKITE_METADATA_BUILD_ID` | `--build` | `metadata.get`, `metadata.exists`, `metadata.keys` | Switches to `builds/{id}` scope when non-empty |
| `BUILDKITE_BUILD_ID` | `--build` | `step.*`, `build.cancel` | `build_id` body field, or path for `build.cancel` |
| `BUILDKITE_STEP_ID` | `--step` | `step.*` | Step UUID or key in the path |
| `BUILDKITE_ANNOTATION_CONTEXT`, `_STYLE`, `_APPEND`, `_PRIORITY`, `_SCOPE` | `--context`, `--style`, `--append`, `--priority`, `--scope` | annotations | Annotation fields |
| `BUILDKITE_STEP_GET_FORMAT` | `--format` | `step.export` | `format` field |
| `BUILDKITE_STEP_UPDATE_APPEND` | `--append` | `step.update` | `append` field |
| `BUILDKITE_STEP_CANCEL_FORCE`, `BUILDKITE_STEP_CANCEL_FORCE_GRACE_PERIOD_SECONDS` | `--force`, `--force-grace-period-seconds` | `step.cancel` | `force`, `force_grace_period` |
| `BUILDKITE_REDACTED_VARS` | `--redacted-vars` | `metadata.set`, `metadata.set_batch`, `annotations.create`, `step.update` | Secret values replaced before sending |
| `BUILDKITE_COMMIT_RESOLVED` | none | checkout hand-off | `true` skips the automatic `buildkite:git:commit` exists/set; not set by the agent ([Q-011-14](#open-questions)) |

## Open questions

- **Q-011-01:** What key format, key length and value size limits does the server enforce for meta-data, and with what status? Upstream documentation states 100 KB per value and reserves `buildkite:` keys; the client checks neither. Must writes to `buildkite:`-prefixed keys other than `buildkite:git:commit` be rejected?
- **Q-011-02:** For `metadata.set_batch`: the maximum number of items, the resolution of duplicate keys within one batch, and the status used for a validation failure. Because the client retries everything except 401 and 404, a 4xx validation response produces about ten identical requests.
- **Q-011-03:** What status do `metadata.get`, `metadata.exists` and `metadata.keys` return for an unknown or inaccessible job or build ID, and for the empty-ID path `/jobs//data/...`? If it is 404, `meta-data get --default` silently returns the default for a wrong ID.
- **Q-011-04:** What may a job token reach? In particular: another job's ID in `jobs/{id}` paths (documented for job-scoped annotations), another build's ID in `builds/{id}/data/*` and `builds/{id}/cancel`, and steps of other builds. The client sends whatever IDs it is given.
- **Q-011-05:** Where does `BUILDKITE_METADATA_BUILD_ID` come from? The agent never sets it; it may be supplied by the server in the job environment (for example for triggered builds reading a parent's meta-data) or only by users.
- **Q-011-06:** What context does the server use when `annotations.create` omits `context`, and does `annotations.remove` with the CLI default `default` address the same annotation? How does the server validate `style`, `priority`, `scope` and context length, and what does it do with an omitted `priority` (sent as 0 → omitted)?
- **Q-011-07:** Does the server deduplicate `annotations.create` retries? With `append: true` and a lost 2xx response, a retry may append the text twice; the request carries no idempotency key.
- **Q-011-08:** What does `annotations.remove` return when no annotation matches the context and scope? A 404 makes a retried, already-successful removal report failure.
- **Q-011-09:** How does the server resolve `{step_id_or_key}` when `build_id` is absent (`step.export`, `step.update`) or `""` (`step.cancel`)? Is a key resolved against the job token's own build, and what status is returned for an ambiguous or unknown key?
- **Q-011-10:** What attributes and `format` values does `step.export` accept, what is returned with no attribute, and what status results when a complex attribute is requested without `--format json`?
- **Q-011-11:** Which attributes does `step.update` accept (help shows `label`, `priority`, `parallelism`, `notify`; upstream documentation lists `label`, `notify`, `priority`), which support `append`, what value formats apply (for example JSON for `notify`), and what happens when `value` is omitted?
- **Q-011-12:** How long does the server remember an `idempotency_uuid` for `step.update`, is it scoped per step, and what does a replay return?
- **Q-011-13:** What do `step.cancel` and `build.cancel` return when the step or build is already finished or already cancelled? Is there an upper bound on `force_grace_period`? Is the `uuid` in the `step.cancel` response the step's UUID?
- **Q-011-14:** Where does `BUILDKITE_COMMIT_RESOLVED` come from? No agent code sets it. When it is `true`, does the server guarantee that `buildkite:git:commit` is already populated (or that commit information is available by other means), so that skipping the hand-off loses nothing?
