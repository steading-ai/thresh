---
id: BK-AGENT-012
title: Secrets, OIDC and Repository Credentials
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/secrets.go
    - api/secrets_test.go
    - api/oidc.go
    - api/oidc_test.go
    - api/undecodable_response_test.go
    - api/repository_access_token.go
    - api/repository_access_token_test.go
    - api/client.go
    - api/retryable.go
    - api/jobs.go
    - internal/agenthttp/do.go
    - internal/secrets/secret.go
    - internal/secrets/secret_test.go
    - clicommand/secret_get.go
    - clicommand/oidc_request_token.go
    - clicommand/oidc_request_token_test.go
    - clicommand/git_credentials_helper.go
    - clicommand/git_credentials_helper_test.go
    - clicommand/global.go
    - version/version.go
    - clicommand/bootstrap.go
    - clicommand/capture_agent_error.go
    - cliconfig/loader.go
    - agent/job_runner.go
    - agent/verify_job.go
    - agent/run_job.go
    - clicommand/pipeline_upload.go
    - clicommand/tool_sign.go
    - agent/integration/config_allowlisting_integration_test.go
    - internal/job/executor.go
    - internal/job/executor_test.go
    - internal/job/checkout.go
    - internal/job/checkout_ssh.go
    - internal/job/checkout_mirror.go
    - internal/job/checkout_remote_mirror.go
    - internal/job/checkout_origin_clonekit.go
    - internal/job/checkout_origin_clonekit_test.go
    - internal/job/integration/secrets_integration_test.go
    - internal/job/integration/checkout_origin_clonekit_integration_test.go
    - internal/experiments/experiments.go
    - env/protected.go
    - EXPERIMENTS.md
    - github.com/buildkite/roko@v1.4.0/retrier.go
    - github.com/buildkite/go-pipeline@v0.19.1/secrets.go
    - github.com/buildkite/go-pipeline@v0.19.1/step_command.go
    - docs:pages/agent/cli/reference/oidc.md
    - docs:pages/pipelines/security/oidc.md
    - docs:pages/pipelines/security/secrets/buildkite_secrets.md
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-008
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-012: Secrets, OIDC and Repository Credentials

## Summary

This specification covers credentials and secret material that the control plane issues _to a running job_, as distinct from the credentials that identify the agent itself ([BK-AGENT-002](002-authentication-and-credentials.md)). Three control-plane operations are involved, plus one optional external service that the agent reaches with a control-plane-issued credential:

| Operation | Initiator | When it is used | Unconditional? |
|-----------|-----------|-----------------|----------------|
| [`secrets.get`](#secretsget) | Bootstrap (job executor), and `buildkite-agent secret get` run by job code | When the job's step declares `secrets`, or a job script calls `secret get` | Optional; only when secrets are used |
| [`oidc.token`](#oidctoken) | `buildkite-agent oidc request-token` run by job code | When a job script requests a workload identity token | Optional; never called by the agent on its own |
| [`repository.access_token`](#repositoryaccess_token) | `buildkite-agent git-credentials-helper`, invoked by Git | When Git needs HTTPS credentials and the agent's helper is configured: managed repository credentials are enabled by job environment, a backend-provided remote mirror is fetched, or the `origin-clonekit` experiment seeds a mirror | Optional |
| [`checkout.clonekit.manifest`](#checkoutclonekitmanifest) and [`checkout.clonekit.file`](#checkoutclonekitfile) | Bootstrap checkout | Only with the `origin-clonekit` experiment and a repository on `origin.cursor.com` | Optional, experimental, external to the control plane |

**Client:** all three control-plane operations authenticate with whatever token the job process holds in `BUILDKITE_AGENT_ACCESS_TOKEN`. The job runner sets that variable from its API client configuration, whose token is replaced by the job token from the job payload when one is present ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197), [L636-L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L640)). Token identity and lifecycle are defined in [BK-AGENT-002](002-authentication-and-credentials.md); this document calls it "the job token". The `Authorization: Token …` header, URL construction, `Buildkite-*` request headers and error-body decoding are defined in [BK-AGENT-001](001-transport-and-conventions.md).

**Server (inferred):** because every operation here is addressed by job ID and authenticated by the job token, the control plane is the only party that can decide whether a job may read a given secret, obtain an identity token with given claims, or obtain credentials for a given repository. The client performs no authorization of its own beyond refusing to put fetched values into protected environment variables. The security-relevant server semantics are listed under each operation.

## Interaction sequences

### Step-level secrets: fetch and injection by the bootstrap

```mermaid
sequenceDiagram
    autonumber
    participant CP as Control plane
    participant JR as Job runner (agent)
    participant BS as Bootstrap (executor)
    participant H as Hooks and command

    CP-->>JR: job payload, step.secrets = [...] (BK-AGENT-006)
    JR->>JR: BUILDKITE_SECRETS_CONFIG = JSON(step.secrets)
    JR->>BS: start bootstrap with job env (incl. BUILDKITE_AGENT_ACCESS_TOKEN)
    Note over BS: run(): optional credential-helper install, then setUp()
    BS->>BS: parse BUILDKITE_SECRETS_CONFIG, header "Preparing secrets"
    par up to 10 keys concurrently
        BS->>CP: GET /jobs/{job_id}/secrets?key=K1
        CP-->>BS: 200 {"key","value","uuid"}
    and
        BS->>CP: GET /jobs/{job_id}/secrets?key=K2
        CP-->>BS: 5xx or 429
        BS->>CP: retry (≤3 attempts per key)
        CP-->>BS: 200 {"key","value","uuid"}
    end
    alt every key fetched
        BS->>BS: register each value (and Go-escaped form) with the log redactor
        BS->>BS: set environment_variable = value (if mapped and not protected)
        BS->>H: environment hook, then remaining phases see the variables
    else any key failed after retries
        BS->>BS: capture error buildkite.secrets_fetch_failed (BK-AGENT-007)
        BS-->>JR: setUp fails, exit code 125 (setup failure)
    else mapped variable is protected
        BS->>BS: capture error buildkite.secret_environment_variable_rejected
        BS-->>JR: setUp fails, exit code 125
    end
```

### OIDC token request

```mermaid
sequenceDiagram
    autonumber
    participant S as Job script
    participant CLI as buildkite-agent oidc request-token
    participant CP as Control plane
    participant JA as Local Job API (redactor)

    S->>CLI: --audience A --lifetime N --claim ... --aws-session-tag ... --subject-claim C
    CLI->>CLI: validate lifetime ≥ 0, format ∈ {jwt, gcp}
    loop up to 5 attempts
        CLI->>CP: POST /jobs/{job_id}/oidc/tokens {audience?, lifetime?, claims?, aws_session_tags?, subject_claim?}
        alt 200 with decodable body
            CP-->>CLI: {"token": "<JWT>"}
        else 429, 5xx, undecodable body, retryable network error
            CP-->>CLI: error (Retry-After: n seconds honoured)
            Note over CLI: wait 1, 2, 4, 8 s (or Retry-After)
        else other 4xx
            CP-->>CLI: error, stop
        end
    end
    alt token obtained
        CLI->>JA: add token to redactor (unless --skip-redaction)
        CLI-->>S: stdout: token (jwt) or GCP JSON (gcp), exit 0
    else refused (400, 401, 403, 404, 410, 422)
        CLI-->>S: exit 77
    else other failure
        CLI-->>S: exit 1
    end
```

### Git credential helper

```mermaid
sequenceDiagram
    autonumber
    participant BS as Bootstrap
    participant G as git
    participant HLP as buildkite-agent git-credentials-helper
    participant CP as Control plane
    participant JA as Local Job API (redactor)
    participant R as Repository host

    BS->>G: git config --global credential.useHttpPath true
    BS->>G: git config --global credential.helper "!'<agent>' git-credentials-helper"
    Note over BS,G: only when BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS or BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS is "true"
    G->>R: HTTPS fetch/clone
    R-->>G: 401 (credentials needed)
    G->>HLP: argv "get", stdin "protocol=https\nhost=H\npath=P\n\n"
    HLP->>CP: POST /jobs/{job_id}/repository_access_token {"repo_url":"https://H/P"}
    alt 200 with non-empty token
        CP-->>HLP: {"token":"T","username":"U"?}
        HLP->>JA: register T for redaction (if Job API env present)
        alt registration fails and BUILDKITE_CAPTURE_GIT_ERRORS or BUILDKITE_CAPTURE_AGENT_ERRORS is true
            HLP-->>G: "username=fail\npassword=fail\n\n", exit 1
        else registered, or failure tolerated
            HLP-->>G: "username=U|token\npassword=T\n\n", exit 0
            G->>R: retry with Basic auth U:T
        end
    else 429/5xx/transport error
        HLP->>CP: retry (3 attempts, 5 s apart, Retry-After honoured)
        Note over HLP: if still failing after 3 attempts, the fail path below applies
    else non-retryable status, retries exhausted, empty token, invalid characters
        HLP-->>G: "username=fail\npassword=fail\n\n", exit 1
        G->>R: authentication fails
    end
```

### Origin CloneKit mirror seeding (external)

```mermaid
sequenceDiagram
    autonumber
    participant BS as Bootstrap checkout
    participant G as git credential fill
    participant HLP as git-credentials-helper
    participant CP as Control plane
    participant O as origin.cursor.com
    participant OS as File URL host

    BS->>G: input protocol=https, host=origin.cursor.com, path=...
    G->>HLP: get
    HLP->>CP: POST /jobs/{job_id}/repository_access_token
    CP-->>HLP: {token, username?}
    HLP-->>G: username / password
    G-->>BS: username / password
    BS->>O: GET {repo_url}/clone-kit (Basic auth), no redirects
    alt 200 valid manifest
        O-->>BS: manifest v1 (pack, idx, rev)
        par per file, pack in up to 32 ranges
            BS->>OS: GET file.url (no Authorization, Range)
            OS-->>BS: 200 or 206 bytes
        end
        BS->>BS: verify SHA-256, fsck, publish mirror
    else 404 or 410
        O-->>BS: miss, fall back to canonical git
    else any other failure or 30 s budget exceeded
        BS->>BS: fall back to canonical git
    else job cancelled (parent context done)
        BS->>BS: return cancellation, no fallback
    end
```

## State machines

None of these operations carries server-visible state on the client side. Each request is independent; retries are bounded loops described under each operation.

## Operations

### secrets.get

**Method and path:** `GET /jobs/{job_id}/secrets?key={key}` ([`api/secrets.go` L21-L40](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets.go#L21-L40)).

**Client:** `{job_id}` is escaped with `url.PathEscape`, with `.` additionally escaped as `%2E` ([`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). The key is sent as a single `key` query parameter, form-encoded by `url.Values.Encode`. The request has no body and therefore no `Content-Type`; it carries `Accept: application/json` ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)). One request fetches one key; there is no batch form.

**Authentication:** the job token ([BK-AGENT-002](002-authentication-and-credentials.md)). `api/secrets_test.go` exercises a 401 for a wrong token ([`api/secrets_test.go` L56-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets_test.go#L56-L65)).

**Response:** a JSON object `{"key", "value", "uuid"}` ([`api/secrets.go` L14-L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets.go#L14-L19)); see [Wire format](#secret-response).

- **Server (required):** a successful response MUST be a 2xx status with a JSON object body. A body that does not decode into the response type, including one whose `value` is not a string, is an `UndecodableResponseError` and is retried ([`api/client.go` L348-L387](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L387)).
- **Client:** only `value` is consumed. `FetchSecrets` records the key it _requested_, not the `key` in the response, and discards `uuid` ([`internal/secrets/secret.go` L122-L127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L122-L127)). A 2xx response without `value` yields an empty-string secret, which the agent accepts. **Server (inferred):** the server returns `value` as a string on every success; nothing in the client rejects an omitted value.
- **Server (inferred):** the upstream test servers echo the requested key in `key` and a stable identifier in `uuid` ([`api/secrets_test.go` L101-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets_test.go#L101-L109), [`internal/job/integration/secrets_integration_test.go` L22-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/integration/secrets_integration_test.go#L22-L52)). Nothing in the client depends on either (Q-012-03).

**Status codes and error semantics:**

- **Client:** every test server answers an unknown job and an unknown key alike with `404` and a JSON `{"message": …}` body ([`api/secrets_test.go` L66-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets_test.go#L66-L85)). The client distinguishes only retryable from non-retryable responses (below); a 403 and a 404 have the same effect.
- **Server (inferred):** a key that does not exist and a key that exists but is not available to this job are both refused with a non-retryable 4xx. The client's own remediation text is "Check that each secret exists in the job's cluster and that this pipeline is allowed to use it" ([`internal/secrets/secret.go` L144-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L144-L145)), and its unit test uses the message "Secret not found or access denied" with 404 ([`internal/secrets/secret_test.go` L350-L374](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret_test.go#L350-L374)). That suggests secrets are scoped to the job's cluster and filtered by pipeline policy. The upstream documentation says the same: secrets are cluster-scoped, decrypted by the control plane and sent to the agent, and further restricted by agent access policies ([Buildkite secrets](https://buildkite.com/docs/pipelines/security/secrets/buildkite-secrets), [docs source L3-L13](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/secrets/buildkite_secrets.md#L3-L13)). It also suggests that the server does not reveal whether a forbidden key exists; whether it answers 403 or 404 for the forbidden case is Q-012-02.
- **Client:** the `message` of an error body is copied verbatim into the captured error and the log (`- KEY: 404 Not Found: <message>`) ([`internal/secrets/secret.go` L169-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L169-L190)). **Server (inferred):** a server keeps secret values out of error `message`s, because the client forwards that text to logs and captured errors, where only already-registered values are redacted. The client's own comment asserts that fetch errors never contain secret values ([`internal/secrets/secret.go` L164-L168](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L164-L168)); no test checks it.

**Key matching:**

- **Client:** `secret get` documents that "Key names are case insensitive in this command" ([`clicommand/secret_get.go` L38-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/secret_get.go#L38-L57)), yet the client sends the key exactly as typed and does not change its case. **Server (inferred):** the server matches `key` case-insensitively; the help text can only be true if it does. The upstream documentation does not say so (Q-012-01).

**Documented limits** (**Server (inferred)**, from upstream documentation only, [Buildkite secrets](https://buildkite.com/docs/pipelines/security/secrets/buildkite-secrets), [docs source L41-L49](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/secrets/buildkite_secrets.md#L41-L49) and [L110-L123](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/secrets/buildkite_secrets.md#L110-L123)). The agent enforces none of these:

- Keys contain only letters, digits and underscores, are at most 255 characters, and may not begin with `buildkite` or `bk` in any case.
- Values are UTF-8, at most 32 KB.
- A custom `environment_variable` may not begin with `BUILDKITE` or `BK`, except `BUILDKITE_API_TOKEN` and `BUILDKITE_ANALYTICS_TOKEN`. That rule is enforced by the server when the pipeline is uploaded; the agent applies its own, different protected-variable checks at injection.
- Pipeline YAML may declare `secrets` at the top level as well as per step, and agent 3.106.0 or later is required for YAML-declared secrets ([docs source L80-L98](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/secrets/buildkite_secrets.md#L80-L98)).

**Retry, concurrency and idempotency** (`internal/secrets.FetchSecrets`, [`internal/secrets/secret.go` L57-L142](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L57-L142)):

- **Client:** keys are fetched concurrently, bounded by a weighted semaphore. Both callers pass a concurrency of 10. Keys are not deduplicated: each occurrence of a repeated key is requested separately.
- **Client:** each key gets its own retrier with at most 3 attempts. The strategy is `roko.Exponential(2s, 0)` plus jitter uniform in [-1 s, +5 s). roko computes the interval before each attempt as `2^attempts` seconds ([roko v1.4.0 `retrier.go` L55-L67](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L55-L67), [L277-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L300)), so the waits are 1 s + jitter (0–6 s) and then 2 s + jitter (1–7 s).
- **Client:** a response with status 429 or ≥ 500 is retried (`api.IsRetryableStatus`, [`api/retryable.go` L28-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L28-L39)), as are errors classified by `api.IsRetryableError`: undecodable responses of any status, timeouts, connection refused/reset, EOF, DNS failure, TLS handshake failure and lost HTTP/2 connections ([`api/retryable.go` L48-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L48-L85)). Everything else breaks immediately. `Retry-After` is **not** honoured on this path. Tests cover 502→502→200 (3 attempts) and 404 (1 attempt) ([`internal/secrets/secret_test.go` L275-L348](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret_test.go#L275-L348)).
- **Client:** the batch is all-or-nothing. If any key fails, `FetchSecrets` returns no secrets and one `SecretError{Key, Err}` per failed key ([`internal/secrets/secret.go` L136-L141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret.go#L136-L141), test [L114-L202](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/secrets/secret_test.go#L114-L202)).
- **Server (required):** `GET` is safe and idempotent; the server MUST tolerate the same key being requested repeatedly, concurrently with other keys, from the same job (up to 10 in flight from one caller, and more if several `secret get` processes run at once).
- **Server (inferred):** 429 and 5xx are the only statuses the client treats as transient; any other 4xx makes the whole job fail at setup without retry.

#### Caller 1: bootstrap injection of step-level `secrets`

- **Client:** the job payload's `step.secrets` ([BK-AGENT-006](006-job-acquisition.md); `api.Job.Step` is a `pipeline.CommandStep`, [`api/jobs.go` L18](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L18)) is re-serialised by the job runner into `BUILDKITE_SECRETS_CONFIG` when non-empty ([`agent/job_runner.go` L625-L634](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L625-L634)). The bootstrap reads it through the `--secrets` flag ([`clicommand/bootstrap.go` L198-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/bootstrap.go#L198-L203)).
- **Client:** the payload accepts three shapes, decoded by go-pipeline's `Secrets.UnmarshalOrdered` ([go-pipeline v0.19.1 `secrets.go` L20-L90](https://github.com/buildkite/go-pipeline/blob/v0.19.1/secrets.go#L20-L90)): an array of strings (each string is both key and environment variable name), an array of objects `{"key", "environment_variable"?}`, or an object mapping environment variable name to key. `null`, empty keys and non-string values are decode errors. See [Wire format](#step-secrets-in-the-job-payload).
- **Client:** for a signed job, `verifyJob` checks `step.secrets` through the step signature, which covers it when `secrets` is a signed field ([`agent/verify_job.go` L39-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L39-L60)). The later by-index comparison of `key` and `environment_variable` ([L200-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L200-L225)) compares `r.conf.Job.Step.Secrets` with itself, because `step` is `&r.conf.Job.Step` (L40), so it always passes. Signing itself, and the signature rules, are owned by [BK-AGENT-006](006-job-acquisition.md).
- **Client:** pipeline-level `secrets` never reach the agent as such; the job payload carries only `step.secrets`. When `pipeline upload` signs steps, it first merges the pipeline-level secrets into each command step with `mergeSecretsStepFirst`: step-level entries first, then pipeline-level entries, deduplicated by `environment_variable` with the first occurrence winning, and entries without an `environment_variable` dropped. It signs, then restores the original step secrets before upload ([`clicommand/pipeline_upload.go` L414-L436](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L414-L436), [`clicommand/tool_sign.go` L231-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L231-L300)). go-pipeline's `CommandStep.MergeSecretsFromPipeline` uses a different merge ([go-pipeline v0.19.1 `step_command.go` L214-L218](https://github.com/buildkite/go-pipeline/blob/v0.19.1/step_command.go#L214-L218)).
- **Client:** both of the agent's signers, `pipeline upload` and `tool sign`, apply that merge before signing ([`clicommand/tool_sign.go` L385](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L385), [L457](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L457)). The signature covers the step's `secrets` array, so a payload whose `step.secrets` differs from what was signed, in order, a missing inherited secret or an extra entry, fails verification and the agent refuses the job. A different signer may sign the plain step list instead. The resulting requirement on `step.secrets` for signed steps is owned by [BK-AGENT-006](006-job-acquisition.md). **Server (inferred):** for unsigned steps the server merges pipeline-level secrets into `step.secrets` in some equivalent way; the client cannot observe how.
- **Client:** in `setUp`, after the checkout path is established and before the global `environment` hook, `fetchAndSetSecrets` ([`internal/job/executor.go` L1139-L1153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1139-L1153), [L1183-L1274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1183-L1274)):
  1. Decodes `BUILDKITE_SECRETS_CONFIG` with plain `encoding/json` into `[]*pipeline.Secret`, so only the object-array form `[{"key", "environment_variable"}]` is valid at this point. The job runner always writes that form.
  2. Builds an API client from `BUILDKITE_AGENT_ENDPOINT` and `BUILDKITE_AGENT_ACCESS_TOKEN` only. It discards that client's log output into a buffer, so retry warnings do not reach the job log. The configuration sets no `DisableHTTP2`, TLS, debug or trace options, so with `BUILDKITE_NO_HTTP2` set the bootstrap still fetches secrets over HTTP/2, unlike `secret get`. It also sets no `UserAgent`, so these fetches send the default `User-Agent: buildkite-agent/api` ([`api/client.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L29), [L92-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L92-L94)), not the versioned `buildkite-agent/<version>.<build> (<os>; <arch>)` string that `secret get` sends through `loadAPIClientConfig` ([`clicommand/global.go` L599-L602](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L602), [`version/version.go` L76-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L76-L84)). `BUILDKITE_REQUEST_HEADER_*` headers still apply, because `NewClient` reads them from the process environment ([`internal/job/executor.go` L1207-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1207-L1212), [`api/client.go` L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L121), [L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155)).
  3. Calls `FetchSecrets(..., concurrency 10)` with the job's ID.
  4. Registers every fetched value with the job log redactor, both raw and Go-escaped (`redact.GoEscaped`), whether or not it is mapped to a variable (redaction is specified in [BK-AGENT-008](008-job-logs.md)).
  5. For each secret with a non-empty `environment_variable`, refuses protected names (`env.IsProtected`), names matching the agent's `--protected-environment-variables` patterns, and checkout-locked names under `BUILDKITE_CHECKOUT_OVERRIDE_MODE`. Otherwise it sets the variable, overwriting any existing value. Secrets are processed in declaration order, so variables for earlier secrets are already set when a later one is rejected; the job then fails anyway. When it sets a variable, it logs "Secret K added as environment variable V" (with "(overwritten)" if it already existed). It never logs the value.
  6. Refreshes executor configuration from the environment, so a secret mapped to a checkout setting (for example `BUILDKITE_GIT_SSH_KEY`) takes effect in the checkout phase.
- **Client:** a fetch failure or a rejected variable fails `setUp`. The bootstrap then returns exit code 125, `ExitCodeSetupFailure` ([`internal/job/executor.go` L150](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L150), [L284-L297](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L284-L297)), which the job runner maps to exit status -1 ([`agent/run_job.go` L522-L531](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L522-L531)), as described in [BK-AGENT-007](007-job-execution-lifecycle.md). When error capture is enabled, it also captures `buildkite.secrets_fetch_failed` or `buildkite.secret_environment_variable_rejected` (tests: [`internal/job/integration/secrets_integration_test.go` L948-L1005](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/integration/secrets_integration_test.go#L948-L1005)).
- **Client:** without `BUILDKITE_SECRETS_CONFIG`, or with an empty array, no request is made and no header is printed ([`internal/job/integration/secrets_integration_test.go` L202-L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/integration/secrets_integration_test.go#L202-L270)).

#### Caller 2: `buildkite-agent secret get`

([`clicommand/secret_get.go` L68-L178](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/secret_get.go#L68-L178))

- **Client:** positional arguments are keys; at least one is required. `--job` defaults to `BUILDKITE_JOB_ID`. `--format` is `default`, `json` or `env` (env `BUILDKITE_AGENT_SECRET_GET_FORMAT`). `--skip-redaction` (env `BUILDKITE_AGENT_SECRET_GET_SKIP_SECRET_REDACTION`) disables redaction. The API token comes from `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN`.
- **Client:** calls `FetchSecrets(..., concurrency 10)`. Unlike the bootstrap, any key may be requested at runtime, not only keys declared in `step.secrets`.
- **Server (inferred):** the server therefore authorizes `secrets.get` by some job-level policy that is not limited to the step's declared `secrets` list; the evidence does not establish which (Q-012-11).
- **Client:** on failure, the command exits non-zero, lists every failed key and captures `buildkite.secrets_fetch_failed` when agent error capture is enabled.
- **Client:** unless redaction is skipped, each value is registered with the job's redactor through the Local Job API before it is printed. If the Job API is unavailable, the command fails rather than printing. With `--format env`, the shell-quoted form is also registered when the value contains `'`.
- **Client:** output for one key in `default` format is the raw value plus newline. Several keys, or `json`, give a JSON object keyed by the _requested_ key spelling. `env` gives `UPPERCASED_KEY='value'` lines, sorted.
- **Client:** if `--debug-http` is set, `agenthttp.Do` dumps the full response body to the debug log before redaction is registered ([`internal/agenthttp/do.go` L63-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L63-L70)). This is purely client-side, with no server consequence.

### oidc.token

**Method and path:** `POST /jobs/{job_id}/oidc/tokens` ([`api/oidc.go` L21-L49](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc.go#L21-L49)). `{job_id}` is Rails-path-escaped as for `secrets.get`.

**Authentication:** the job token. The tests expect 401 for a wrong token, 403 for a job the token may not act for, and 404 for an unknown job ([`api/oidc_test.go` L205-L279](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc_test.go#L205-L279)).

**Request body:** JSON with `Content-Type: application/json`. All five members are `omitempty`, so an empty request is exactly `{}` followed by a newline ([`api/oidc_test.go` L100-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc_test.go#L100-L153)). See [Wire format](#oidc-token-request).

**Response:** `{"token": "<string>"}`. **Server (required):** a 2xx response MUST carry a JSON object; an undecodable body is treated as a retryable failure ([`api/undecodable_response_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go), [`clicommand/oidc_request_token_test.go` L190-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token_test.go#L190-L222)). **Client:** the token string is opaque to the agent. It is never parsed, validated or decoded, only printed, so an empty `token` in a 2xx is printed as an empty line.

**Token properties:**

- **Client:** the test fixture is an RS256 JWT ([`api/oidc_test.go` L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc_test.go#L87)). The `gcp` output format labels it `urn:ietf:params:oauth:token-type:jwt` ([`clicommand/oidc_request_token.go` L221-L239](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L221-L239)).
- **Client:** the CLI help says the token "claims the Job ID (amongst other things) and the specified audience", that the API chooses a default audience when none is given, and that a lifetime of 0 means "the API will choose a default finite lifetime" ([`clicommand/oidc_request_token.go` L54-L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L54-L102)).
- **Server (inferred):** consumers use the token with external relying parties (AWS STS, GCP workload identity federation, per the examples and the `gcp` format). The server therefore presumably issues a signed JWT (JWS compact serialisation) with `aud` equal to the requested audience (or a server default), `exp` bounded by the requested lifetime (or a finite default), `iat`, an issuer whose OIDC discovery document and JWKS are reachable by relying parties, and a claim identifying the job.
- **Server (inferred):** `subject_claim` is described as "an immutable claim to use as the token's subject (e.g. pipeline_id, cluster_id)", with a "default compound subject" otherwise ([`clicommand/oidc_request_token.go` L100-L104](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L100-L104)). The server then sets `sub` to the named claim's value.
- **Server (inferred):** `claims` adds optional claims to the token, and `aws_session_tags` names claims to also be emitted as AWS session tags. The only claim names visible in client sources or tests are `organization_id`, `pipeline_id` and `cluster_id` ([`api/oidc_test.go` L127-L152](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc_test.go#L127-L152)). The agent establishes nothing beyond those names; the upstream documentation below fills in the rest.
- **Server (inferred), from upstream documentation only** ([CLI reference](https://buildkite.com/docs/agent/cli/reference/oidc) ([source](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/agent/cli/reference/oidc.md)), [OIDC with Buildkite Pipelines](https://buildkite.com/docs/pipelines/security/oidc) ([source](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/oidc.md))). None of the following is checked or relied on by the agent. A server compatible with existing relying-party trust policies would need to match it (Q-012-04):
  - **Issuer:** `iss` is `https://agent.buildkite.com`, shared by all organisations. The discovery document is at `https://agent.buildkite.com/.well-known/openid-configuration` and the JWKS at `https://agent.buildkite.com/.well-known/jwks`.
  - **Standard claims:**
    - registered claims: `iss`, `sub`, `aud`, `exp`, `nbf`, `iat`, `jti`;
    - organisation and pipeline: `organization_id`, `organization_slug`, `pipeline_id`, `pipeline_slug`;
    - build: `build_id`, `build_number`, `build_branch`, `build_tag` (only when the build has a tag), `build_commit`, `build_source` (`ui`, `api`, `webhook`, `trigger_job` or `schedule`);
    - step and job: `step_key` (null when the step has no key), `job_id`;
    - agent: `agent_id`, `runner_environment` (`buildkite-hosted` or `self-hosted`).
  - **Default `sub`:** `organization:ORG_SLUG:pipeline:PIPELINE_SLUG:ref:REF:commit:SHA:step:STEP_KEY`. REF is `refs/tags/TAG` when the build has a tag, otherwise `refs/heads/BRANCH`. With `subject_claim`, `sub` is that claim's value alone.
  - **Allowed `subject_claim` values:** the immutable identifiers `organization_id`, `pipeline_id`, `cluster_id`, `queue_id`, `build_id`, `job_id` and `agent_id`. The chosen claim is also included in the token.
  - **Optional claims for `claims`:** `cluster_id`, `cluster_name`, `queue_id`, `queue_key`, and `agent_tag:NAME`.
  - **Default `aud`:** `https://buildkite.com/ORG_SLUG`.
  - **Lifetime:** `exp` defaults to 5 minutes after issue. No maximum is documented.
  - **`aws_session_tags`:** adds a nested claim `https://aws.amazon.com/tags` holding `principal_tags`, an object mapping each named claim to an array of strings. Numbers are rendered as strings and null as `""`. Any supported claim may be named.
- **Server (inferred):** claim truthfulness. The values asserted in the token (organization, pipeline, build, step, job, cluster and similar) are derived by the server from the job identified in the path and authenticated by the job token, not from the request body. The body only selects _which_ claims appear and the audience and lifetime. This rests on the request schema, which carries no claim values, and on the token's purpose as workload identity.

**Status codes the client distinguishes** ([`clicommand/oidc_request_token.go` L34-L49](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L34-L49), [L250-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L250-L274); tests [`clicommand/oidc_request_token_test.go` L110-L185](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token_test.go#L110-L185)):

| Status | Retried? | CLI exit | Meaning to the client |
|--------|----------|----------|-----------------------|
| 2xx, decodable | — | 0 | Token issued |
| 2xx, undecodable | yes | 1 if exhausted | Probably an intermediary |
| 400, 401, 403, 404, 410, 422 | no | 77 | "Buildkite refused the request" (for example, a disallowed audience); retrying will not help |
| 429, 5xx | yes | 1 if exhausted | Transient |
| other 4xx (408, 421, 425, 418, …) | no (`BreakOnNonRetryable`) | 1 | Treated as possibly transient for the exit status, but not retried in-process |

- **Client:** exit status 77 is a documented client contract consumed by other tools, at least `test-engine-client`. A server that wants the CLI to treat a policy refusal (audience not allowed, unknown claim, lifetime out of range) as terminal answers with one of 400, 401, 403, 404, 410 or 422. The client works with any status.
- **Server (inferred):** the server answers 422 or 400 for invalid `audience`, `lifetime`, `claims`, `aws_session_tags` or `subject_claim`, with a human-readable `message`; the test uses 422 with "audience not allowed" ([`clicommand/oidc_request_token_test.go` L110-L140](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token_test.go#L110-L140)). The client forwards the message into captured error `buildkite.oidc_token_request_failed`. The actual statuses are Q-012-05.

**Retry** ([`clicommand/oidc_request_token.go` L149-L177](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L149-L177)):

- **Client:** at most 5 attempts with `roko.Exponential(2s, 0)` and no jitter, so waits of 1, 2, 4 and 8 s. `api.BreakOnNonRetryable` stops on any non-retryable status or non-retryable transport error ([`api/retryable.go` L87-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L87-L120)).
- **Client:** on a retryable response, a `Retry-After` header parsed as decimal seconds (`time.ParseDuration(v + "s")`) that is ≥ 0 replaces the next wait. Invalid or negative values fall back to the strategy ([`clicommand/oidc_request_token_test.go` L224-L265](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token_test.go#L224-L265)). HTTP-date values are not understood.
- **Server (required):** the operation is not idempotent in effect, since each call may mint a distinct token. The server MUST accept repeated identical requests from the same job.
- **Server (inferred):** each call may return a different token; the client never compares them.

**CLI flags and validation** ([`clicommand/oidc_request_token.go` L19-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L19-L32), [L85-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L85-L144)):

| Flag | Env | Body member | Client validation |
|------|-----|-------------|-------------------|
| `--audience` | — | `audience` | none |
| `--lifetime` (int seconds) | — | `lifetime` | must be ≥ 0; 0 is omitted |
| `--job` | `BUILDKITE_JOB_ID` | path | required |
| `--claim` (repeatable) | `BUILDKITE_OIDC_TOKEN_CLAIMS` | `claims` | comma-split; elements that are empty before trimming are dropped and the rest are trimmed, so a whitespace-only element is sent as `""` ([`cliconfig/loader.go` L392-L421](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/cliconfig/loader.go#L392-L421)) |
| `--aws-session-tag` (repeatable) | `BUILDKITE_OIDC_TOKEN_AWS_SESSION_TAGS` | `aws_session_tags` | as `--claim` |
| `--subject-claim` | `BUILDKITE_OIDC_TOKEN_SUBJECT_CLAIM` | `subject_claim` | none |
| `--format` | — | — | `jwt` (default) or `gcp` |
| `--skip-redaction` | `BUILDKITE_AGENT_OIDC_REQUEST_TOKEN_SKIP_TOKEN_REDACTION` | — | — |

**Client:** the client sends no claim names on its own and does not check them against a list. Unless redaction is skipped, the token is registered with the Local Job API redactor before it is printed, and the command fails if that is impossible ([`clicommand/oidc_request_token.go` L196-L215](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/oidc_request_token.go#L196-L215)).

### repository.access_token

**Method and path:** `POST /jobs/{job_id}/repository_access_token` ([`api/repository_access_token.go` L35-L78](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L35-L78)). `{job_id}` is Rails-path-escaped; the test expects `job/id` to arrive as `/jobs/job%2Fid/repository_access_token` ([`api/repository_access_token_test.go` L15-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token_test.go#L15-L62)). The deprecated `GenerateGithubCodeAccessToken` uses the same endpoint ([L80-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L80-L84), test [L64-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token_test.go#L64-L87)).

**Authentication:** the job token. **Client:** the helper reads it from `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN`, and the endpoint from `--endpoint` / `BUILDKITE_AGENT_ENDPOINT` ([`clicommand/global.go` L33-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L33-L59)), both inherited by Git and then by the helper from the job environment. The helper deliberately offers no `--debug-http` ([`clicommand/git_credentials_helper.go` L30-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L30-L60)).

**Request body:** `{"repo_url": "https://<host>/<path>"}` (`omitempty`). See [Wire format](#repository-credential-request-and-response).

- **Client:** `repo_url` is rebuilt from Git's credential request as `url.URL{Scheme: protocol, Host: host, Path: path}.String()` ([`clicommand/git_credentials_helper.go` L170-L207](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L170-L207)). It is `https` only, has no user-info, query or fragment, and has whatever path Git sent: with or without `.git`, with any port carried in `host`. Tests show `https://github.com/acme/widgets.git`, `https://git.example.com/acme/widgets.git` and `https://acme.code.storage/team/widgets.git` ([`clicommand/git_credentials_helper_test.go` L88-L170](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper_test.go#L88-L170)).
- **Client:** the bootstrap enables `credential.useHttpPath`, so the path, and therefore the specific repository, reaches the server. The intent, stated in the source, is that the server can "choose (or not, if it's not permitted) to return a token for that repo", including repositories other than `BUILDKITE_REPO` that a step clones ([`internal/job/checkout_ssh.go` L15-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_ssh.go#L15-L37)).

**Response:** `{"token": "<string>", "username": "<string>"?}` ([`api/repository_access_token.go` L16-L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L16-L19)).

- **Server (required):** a 2xx response MUST include a non-empty `token`. The helper treats an empty or missing token as failure and makes Git fail ([`clicommand/git_credentials_helper.go` L100-L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L100-L102)).
- **Server (required):** `token` and `username` MUST NOT contain CR, LF or NUL. The helper rejects such responses to prevent credential-protocol line injection ([L107-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L107-L109)).
- **Client:** `username` defaults to `token` when absent or empty. A provider-specific username is passed through, for example `t` in the Code Storage test case.
- **Server (inferred):** the token is presumably scoped to the named repository and to read access, and short-lived. The helper fetches a fresh token on every Git `get` and never caches it, so the server receives one call per Git HTTPS authentication within a job. Lifetime and scope are not visible to the client (Q-012-07).
- **Server (inferred):** for a `repo_url` the job may not access, or a provider the server does not support, the server answers with a non-retryable 4xx and a `message`. The helper's comment says "Buildkite's response explains a refusal, such as an unsupported provider" ([L94-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L94-L99)). The exact statuses are Q-012-06.

**Retry** ([`api/repository_access_token.go` L44-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L44-L72)):

- **Client:** at most 3 attempts, a constant 5 s apart. This retry loop lives in the `api` package itself, unlike the other two operations.
- **Client:** with a response, 429 and ≥ 500 are retried and any other status breaks. That includes a 2xx with an undecodable body, which is _not_ retried here, unlike `oidc.token`. Without a response (any transport error), the request is retried unconditionally; `IsRetryableError` is not consulted.
- **Client:** `Retry-After` on a retryable response, parsed as `time.ParseDuration(v + "s")`, replaces the next wait. Negative values are not filtered, so the next attempt starts immediately: roko fires a negative interval at once (see [BK-AGENT-014](014-error-handling-and-reliability.md)). Unit-suffixed values parse unexpectedly (`"5m"` becomes `5ms`). HTTP-dates are ignored. The test uses `Retry-After: 0` on a 503 and expects 2 attempts, with the second carrying the same `repo_url`.
- **Server (required):** the operation MUST be safe to repeat with the same body.

**The credential helper as a Git helper** ([`clicommand/git_credentials_helper.go` L61-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/git_credentials_helper.go#L61-L163)):

- **Client:** Git runs `'<agent path>' git-credentials-helper <action>` through a shell, because the helper is configured with a leading `!` ([`internal/job/checkout_ssh.go` L39-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_ssh.go#L39-L45)). Only `get` does anything; `store` and `erase` exit 0 silently.
- **Client:** the helper reads all of stdin and extracts `protocol=`, `host=` and `path=` lines. All three must be present and `protocol` must be `https`.
- **Client:** on success, it registers the token with the Local Job API redactor when `BUILDKITE_AGENT_JOB_API_SOCKET` or `BUILDKITE_AGENT_JOB_API_TOKEN` is set, with a 2 s timeout. It then writes to stdout:

  ```text
  username=<username or "token">
  password=<token>

  ```

  If registration fails, the helper fails closed only when `BUILDKITE_CAPTURE_GIT_ERRORS` or `BUILDKITE_CAPTURE_AGENT_ERRORS` is `true`; otherwise it warns and continues.
- **Client:** on any failure, it writes `username=fail`, `password=fail` and a blank line, exits 1, and captures `buildkite.repository_credentials_failed`, quoting the server's error text when there is one. This guarantees that Git authentication fails rather than prompting.

**When the helper is configured** (call sites):

1. **Managed repository credentials.** If job environment `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS` or `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS` equals `"true"`, the executor runs `git config --global credential.useHttpPath true` and `git config --global credential.helper '!<agent> git-credentials-helper'` before `setUp`, so environment hooks can already clone ([`internal/job/executor.go` L272-L305](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L272-L305), [L408-L454](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L408-L454); test [`internal/job/executor_test.go` L252-L283](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor_test.go#L252-L283)). Each flag may also install the rewrite `url.https://github.com/.insteadOf git@github.com:`:
   - The legacy GitHub App flag installs it unconditionally and also disables SSH keyscan (`e.SSHKeyscan = false`, [`internal/job/executor.go` L432-L437](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L432-L437)).
   - The provider-neutral flag alone adds it only when `BUILDKITE_REPO` starts with `git@github.com:`. This is re-evaluated after `setUp` and again before checkout, and once enabled it stays enabled for the job. This path records `skipRepositorySSHKeyscan`, but no non-test code reads that field at the baseline, so it does not change keyscan behaviour ([`internal/job/checkout.go` L58-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout.go#L58-L65)).

   No agent code sets either variable; both arrive only in the job environment from the control plane, which the integration tests model ([`agent/integration/config_allowlisting_integration_test.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/config_allowlisting_integration_test.go)). **Server (inferred):** the control plane sets one of these when it has repository access configured for the pipeline (for example a GitHub App or another provider integration), so it can answer `repository.access_token` for the pipeline's repository (Q-012-08).
2. **Backend-provided remote mirror.** Every Git command against `BUILDKITE_GIT_REMOTE_MIRROR_URL` carries `-c credential.useHttpPath=true`, `-c credential.helper=` (clearing other helpers), `-c credential.helper=!<agent> git-credentials-helper`, `-c http.extraHeader=` and `-c protocol.version=2`, regardless of the gates above. The bulk clone variant adds `http.lowSpeedLimit` and `http.lowSpeedTime` ([`internal/job/checkout_remote_mirror.go` L253-L269](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_remote_mirror.go#L253-L269), [L296-L304](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_remote_mirror.go#L296-L304); on-host mirror clone [`internal/job/checkout_mirror.go` L379-L404](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_mirror.go#L379-L404)). If the mirror host challenges, `repository.access_token` is called with the _mirror_ URL as `repo_url`. **Server (inferred):** a control plane that supplies a remote mirror URL requiring authentication would need to issue credentials for that URL, or the mirror attempt fails. A failure falls back to the canonical repository. The mirror URL's provenance and the remote-mirror protocol are outside this document.
3. **Origin CloneKit.** See [`checkout.clonekit.manifest`](#checkoutclonekitmanifest).

### checkout.clonekit.manifest

**Kind:** external-http. **Client:** the target host is hard-coded as `origin.cursor.com`, a third-party Git host, not the Buildkite control plane ([`internal/job/checkout_origin_clonekit.go` L42-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L42-L63)). It is documented here only because its credential comes from [`repository.access_token`](#repositoryaccess_token).

**Gates:**

- **Client:** the `origin-clonekit` experiment must be enabled ([`internal/experiments/experiments.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L29)). The job runner sets `BUILDKITE_AGENT_EXPERIMENT` for the bootstrap from the agent's own enabled experiments ([`agent/job_runner.go` L746](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L746)), so the operator enables it, not the control plane.
- **Client:** only the first checkout attempt is eligible.
- **Client:** git mirrors must be in use (`BUILDKITE_GIT_MIRRORS_PATH` set) with mirror updates not skipped, and the repository must not have been rewritten by a hook.
- **Client:** there must be no existing checkout, and the mirror clone flags must be empty or exactly `-v`.
- **Client:** the source URL is the backend-provided remote mirror URL if there is one, else `BUILDKITE_REPO`. It must be `https://origin.cursor.com/` followed by an optional `git/`, then `owner/repo.git` matching `^/(git/)?[A-Za-z0-9_][A-Za-z0-9_.-]*/[A-Za-z0-9_][A-Za-z0-9_.-]*\.git$`, with no user-info, query, fragment or escaped path.
- **Client:** the only caller of the eligibility check is `defaultCheckoutPhase` ([`internal/job/checkout.go` L382-L383](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout.go#L382-L383)), so submodules and custom checkout hooks never use CloneKit.
- **Client:** the whole seed has a 30 s budget ([`internal/job/checkout_mirror.go` L468-L513](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_mirror.go#L468-L513)). [EXPERIMENTS.md L75-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/EXPERIMENTS.md#L75-L101) states the same. That budget includes `git credential fill`, so the helper's `repository.access_token` retries (up to two 5 s waits) are spent inside the 30 s ([`internal/job/checkout_origin_clonekit.go` L73-L77](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L73-L77), [`internal/job/checkout_mirror.go` L471-L475](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_mirror.go#L471-L475)).

**Credentials:**

- **Client:** the agent runs `git credential fill` with the remote-mirror flags, so the only helper is the agent's. Input is `protocol=https`, `host=origin.cursor.com` and `path=<path without leading slash>` ([`internal/job/checkout_origin_clonekit.go` L68-L89](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L68-L89); integration test [`internal/job/integration/checkout_origin_clonekit_integration_test.go` L10-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/integration/checkout_origin_clonekit_integration_test.go#L10-L45)). That produces one `repository.access_token` call with `repo_url = https://origin.cursor.com/<path>`.
- **Client:** if the returned username or password is empty, or both are `fail`, the attempt is abandoned at stage `credentials`. SSH authentication is not supported.
- **Server (inferred):** for this experiment to work against managed credentials, the control plane's `repository.access_token` would have to return a token (and, where needed, a username) that `origin.cursor.com` accepts as HTTP Basic credentials. Whether a Buildkite-compatible control plane must support Origin as a provider is Q-012-09.

**Request:** `GET {source}/clone-kit` with `Authorization: Basic base64(username:password)`. Redirects are not followed: a 3xx is a failure ([`internal/job/checkout_origin_clonekit.go` L90-L97](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L90-L97), [L189-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L189-L222)).

**Response handling** (test [`internal/job/checkout_origin_clonekit_test.go` L301-L346](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit_test.go#L301-L346)):

- 404 or 410 means a miss, outcome `miss`.
- Any other non-200 is rejected.
- The body is limited to 1 MiB.
- The body must be valid JSON with no duplicate keys at any depth, compared case-insensitively, up to depth 64 ([L224-L256](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L224-L256)).
- Unknown members are tolerated.
- The manifest must then validate as described in [Wire format](#clonekit-manifest).
- Every failure falls back to canonical `git clone --mirror` within the same attempt, unless the parent context was cancelled. Errors are URL- and credential-free.

### checkout.clonekit.file

**Kind:** external-http. **Client:** for each of the three manifest files, the agent issues `GET file.url` with `Accept-Encoding: identity` and **no** `Authorization` header (test [`internal/job/checkout_origin_clonekit_test.go` L181-L220](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit_test.go#L181-L220)), without following redirects ([`internal/job/checkout_origin_clonekit.go` L314-L370](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L314-L370)).

- **Client:** `idx` and `rev` are fetched in one request, and so is a pack under 64 MiB; each expects `200` with `Content-Length` equal to `size`. A larger pack is split into `min(32, size / 8 MiB)` contiguous ranges, fetched concurrently ([L307-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L307-L312)). Each range expects `206`, an exact `Content-Length` and `Content-Range: bytes S-E/size`.
- **Client:** a `Content-Encoding` other than empty or `identity` is rejected, as are surplus bytes.
- **Client:** afterwards the agent verifies SHA-256. The pack is checked per chunk against `pack_chunks` when present, otherwise as a whole file; `idx` and `rev` are checked whole ([L372-L409](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L372-L409)).
- **Client:** it then installs the files as `objects/pack/pack-<id>.{pack,idx,rev}`, checks that `tip_commit` exists, runs `git fsck --connectivity-only`, pins it under `refs/buildkite-agent/origin-clonekit/anchor`, and configures `remote.origin.url` as the canonical repository ([L109-L164](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L109-L164)).
- **Server (inferred):** file URLs are self-authorising, for example presigned. The agent sends no credential, and the test asserts that `Authorization` is absent.

## Wire format

### Secret response

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `key` | string | always (server convention) | Ignored by the client |
| `value` | string | always | The secret; consumed verbatim, may contain newlines; a missing member decodes as `""` |
| `uuid` | string | always (server convention) | Ignored by the client |

Unknown members are ignored (`encoding/json` default).

```json
{"key":"DATABASE_URL","value":"postgres://user:pass@host:5432/db","uuid":"0190a4c2-6f0e-7c55-9d1b-2f1c3c2b9a10"}
```

Error body, any non-2xx:

```json
{"message":"Secret not found or access denied"}
```

### Step secrets in the job payload

`step.secrets` in the job payload ([BK-AGENT-006](006-job-acquisition.md)) may take any of these forms:

```json
["DEPLOY_KEY", "NPM_TOKEN"]
```

```json
[{"key": "DEPLOY_KEY", "environment_variable": "BUILDKITE_GIT_SSH_KEY"}, {"key": "AUDIT_ONLY"}]
```

```json
{"BUILDKITE_GIT_SSH_KEY": "DEPLOY_KEY"}
```

In the string form, the environment variable defaults to the key. In the object form, `environment_variable` is optional; when it is absent, the value is fetched and redacted but not exported. The job runner normalises every form to the object array for `BUILDKITE_SECRETS_CONFIG`.

### OIDC token request

| JSON name | Type | Presence | Default | Notes |
|-----------|------|----------|---------|-------|
| `audience` | string | omitted when empty | server default | |
| `lifetime` | integer (seconds) | omitted when 0 | server default, finite | Client rejects negative values |
| `claims` | array of strings | omitted when empty | none | Optional claim names to include |
| `aws_session_tags` | array of strings | omitted when empty | none | Claim names to also emit as AWS session tags |
| `subject_claim` | string | omitted when empty | compound subject | Claim to use as `sub` |

The body is encoded with `json.Encoder`, so it ends with a newline. Examples taken from the tests:

```json
{}
```

```json
{"audience":"sts.amazonaws.com","lifetime":600,"claims":["organization_id","pipeline_id"],"aws_session_tags":["organization_id","pipeline_id"],"subject_claim":"cluster_id"}
```

Response (illustrative token):

```json
{"token":"<header>.<claims>.<signature>"}
```

### Repository credential request and response

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `repo_url` (request) | string | always from the helper (`omitempty` in the type) | `https://host[:port]/path`, as Git reported it |
| `token` (response) | string | required non-empty | No CR, LF or NUL |
| `username` (response) | string | optional | Defaults to `token` on the client; no CR, LF or NUL |

```json
{"repo_url":"https://git.example.com/acme/widgets.git"}
```

```json
{"token":"ghs_xxxxxxxxxxxxxxxxxxxx"}
```

```json
{"token":"<provider JWT>","username":"t"}
```

### CloneKit manifest

These are the validation rules in `cloneKitManifest.validate` ([`internal/job/checkout_origin_clonekit.go` L167-L187](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L167-L187), [L263-L305](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L263-L305); test [`internal/job/checkout_origin_clonekit_test.go` L32-L81](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit_test.go#L32-L81)):

| JSON name | Type | Rule |
|-----------|------|------|
| `version` | integer | must be `1` |
| `repo_id` | string | canonical lowercase UUID, not nil |
| `tip_commit` | string | 40 lowercase hex characters |
| `files` | array | exactly 3 entries, names `pack`, `idx`, `rev`, each once |
| `files[].name` | string | must equal the extension in `path` |
| `files[].path` | string | `objects/pack/pack-<40 hex>.<name>`; same pack ID in all three |
| `files[].url` | string | absolute `https` URL with a host, no user-info, no fragment |
| `files[].size` | integer | > 0; ≤ 64 GiB for `pack`, ≤ 4 GiB otherwise |
| `files[].sha256` | string | 64 lowercase hex characters |
| `pack_chunks` | object or null | optional |
| `pack_chunks.chunk_size` | integer | > 0, ≤ 64 GiB |
| `pack_chunks.sha256s` | array of strings | count = `ceil(pack.size / chunk_size)`, each 64 lowercase hex characters |

```json
{
  "version": 1,
  "repo_id": "123e4567-e89b-12d3-a456-426614174000",
  "tip_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "files": [
    {"name": "pack", "path": "objects/pack/pack-0123456789abcdef0123456789abcdef01234567.pack", "url": "https://objects.example/pack", "size": 1, "sha256": "<64 hex>"},
    {"name": "idx", "path": "objects/pack/pack-0123456789abcdef0123456789abcdef01234567.idx", "url": "https://objects.example/idx", "size": 1, "sha256": "<64 hex>"},
    {"name": "rev", "path": "objects/pack/pack-0123456789abcdef0123456789abcdef01234567.rev", "url": "https://objects.example/rev", "size": 1, "sha256": "<64 hex>"}
  ],
  "pack_chunks": {"chunk_size": 1, "sha256s": ["<64 hex>"]}
}
```

## Configuration and gates

| Name | Where set | Effect |
|------|-----------|--------|
| `step.secrets` (job payload) → `BUILDKITE_SECRETS_CONFIG` | control plane → job runner | Enables bootstrap `secrets.get` and env injection |
| `BUILDKITE_AGENT_ACCESS_TOKEN`, `BUILDKITE_AGENT_ENDPOINT` | job runner | Credential and endpoint for all three operations |
| `BUILDKITE_JOB_ID` | job env | Default `--job` / `--job-id` |
| `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS` | job env (control plane) | `"true"` installs the Git credential helper; GitHub SSH→HTTPS rewrite only for `git@github.com:` repositories |
| `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS` | job env (control plane) | Legacy: `"true"` installs the helper, rewrites GitHub SSH→HTTPS unconditionally, disables keyscan |
| `BUILDKITE_GIT_REMOTE_MIRROR_URL` | job env (control plane), filtered by `--allowed-repositories` ([`agent/job_runner.go` L461-L472](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L461-L472), [`env/protected.go` L43-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/env/protected.go#L43-L45)) | Mirror fetches always use the agent helper; also a CloneKit source |
| `origin-clonekit` experiment | agent configuration | Enables CloneKit seeding |
| `BUILDKITE_AGENT_SECRET_GET_FORMAT`, `BUILDKITE_AGENT_SECRET_GET_SKIP_SECRET_REDACTION` | job env | `secret get` output and redaction |
| `BUILDKITE_OIDC_TOKEN_CLAIMS`, `BUILDKITE_OIDC_TOKEN_AWS_SESSION_TAGS`, `BUILDKITE_OIDC_TOKEN_SUBJECT_CLAIM`, `BUILDKITE_AGENT_OIDC_REQUEST_TOKEN_SKIP_TOKEN_REDACTION` | job env | `oidc request-token` defaults |
| `BUILDKITE_CAPTURE_AGENT_ERRORS`, `BUILDKITE_CAPTURE_GIT_ERRORS`, `BUILDKITE_AGENT_JOB_API_CAPTURE_ERROR` | job env | Whether failures here become captured errors ([`clicommand/capture_agent_error.go` L15-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/capture_agent_error.go#L15-L35)); the helper fails closed on redaction failure when capture is on |
| `BUILDKITE_PROTECT_DANGEROUS_GIT_ENVIRONMENT_VARIABLES`, `--protected-environment-variables`, `BUILDKITE_CHECKOUT_OVERRIDE_MODE` | agent / job env | Which `environment_variable` targets a secret may not set |

## Open questions

- **Q-012-01:** Does the server match secret `key` case-insensitively? The `secret get` help says keys are case-insensitive, but the client sends the key unchanged, so it can only be true server-side.
- **Q-012-02:** For a secret that exists but is not available to the job's pipeline or cluster, does the server answer 403 or 404, and does it distinguish this from a non-existent key? The client treats both alike; the test messages suggest a single 404 "not found or access denied".
- **Q-012-03:** What is `uuid` in the secret response, and is `key` echoed as requested or in canonical case? The client consumes neither.
- **Q-012-04:** The OIDC token's issuer, claims, default `sub`, allowed `subject_claim` values, optional claims, session-tag encoding, default audience and default lifetime are documented upstream ([CLI reference](https://buildkite.com/docs/agent/cli/reference/oidc) ([source](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/agent/cli/reference/oidc.md)), [OIDC with Buildkite Pipelines](https://buildkite.com/docs/pipelines/security/oidc) ([source](https://github.com/buildkite/docs/blob/b116c8fd9f9beabcaf21ae151302f5654a9910df/pages/pipelines/security/oidc.md))) but not established by the agent; they are recorded above as Server (inferred). Still open: the maximum lifetime; whether a compatible server must reuse the documented claim names and `sub` format, given that relying-party trust policies are written against them; and how the server rejects an unknown claim or `subject_claim` value (see Q-012-05).
- **Q-012-05:** Which statuses and messages does the server use for invalid `claims`, `aws_session_tags`, `subject_claim` or `lifetime`? Each status determines whether the CLI exits 77 or 1.
- **Q-012-06:** How does the server match `repo_url` against the pipeline's repository? This covers `.git` suffix, trailing slash, host case and ports. Which statuses signal "not permitted" and "unsupported provider"?
- **Q-012-07:** What are the lifetime and scope of tokens returned by `repository.access_token`, and is there server-side rate limiting, given that one call is made per Git authentication?
- **Q-012-08:** Under what conditions does the control plane set `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS` or `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS` in the job environment? Can both be sent together, and is the legacy flag still emitted?
- **Q-012-09:** Must a compatible control plane issue `repository.access_token` credentials that `origin.cursor.com` accepts for the `origin-clonekit` experiment, or is Origin support specific to Buildkite's hosted backend?
- **Q-012-10:** Closed. A negative `Retry-After` on `repository.access_token` makes the next attempt immediate, and a unit-suffixed value is misread (`"5m"` becomes 5 ms); both are client facts, stated under [repository.access_token](#repositoryaccess_token) and in [BK-AGENT-014](014-error-handling-and-reliability.md). No server-side question remains beyond sending plain non-negative integer seconds.
- **Q-012-11:** Since `secret get` can request any key at runtime, which policy authorises a key: the job's pipeline and cluster, the step's declared `secrets`, or both? The client evidence rules out "declared keys only" for `secret get` but cannot say more.
