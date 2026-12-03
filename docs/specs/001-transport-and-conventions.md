---
id: BK-AGENT-001
title: Transport and Conventions
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/client.go
    - api/client_test.go
    - api/client_internal_test.go
    - api/client_private_test.go
    - api/api_internal_test.go
    - api/undecodable_response_test.go
    - api/retryable.go
    - api/pings_streaming.go
    - api/pings_streaming_test.go
    - api/chunks.go
    - api/cache.go
    - api/artifacts.go
    - api/jobs.go
    - api/pipelines.go
    - api/secrets.go
    - api/annotations.go
    - api/builds.go
    - api/steps.go
    - api/meta_data.go
    - api/oidc.go
    - api/captured_errors.go
    - api/repository_access_token.go
    - api/proto/gen/agentedgev1connect/agentedge.connect.go
    - internal/agenthttp/auth.go
    - internal/agenthttp/client.go
    - internal/agenthttp/do.go
    - internal/bkgql/client.go
    - internal/job/api.go
    - internal/job/executor.go
    - version/version.go
    - version/VERSION
    - clicommand/global.go
    - clicommand/agent_start.go
    - cliconfig/loader.go
    - core/client.go
    - core/controller.go
    - agent/agent_worker_ping.go
    - agent/job_runner.go
    - agent/pipeline_uploader.go
    - internal/job/plugin_zip.go
    - internal/artifact/downloader.go
    - go.mod
related:
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-005
  - BK-AGENT-006
  - BK-AGENT-008
  - BK-AGENT-009
  - BK-AGENT-010
  - BK-AGENT-013
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-001: Transport and Conventions

## Summary

This specification describes the HTTP contract shared by every control-plane call the Buildkite agent makes: where requests go, how URLs are built, which headers are sent, how bodies are encoded, how responses and errors are interpreted, and the transport settings (timeouts, HTTP/2, TLS, proxies, diagnostics) underneath. It owns no operations; every operation-level specification relies on it.

The contract is unconditional. Every agent process that talks to the control plane builds an `api.Client` ([`api/client.go` L86-L123](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L86-L123)) — the long-running `buildkite-agent start` process, every job-side subcommand (`annotate`, `artifact`, `meta-data`, `pipeline upload`, `cache`, `secret get`, and others) via `loadAPIClientConfig` ([`clicommand/global.go` L599-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L631)), the job executor (bootstrap) for captured errors, promised failures and secrets ([`internal/job/api.go` L114-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L114-L144), [`internal/job/executor.go` L1207-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1207-L1212)), and the embeddable `core` controller ([`core/controller.go` L22-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L22-L46)).

There are four request paths through the client, and they differ in which conventions they apply:

| Path | Builder | Used by | Response handling |
|------|---------|---------|-------------------|
| JSON | `newRequest` | almost every REST operation | `doRequest`: 2xx check, JSON decode |
| Raw body | `newFormRequest` | log chunk upload only ([BK-AGENT-008](008-job-logs.md)) | `doRequest` |
| Cache | `newRequest` | cache registry ([BK-AGENT-013](013-cache.md)) | `cacheDo`: no 2xx check |
| Streaming | ConnectRPC client | streaming pings ([BK-AGENT-005](005-dispatch-streaming.md)) | ConnectRPC/gRPC framing |

Credential identity and lifecycle (registration token, access token, job token), and the rules for rotating the endpoint and server-specified headers, belong to [BK-AGENT-002](002-authentication-and-credentials.md). The retry classification belongs to [BK-AGENT-014](014-error-handling-and-reliability.md). Both are summarised here only as far as the transport needs them.

## Interaction sequences

### A JSON request

```mermaid
sequenceDiagram
    participant Caller as API method (e.g. Ping)
    participant NR as newRequest
    participant Do as agenthttp.Do
    participant Auth as authenticatedTransport
    participant T as http.Transport (cached)
    participant S as Server

    Caller->>NR: method, relative path, body, extra headers
    NR->>NR: URL = joinURLPath(endpoint, path)
    NR->>NR: JSON-encode body (or empty)
    NR->>NR: add User-Agent, Buildkite-Timeout-Milliseconds,<br/>server-specified Buildkite-*, extras, Accept, Content-Type
    Caller->>Do: request
    opt --debug-http
        Do->>Do: dump request (no Authorization)
    end
    Do->>Auth: client.Do (60 s client timeout)
    Auth->>Auth: clone, set Authorization: Token <token>
    Auth->>T: RoundTrip (adds Accept-Encoding: gzip)
    T->>S: HTTP/2 (ALPN h2) or HTTP/1.1
    S-->>T: response
    T-->>Do: response (gzip transparently decoded)
    opt --debug-http
        Do->>Do: dump full response, body included
    end
    Do-->>Caller: response
    alt status 2xx
        Caller->>Caller: decode JSON into target (if any)
        alt decode fails (incl. empty body)
            Caller->>Caller: UndecodableResponseError (retryable)
        end
    else status outside 2xx
        Caller->>Caller: ErrorResponse{message or non-JSON snippet}
    end
    Caller->>Caller: drain and close body
```

### Endpoint and header rotation

The agent starts with the configured endpoint and the registration token. The registration response may supply a new endpoint, the access token and a set of `Buildkite-*` request headers. Polling pings may supply a new endpoint and new headers, and streaming ping messages may supply new headers. The sequences for these rotations are in [BK-AGENT-002](002-authentication-and-credentials.md#interaction-sequences). This specification covers only how the current endpoint and header set shape each request.

## State machines

The transport's only state is each client's set of server-specified request headers. Its state machine is owned by [BK-AGENT-002](002-authentication-and-credentials.md#server-specified-request-header-set-held-by-one-apiclient).

## Operations

This specification owns no operations. Its coverage manifest contribution is an empty list.

## Base endpoint

### Default and configuration

- **Client:** the default endpoint is `https://agent-edge.buildkite.com/v3`, defined both in the `api` package ([`api/client.go` L27-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L27-L29)) and as the `--endpoint` flag default ([`clicommand/global.go` L28-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L28-L31)). `api.NewClient` substitutes it when `Config.Endpoint` is empty ([`api/client.go` L88-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L88-L90)).
- **Client:** the endpoint is set by `--endpoint` or `BUILDKITE_AGENT_ENDPOINT` ([`clicommand/global.go` L48-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L48-L53)) for `start` ([`clicommand/agent_start.go` L230-L234](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L230-L234), [L805-L809](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L805-L809)) and for every subcommand that embeds `APIConfig` ([`clicommand/global.go` L409-L415](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L409-L415), [L440-L448](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L440-L448)). The configuration file key is the flag name, `endpoint`; a flag or environment variable that is set overrides the file, and the file overrides the default ([`cliconfig/loader.go` L225-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/cliconfig/loader.go#L225-L258)).
- **Client:** `start` logs `Connecting to custom endpoint …`, with URL credentials redacted, when the endpoint differs from the default ([`clicommand/agent_start.go` L1231-L1233](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1231-L1233)).
- **Client:** jobs inherit the endpoint of the agent's current client, not the configured one: the job runner exports `BUILDKITE_AGENT_ENDPOINT`, `BUILDKITE_AGENT_ACCESS_TOKEN` and `BUILDKITE_NO_HTTP2` from `apiClient.Config()` into the job environment ([`agent/job_runner.go` L636-L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L640)) and into the pre-bootstrap hook environment ([L1058-L1063](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1058-L1063)). The values are written once, when the job's environment is built at job start ([`agent/job_runner.go` L636-L651](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L651)). Job-side subcommands and the executor therefore use the endpoint the server had assigned by then; a rotation during the job does not reach processes already running. The job runner's client carries the job token where the server supplied one ([`agent/job_runner.go` L191-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L197)); see [BK-AGENT-002](002-authentication-and-credentials.md).

### Replacement by register and ping responses

- **Client:** after registration the agent continues with a client whose token is `access_token` and whose endpoint is the response's `endpoint`, if non-empty ([`api/client.go` L176-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L176-L195)). A polling ping with a different, non-empty `endpoint` is adopted only after a test ping to it succeeds ([`agent/agent_worker_ping.go` L251-L267](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L267)). Ordering, failure handling and credential consequences are owned by [BK-AGENT-002](002-authentication-and-credentials.md#endpoint-rotation).

### URL construction

- **Client:** every REST URL is `joinURLPath(endpoint, path)`: the endpoint with trailing `/` removed, a single `/`, and the relative path with leading `/` removed ([`api/client.go` L547-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L547-L549)). The join is plain string concatenation, not RFC 3986 reference resolution, so the endpoint's path prefix (`/v3` by default) is always kept, and whether the endpoint ends in `/` makes no difference. The `Config.Endpoint` comment asking for a trailing slash ([`api/client.go` L37-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L37-L39)) is therefore not load-bearing.
- **Client:** because the join is string concatenation, a relative path may carry its own query string. Log chunk upload and pipeline upload do this (`jobs/{id}/chunks?sequence=…&offset=…&size=…`, [`api/chunks.go` L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L35); `jobs/{id}/pipelines?async=true`, [`api/pipelines.go` L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L31)).
- **Server (required):** the REST API MUST be reachable under the endpoint's path prefix. A server that hands out an `endpoint` in register or ping responses MUST serve every operation under that prefix, because the agent applies the same relative paths to whatever endpoint it holds.

### Path segment escaping

- **Client:** identifiers interpolated into REST paths go through `railsPathEscape`: Go's `url.PathEscape`, then every `.` replaced by `%2E` ([`api/client.go` L551-L554](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551-L554)). The test pins the result: `path.segment/containing#various?characters%lol` becomes `path%2Esegment%2Fcontaining%23various%3Fcharacters%25lol` ([`api/client_internal_test.go` L5-L12](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_internal_test.go#L5-L12)).
- **Client (observed in a local experiment):** in [E1](#local-experiments), the escaped form reaches the wire intact: `AcquireJob` for job ID `job.with.dots/x` is sent as `PUT /v9/jobs/job%2Ewith%2Edots%2Fx/acquire` (`/v9` being the endpoint the experiment's registration response assigned).
- **Client:** the escape is applied to job IDs, build IDs, step IDs or keys, annotation contexts, pipeline-upload UUIDs and meta-data scope IDs (call sites: [`api/jobs.go` L68-L212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L68-L212), [`api/annotations.go` L21-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/annotations.go#L21-L33), [`api/artifacts.go` L129-L162](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L129-L162), [`api/builds.go` L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/builds.go#L14), [`api/steps.go` L21-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/steps.go#L21-L70), [`api/meta_data.go` L28-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/meta_data.go#L28-L101), [`api/pipelines.go` L31-L47](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L31-L47), [`api/oidc.go` L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/oidc.go#L36), [`api/secrets.go` L24](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/secrets.go#L24), [`api/captured_errors.go` L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/captured_errors.go#L20), [`api/repository_access_token.go` L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L37), [`api/chunks.go` L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L35)). The source comment gives the reason: "Rails doesn't accept dots in some path segments" ([`api/client.go` L551](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L551)).
- **Client:** cache registry paths use `cachePath`, which applies `url.PathEscape` without the dot rule, so dots in a registry name are sent literally ([`api/cache.go` L386-L393](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L386-L393)). Cache paths also begin with `/`, which `joinURLPath` strips.
- **Server (required):** for path parameters whose values can contain `.` or `/` (annotation contexts and step keys are user-supplied; other identifiers are server-issued), the server MUST route on the percent-encoded path, treating `%2F` inside a segment as data rather than a separator, and MUST percent-decode the segment, including `%2E`, to recover the value.

### Query encoding

- **Client:** structured query parameters use `addOptions`, which encodes a struct with `github.com/google/go-querystring` (v1.2.0 at the baseline) and replaces the URL's query with the result; a nil pointer leaves the URL unchanged ([`api/client.go` L525-L545](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L525-L545)). The result comes from Go's [`url.Values.Encode`](https://pkg.go.dev/net/url#Values.Encode): keys sorted, form encoding (space as `+`). Its only caller is artifact search ([`api/artifacts.go` L99-L105](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L99-L105), [L160-L180](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/artifacts.go#L160-L180)), whose fields all carry `omitempty`, so empty strings and `false` booleans are omitted and `true` is sent as `true`. The parameters themselves belong to [BK-AGENT-009](009-artifacts.md).
- **Client (observed in a local experiment):** in [E1](#local-experiments), `SearchArtifacts` with `Query: "a b/*.txt"` and `IncludeRetriedJobs: true` is sent as `?include_retried_jobs=true&query=a+b%2F%2A.txt`.
- **Client:** other query strings are formatted by hand into the path with `fmt.Sprintf` and are not escaped (numeric chunk parameters, the literal `async=true`).

### Streaming base URL

- **Client:** the streaming client parses the REST endpoint and replaces its path with `/` ([`api/pings_streaming.go` L33-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L33-L39)). The generated ConnectRPC client trims trailing `/` and appends the procedure path ([`api/proto/gen/agentedgev1connect/agentedge.connect.go` L38](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/gen/agentedgev1connect/agentedge.connect.go#L38), [L53-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/gen/agentedgev1connect/agentedge.connect.go#L53-L62)). For the default endpoint the RPC URL is `https://agent-edge.buildkite.com/agentedge.v1.AgentEdgeService/StreamPings`.
- **Server (required):** a server offering streaming pings MUST serve the RPC at the origin root of whatever endpoint the agent currently holds, regardless of the REST path prefix. Whether an assigned endpoint can differ in host or path from the configured one is `Q-001-06`. The RPC itself is owned by [BK-AGENT-005](005-dispatch-streaming.md).

## Request headers

### Construction order for JSON requests

`newRequest` builds headers in this order, using `Header.Add` throughout ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)):

1. `User-Agent: <Config.UserAgent>` (L275).
2. `Buildkite-Timeout-Milliseconds: <ms>`, only if the request context has a deadline and more than 0 ms remain (L277-L284).
3. Each server-specified header from the client's current set (L286-L291).
4. Each per-call extra header (L293-L295).
5. `Accept: application/json` (L297).
6. `Content-Type: application/json`, only when the body argument is non-nil (L298-L300).

Then, at send time:

7. `Authorization`, set (not added) by `authenticatedTransport` on a clone of the request in every round trip ([`internal/agenthttp/auth.go` L54-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L54-L60)).
8. `Host`, `Content-Length` and `Accept-Encoding: gzip`, added by Go's `net/http` transport. Go asks for gzip and decompresses the response transparently when the caller has not set `Accept-Encoding` ([`net/http.Transport.DisableCompression`](https://pkg.go.dev/net/http#Transport)). That applies to the JSON, raw-body and cache paths; the streaming path sets `Accept-Encoding: identity` itself (see [Which paths skip which headers](#which-paths-skip-which-headers)).

**Client:** because steps 1–6 use `Add`, nothing overrides anything else. A name supplied by more than one source is sent with several values, in the order above. A server-specified `Buildkite-Timeout-Milliseconds` would likewise sit alongside the computed one. `Authorization` is the exception: the transport's `Set` replaces any `Authorization` value from steps 1–6.

**Client (observed in a local experiment):** in [E1](#local-experiments), passing an extra header `Accept: text/plain` to `AcquireJob` put `Accept: text/plain` followed by `Accept: application/json` on the wire.

### `User-Agent`

- **Client:** `version.UserAgent()` produces `buildkite-agent/<version>.<build number> (<GOOS>; <GOARCH>)` ([`version/version.go` L74-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L74-L84)). The version comes from the embedded [`version/VERSION`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/VERSION) file (`4.15.0` at the baseline). The build number is injected at link time by the release build and defaults to `x` ([`version/version.go` L14-L21](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L14-L21)). Example: `buildkite-agent/4.15.0.x (linux; amd64)`.
- **Client:** `loadAPIClientConfig` sets it for `start` and every job-side subcommand ([`clicommand/global.go` L599-L602](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L602)); the executor sets it for captured-error and promised-failure clients ([`internal/job/api.go` L115-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L115-L120), [L139-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L139-L144)); the `core` controller defaults to it ([`core/controller.go` L25-L33](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L25-L33)).
- **Client:** when `Config.UserAgent` is empty, `NewClient` uses `buildkite-agent/api` ([`api/client.go` L27-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L27-L29), [L92-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L92-L94)). This happens in production: the executor's secrets client sets no `UserAgent` ([`internal/job/executor.go` L1207-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1207-L1212)), so job secret fetches during bootstrap carry `User-Agent: buildkite-agent/api`. That client also omits `DisableHTTP2`, so it ignores `BUILDKITE_NO_HTTP2`.
- **Client:** streaming requests force the same `Config.UserAgent`, overriding ConnectRPC's own ([`api/pings_streaming.go` L18-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L18-L27); test [`api/pings_streaming_test.go` L66-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L66-L100)).
- **Client:** the agent therefore sends two `User-Agent` formats in production, and the build-number component is `x` in non-release builds. The registration request carries the version separately in its `version` field ([BK-AGENT-003](003-agent-lifecycle.md)). Whether the server reads `User-Agent` is `Q-001-01`.

### `Authorization`

- **Client:** `agenthttp.NewClient` wraps the transport in `authenticatedTransport` whenever a token or bearer credential is configured ([`internal/agenthttp/client.go` L40-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L40-L56)). For the agent API, `api.NewClient` passes `WithAuthToken(conf.Token)` ([`api/client.go` L105-L109](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L105-L109)), so every request carries `Authorization: Token <token>` ([`internal/agenthttp/auth.go` L55-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L55-L60); test [`api/client_test.go` L27-L47](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_test.go#L27-L47), [L98-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_test.go#L98-L100)). The token is a registration, access or job token depending on the client ([BK-AGENT-002](002-authentication-and-credentials.md)).
- **Client:** `Authorization: Bearer <token>` is used only by the GraphQL client for `buildkite-agent tool sign` against `https://graphql.buildkite.com/v1` ([`internal/bkgql/client.go` L13-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/bkgql/client.go#L13-L23)), which is outside the agent API.
- **Client:** with an empty token, `agenthttp.NewClient` returns a client with no wrapper, and requests go out without `Authorization` ([`internal/agenthttp/client.go` L40-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L40-L46)). The "invalid token: empty string supplied" error ([`internal/agenthttp/auth.go` L39-L41](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L39-L41)) applies only to a wrapper constructed directly with no credentials.
- **Client:** the header is applied inside the transport, so it is attached to every hop, redirect hops included, whatever host the redirect names. See [Responses → Redirects](#redirects).
- **Client (observed in a local experiment):** in [E2](#local-experiments), a `302` from the API server to a second server on a different port of `127.0.0.1` delivered `Authorization: Token <access token>` and the server-specified `Buildkite-Shard` header to the redirect target.
- **Server (required):** the server MUST accept the `Token` scheme with the exact prefix `Token ` (capital T, one space).
- **Server (required):** the server MUST authenticate each request on its own. All API clients in a process share one connection pool (see [Transport cache](#transport-cache)), so requests carrying the registration token, the access token and job tokens can arrive on the same TCP or HTTP/2 connection.

### `Accept` and `Content-Type`

- **Client:** JSON requests always send `Accept: application/json`. They send `Content-Type: application/json` only when there is a body ([`api/client.go` L297-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L297-L300)).
- **Client (observed in a local experiment):** in [E1](#local-experiments), the bodyless `POST /connect` and `PUT /jobs/{id}/acquire` were sent with `Content-Length: 0` and no `Content-Type`.
- **Server (required):** the server MUST accept `POST` and `PUT` requests that have an empty body and no `Content-Type`.

### `Buildkite-Timeout-Milliseconds`

- **Client:** when the request context has a deadline, `newRequest` sends the time remaining until it as a base-10 integer number of milliseconds, computed when the request is built. If the remainder is 0 or negative, or there is no deadline, the header is omitted ([`api/client.go` L277-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L277-L284); tests [`api/api_internal_test.go` L12-L48](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/api_internal_test.go#L12-L48)). The source comment states the purpose: "This may allow the server to configure its own timeouts accordingly."
- **Client:** the header reflects only the caller's context deadline, not the 60 s client timeout ([Timeouts](#timeouts)). Requests made with a deadline-free context carry no header but are still abandoned after 60 s; in [E1](#local-experiments), `Connect` called with `context.Background()` sent no `Buildkite-Timeout-Milliseconds`, while requests under a 30 s context sent values just under `30000`. A request made under a long deadline still gives up at 60 s: job acquisition runs under a 330 s context ([`core/client.go` L67](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L67)) and advertises up to ~330000 while each attempt is cut off at 60 s. The client's real patience is the smaller of the header value and 60 s.
- **Client:** raw-body (chunk) requests and streaming requests never send it ([`api/client.go` L309-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L309-L329), [`api/pings_streaming.go` L53-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L53-L61)).
- **Client:** the agent sends the header on some requests and not others, and its value can exceed the time the agent actually waits. Whether and how the server uses it is `Q-001-02`.

### Server-specified `Buildkite-*` headers

Each client holds a set of `Buildkite-*` headers that it attaches to requests. Where the set comes from, when it is replaced, how it reaches job processes, and the server requirements on `request_headers` are owned by [BK-AGENT-002](002-authentication-and-credentials.md#request-header-rotation). The transport-level facts are these:

- **Client:** `NewClient` seeds the set from `BUILDKITE_REQUEST_HEADER_<SUFFIX>=<value>` environment variables. It converts `_` to `-` in the suffix, canonicalises the result (`http.CanonicalHeaderKey`), and keeps it only if it starts with `Buildkite-` ([`api/client.go` L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155)). `BUILDKITE_REQUEST_HEADER_BUILDKITE_FOO=bar` yields `Buildkite-Foo: bar`; `BUILDKITE_REQUEST_HEADER_CONTENT_TYPE` is rejected ([`api/client_private_test.go` L10-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_private_test.go#L10-L25)). The environment is not read when a caller injects `Config.HTTPClient`, which only tests do ([`api/client.go` L96-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L96-L103)).
- **Client:** values from the server pass through `setRequestHeaders` ([`api/client.go` L197-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L228)). It keeps only keys that begin with the case-sensitive literal `Buildkite-`, canonicalises them, and stores one value per name with `Header.Set`. Two keys that differ only in case after the prefix (for example `Buildkite-Foo` and `Buildkite-FOO`) canonicalise to the same name, and because Go map iteration order is unspecified, which value survives is not deterministic (`Q-001-03`).
- **Client (observed in a local experiment):** in [E1](#local-experiments) and [E2](#local-experiments), `"X-Not-Allowed"` and `"buildkite-lower"` were dropped and `"Buildkite-Shard"` was kept. In E1 a server-sent `Buildkite-From-Env: server` replaced the value `envval` that came from `BUILDKITE_REQUEST_HEADER_BUILDKITE_FROM_ENV`.
- **Client:** the set is attached by JSON requests (step 3 above), raw-body requests ([`api/client.go` L321-L326](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L321-L326)), cache requests (which use `newRequest`), and the streaming RPC as request metadata ([`api/pings_streaming.go` L56-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L56-L61)). Every value is added with `Header.Add`, after `User-Agent` and `Buildkite-Timeout-Milliseconds` and before per-call extras.

### Per-call extra headers

- **Client:** `newRequest` accepts a variadic list of `api.Header{Name, Value}` ([`api/client.go` L249-L252](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L249-L252)). Only three methods expose it: `AcquireJob` ([`api/jobs.go` L85-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L85-L88)), `UploadPipeline` and `PipelineUploadStatus` ([`api/pipelines.go` L21-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pipelines.go#L21-L57)). At the baseline the extras sent are `X-Buildkite-Lock-Acquire-Job: 1` and `X-Buildkite-Backoff-Sequence: <attempt>` on job acquisition ([`core/client.go` L83-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L83-L87)), and `X-Buildkite-Backoff-Sequence: <attempt>` on pipeline upload and its status poll ([`agent/pipeline_uploader.go` L122-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L122-L131), [L176-L184](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L176-L184)). Their meaning belongs to [BK-AGENT-006](006-job-acquisition.md) and [BK-AGENT-010](010-pipeline-uploads.md).

### Which paths skip which headers

| Header | JSON (`newRequest`) | Raw body (`newFormRequest`, chunks) | Cache (`newRequest` + `cacheDo`) | Streaming (ConnectRPC) |
|--------|--------------------|------------------------------------|----------------------------------|------------------------|
| `User-Agent` | yes | yes (skipped only if empty, which `NewClient` prevents) | yes | yes, forced |
| `Buildkite-Timeout-Milliseconds` | if deadline | no | if deadline | no |
| Server-specified `Buildkite-*` | yes | yes | yes | yes |
| Per-call extras | if passed | no | no | no |
| `Accept: application/json` | yes | no | yes | no (gRPC headers instead) |
| `Content-Type` | `application/json` if body | `text/plain`, set by caller | `application/json` if body | gRPC, set by ConnectRPC |
| `Authorization: Token …` | yes | yes | yes | yes (shared transport) |
| `Accept-Encoding` | `gzip`, added by Go | `gzip`, added by Go | `gzip`, added by Go | `identity`, set by ConnectRPC |

Sources: [`api/client.go` L259-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L329), [`api/chunks.go` L36-L43](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L36-L43), [`api/cache.go` L235-L371](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L235-L371), [`api/pings_streaming.go` L18-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L18-L61). The streaming `Accept-Encoding: identity` comes from connect-go v1.21.1 (`protocol_grpc.go`, which also sets `Te: trailers` and `Grpc-Accept-Encoding`); the gRPC-level headers of the streaming RPC are specified in [BK-AGENT-005](005-dispatch-streaming.md).

## Request encoding

- **Client:** a non-nil body is encoded with `json.NewEncoder(buf).Encode(body)` ([`api/client.go` L262-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L262-L268)). `json.Encoder` appends a newline, so every JSON request body ends in `\n`. It also HTML-escapes `<`, `>` and `&` inside strings as `\u003c`, `\u003e`, `\u0026` ([`encoding/json.Encoder.SetEscapeHTML`](https://pkg.go.dev/encoding/json#Encoder.SetEscapeHTML), not disabled here). Nil slices and maps without `omitempty` encode as `null`. Field-level presence rules belong to each operation's specification.
- **Client (observed in a local experiment):** in [E1](#local-experiments), the registration request body arrived as `{"name":"n",…,"meta_data":null,"features":null}` followed by `\n`.
- **Client:** a nil body produces an empty buffer, so there is no `Content-Type` ([`api/client.go` L262-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L262-L268), [L298-L300](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L298-L300)), and Go sends `Content-Length: 0` on `POST`/`PUT` (see the E1 observation under [`Accept` and `Content-Type`](#accept-and-content-type)).
- **Client:** the only non-JSON request body is the log chunk: gzip-compressed bytes with `Content-Type: text/plain` and `Content-Encoding: gzip`, sent through `newFormRequest` despite the name — it is not multipart ([`api/chunks.go` L22-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L22-L46)). The operation is owned by [BK-AGENT-008](008-job-logs.md).
- **Client:** msgpack is refused. If the *request* `Content-Type` contains `application/msgpack`, `doRequest` returns `msgpack not supported` instead of decoding the response ([`api/client.go` L373-L375](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L373-L375)). No caller at the baseline sets that content type, so the branch is unreachable in practice. The check is on the request, not on the response.
- **Client:** every request body is a `*bytes.Buffer` (the JSON buffer, or the gzip buffer for chunks), so Go knows its length in advance and sends `Content-Length`; request bodies are never sent with chunked transfer encoding ([`api/client.go` L262-L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L262-L270), [`api/chunks.go` L24-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/chunks.go#L24-L36); [`net/http.NewRequestWithContext`](https://pkg.go.dev/net/http#NewRequestWithContext)).

## Responses

### Success range and decoding

- **Client:** any status from 200 to 299 inclusive is success; anything else is an `ErrorResponse` ([`api/client.go` L500-L503](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L503)). The response is returned alongside the error so callers can inspect the status ([L361-L365](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L361-L365)).
- **Client:** for a 2xx response with a decode target, the body is decoded with `json.NewDecoder(...).Decode(v)` ([`api/client.go` L377-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L377-L382)):
  - the response `Content-Type` is not checked; a 2xx body is parsed as JSON whatever it claims to be;
  - unknown fields are ignored, as [`encoding/json`](https://pkg.go.dev/encoding/json#Decoder.DisallowUnknownFields) does unless `DisallowUnknownFields` is called, which `doRequest` does not;
  - only the first JSON value is read; anything after it is drained unread;
  - an empty body is a decode failure (`EOF`).
- **Client (observed in a local experiment):** in [E2](#local-experiments), a JSON response with an extra `"unknown_field"` decoded without error. A `204 No Content` to `GetJobState` (`GET jobs/{id}`) produced `UndecodableResponseError` (`…: 204 No Content: could not decode response body: EOF`), and `api.IsRetryableError` returned `true` for it.
- **Client:** when the method passes no decode target (17 call sites at the baseline, for example `connect`, `disconnect`, `start`, `finish`, `chunks`, annotation create and remove, meta-data set), the body is ignored and any 2xx is success.
- **Client:** if the decode target is an `io.Writer`, `doRequest` copies the raw body into it without decoding ([`api/client.go` L367-L371](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L367-L371)). No API method at the baseline passes a writer.
- **Server (required):** for every operation whose client decodes a response, the server MUST return a 2xx status whose body begins with a JSON value that decodes into the operation's response type. Unknown fields and anything after that first value are ignored. A 204 or an empty 200 is treated as an undecodable response and retried.
- **Client:** success decoding ignores the response `Content-Type`, but error reporting uses it (below): a non-JSON `Content-Type` is what lets the agent quote a body snippet in its error message.

### Error bodies

- **Client:** for a non-2xx response, `checkResponse` reads the whole body and, if it is non-empty, unmarshals it into `ErrorResponse`. Only `message` is read ([`api/client.go` L389-L398](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L389-L398), [L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523)). Unmarshal failure is not itself an error.
- **Client:** the error string is `<METHOD> <URL>: <status line>` followed by `: <message>` when `message` is non-empty ([`api/client.go` L400-L414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L400-L414); test [`api/undecodable_response_test.go` L149-L171](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L149-L171)). These strings appear in agent logs and, for job-side commands, in job logs.
- **Client, non-JSON bodies:** if unmarshalling fails *and* the response `Content-Type` is not JSON, the first 512 bytes of the body (cut on a rune boundary and marked with `…` when truncated) are kept as `Snippet`, and the error string gains `: non-JSON body (content-type "<type>") starting with "<snippet>"` ([`api/client.go` L31-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L31-L32), [L486-L493](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L486-L493), [L514-L519](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L514-L519); tests [`api/undecodable_response_test.go` L100-L146](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L100-L146)). A JSON-typed body that fails to parse gets no snippet. `isJSONContent` treats `application/json` and any `application/*+json`, ignoring parameters and case, as JSON ([`api/cache.go` L474-L484](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L474-L484)).
- **Client:** `IsErrHavingStatus(err, code)` is how callers branch on specific statuses ([`api/client.go` L495-L498](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L495-L498)). Which statuses matter, and how, is specified per operation and in [BK-AGENT-014](014-error-handling-and-reliability.md).
- **Server (inferred):** error responses should be `application/json` bodies of the form `{"message": "<human-readable reason>"}`. The client surfaces `message` to operators and ignores every other field. See `Q-001-04`.

### Undecodable success responses

- **Client:** a 2xx response whose body fails to decode yields `UndecodableResponseError{Method, URL, Status, ContentType, Snippet, Err}` ([`api/client.go` L416-L469](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L416-L469)). `URL` is the final URL after redirects. `Snippet` holds the first ≤512 bytes of the body only when the response `Content-Type` is not JSON; a malformed JSON body "did come from the API and could contain a token, so it stays out" (L460-L466). Tests: [`api/undecodable_response_test.go` L25-L96](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L25-L96), [L174-L198](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L174-L198).
- **Client:** it is retryable whatever its status, including 200. `IsRetryableError` and `BreakOnNonRetryable` check for it before they look at the status ([`api/retryable.go` L41-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L41-L57), [L103-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L103-L107); test [`api/undecodable_response_test.go` L200-L225](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/undecodable_response_test.go#L200-L225)). The stated reason is that such a body usually comes from a proxy, load balancer or CDN error page served with a success status, so "the only way to get [the real answer] is to ask again".

### Body draining

- **Client:** `doRequest` defers `io.Copy(io.Discard, resp.Body)` and then `resp.Body.Close()`, so every response body is read to the end before the connection is released, on success and error paths alike ([`api/client.go` L356-L357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L356-L357)). `cacheDo` does the same ([`api/cache.go` L407-L408](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L407-L408)). This keeps connections reusable. A large trailing body costs transfer time within the 60 s client timeout.

### Cache responses

- **Client:** `cacheDo` replaces `checkResponse`. A status of 500 or above is an error; any other status is returned to the caller for interpretation. If Go represents the body as `http.NoBody` (as it does for a response with `Content-Length: 0`), the call succeeds without decoding. Otherwise the `Content-Type` is checked before the body is read: a non-JSON type fails with `unexpected content type` even if the body turns out to be empty, while a JSON-typed empty body is accepted ([`api/cache.go` L395-L435](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/cache.go#L395-L435)). It does not produce `ErrorResponse` or `UndecodableResponseError`. The cache status conventions (404 with a message meaning a miss) belong to [BK-AGENT-013](013-cache.md).

### Compressed responses

- **Client:** on the JSON, raw-body and cache paths, Go's transport sends `Accept-Encoding: gzip` and transparently decompresses `Content-Encoding: gzip` responses. The streaming RPC sends `Accept-Encoding: identity` and relies on gRPC per-message compression instead ([BK-AGENT-005](005-dispatch-streaming.md)).
- **Client (observed in a local experiment):** in [E2](#local-experiments), a response with `Content-Encoding: gzip` and a gzipped JSON body decoded normally.
- **Client:** the agent accepts gzip-encoded REST responses. It advertises no other content coding.

### Redirects

- **Client:** the agent uses Go's default redirect policy, which follows up to 10 redirects ([`net/http.Client.CheckRedirect`](https://pkg.go.dev/net/http#Client)). Because `Authorization` is added in the transport, the token goes to every redirect target, whatever its host (see the E2 observation under [`Authorization`](#authorization)). Go's own rule for stripping sensitive headers on a cross-host redirect never applies to `Authorization`, because the header is not on the request Go copies. Go's redirect handling copies the original request's other headers, including the server-specified ones, onto the next hop, and adds a `Referer` naming the previous URL (omitted when going from `https` to `http`).
- **Client:** Go's method rules apply ([`net/http.Client`](https://pkg.go.dev/net/http#Client)): after `301`, `302` or `303`, a `POST` or `PUT` is re-sent as `GET` without a body; `307` and `308` repeat the method and replay the body, which is possible because every body is a `*bytes.Buffer`. The clients have no cookie jar, so `Set-Cookie` is ignored.
- **Client:** a `3xx` that Go does not follow (for example one without `Location`) reaches `checkResponse` and is an error.
- **Server (inferred):** the agent API does not appear to rely on redirects. Pipeline upload uses `202 Accepted` with `Location` and `Retry-After` and reads them explicitly ([`agent/pipeline_uploader.go` L144-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/pipeline_uploader.go#L144-L163); [BK-AGENT-010](010-pipeline-uploads.md)). See `Q-001-05`.

## Transport

### Timeouts

- **Client:** `agenthttp.NewClient` defaults to a whole-request timeout of 60 s (`http.Client.Timeout`), covering connection, request, response headers and reading the body ([`internal/agenthttp/client.go` L12-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L12-L22)). `api.NewClient` overrides it only when `Config.Timeout` is non-zero ([`api/client.go` L111-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L111-L113)). No production code sets `Config.Timeout` and no flag exposes it, so every agent-API REST request has a 60 s limit; only tests shorten it ([`api/pings_streaming_test.go` L251-L267](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L251-L267)).
- **Client:** callers may impose shorter or longer context deadlines on top (advertised through `Buildkite-Timeout-Milliseconds`). The effective limit is whichever is shorter. Per-operation deadlines and retry budgets belong to [BK-AGENT-014](014-error-handling-and-reliability.md).
- **Client:** the streaming client is a copy of the API client with `Timeout = 0` that shares its transport ([`api/client.go` L74-L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L74-L76), [L125-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L125-L129)). Stream setup — until the first complete message — is still bounded by the API client's timeout through a timer ([`api/pings_streaming.go` L63-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L63-L94); tests [`api/pings_streaming_test.go` L36-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L36-L64), [L102-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L102-L156)). Details are in [BK-AGENT-005](005-dispatch-streaming.md).
- **Client:** other `agenthttp` users pick their own limits: artifact transfer clients use no timeout (for example [`internal/artifact/downloader.go` L265-L268](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/artifact/downloader.go#L265-L268); [BK-AGENT-009](009-artifacts.md)), the plugin zip downloader 5 min ([`internal/job/plugin_zip.go` L199](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/plugin_zip.go#L199)), and the GraphQL client 60 s ([`internal/bkgql/client.go` L15](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/bkgql/client.go#L15)).
- **Client:** lower-level limits come from Go's `http.DefaultTransport`, which the transport is cloned from ([`internal/agenthttp/client.go` L69-L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L69-L71)). With the toolchain the baseline declares (Go 1.27.3, [`go.mod` L3](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L3)), [`net/http.DefaultTransport`](https://pkg.go.dev/net/http#DefaultTransport) sets a 30 s dial timeout, 30 s TCP keep-alive, 10 s TLS handshake timeout, 90 s idle-connection timeout, at most 100 idle connections in total, and a 1 s `Expect: 100-continue` timeout. An idle pooled connection is therefore closed by the agent after 90 s. If an intermediary closes it sooner, the next request on it can fail with one of the retryable connection errors ([BK-AGENT-014](014-error-handling-and-reliability.md)).
- **Server (required):** a REST response, body included, MUST finish within 60 s of the request starting for the agent to receive it. A slower response is abandoned client-side and, depending on the operation, retried.

### HTTP/2

- **Client:** the transport explicitly enables HTTP/1.1 and, unless disabled, HTTP/2 over TLS ([`internal/agenthttp/client.go` L77-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L77-L79)). HTTP/2 is negotiated through TLS ALPN, and unencrypted HTTP/2 (h2c) is not enabled, so `http://` endpoints always use HTTP/1.1. The client falls back to HTTP/1.1 when the server does not negotiate `h2` ([`api/client_test.go` L15-L96](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_test.go#L15-L96), cases "HTTP2", "HTTP2 disabled", "HTTP1 fallback").
- **Client:** `--no-http2` / `BUILDKITE_NO_HTTP2` ([`clicommand/global.go` L55-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L55-L59)) maps to `Config.DisableHTTP2` ([L625-L628](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L625-L628)) and then to `WithAllowHTTP2(false)`. That turns off the HTTP/2 protocol and forces the TLS ALPN list to `["http/1.1"]`, because the Go version in use would otherwise still advertise `h2` ([`internal/agenthttp/client.go` L91-L98](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L91-L98)). The setting reaches jobs through `BUILDKITE_NO_HTTP2` ([`agent/job_runner.go` L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L640)). `start` also reports it to the server as the `no-http2` feature ([`clicommand/agent_start.go` L293-L295](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L293-L295); [BK-AGENT-015](015-compatibility-and-capabilities.md)).
- **Client, HTTP/2 health checks:** with HTTP/2 enabled, the transport sends an HTTP/2 `PING` after 10 s without receiving any frame on a connection, and closes the connection if the `PING` is not acknowledged within 5 s ([`internal/agenthttp/client.go` L81-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L81-L90); semantics in [`net/http.HTTP2Config`](https://pkg.go.dev/net/http#HTTP2Config)). The source comment ties this to keeping streaming connections alive and detecting dead pooled connections. A connection lost this way surfaces as `http2: client connection lost`, which is retryable ([`api/retryable.go` L23-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L23-L25)).
- **Client:** nothing couples `--no-http2` to streaming pings. The `streaming-pings` feature gate looks only at the endpoint host and ping mode ([`clicommand/agent_start.go` L254-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L254-L258)), and the streaming client shares the transport whose ALPN list `--no-http2` restricts to `http/1.1`. How the gRPC stream behaves over HTTP/1.1 is not established by the source (`Q-001-07`; [BK-AGENT-005](005-dispatch-streaming.md)).
- **Server (required):** the REST API MUST work over HTTP/1.1, since `--no-http2` agents and `http://` endpoints use nothing else.
- **Server (required):** a server that negotiates HTTP/2 MUST acknowledge `PING` frames within 5 s, or the agent tears the connection down and fails any request in flight on it.

### Transport cache

- **Client:** `agenthttp.NewClient` keeps a process-wide cache of `*http.Transport` keyed by `(AllowHTTP2, TLSConfig pointer)` ([`internal/agenthttp/client.go` L27-L38](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L27-L38), [L120-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L120-L131)). Credentials and timeouts are not part of the key: they live in the per-client `authenticatedTransport` wrapper and `http.Client`. Every client in one process with the same HTTP/2 setting and no custom TLS config therefore shares one connection pool. That covers registration-token, access-token and job-token API clients, the clients created on endpoint rotation, and artifact clients.
- **Client:** separate processes (the `start` process, the job executor, each job-side subcommand) each have their own cache and their own connections.

### TLS

- **Client:** `Config.TLSConfig` replaces the transport's TLS client configuration when set ([`internal/agenthttp/client.go` L72-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L72-L75)). No production code sets it; it is described as "primarily used for testing" ([`api/client.go` L59-L60](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L59-L60)). Production agents use Go's defaults: system roots and standard verification. The agent has no flag for a custom CA bundle or for skipping verification.
- **Client:** Go's certificate environment variables are therefore the only way to make the agent trust a private CA. `SSL_CERT_FILE` and `SSL_CERT_DIR` override the system root locations. In Go 1.27, setting either on macOS or Windows also replaces the platform verifier unless `GODEBUG=x509sslcertoverrideplatform=0` ([`crypto/x509.SystemCertPool`](https://pkg.go.dev/crypto/x509#SystemCertPool)). `GODEBUG` settings can also change TLS and HTTP behaviour, which is why `start` reports `env-godebug` (see [Proxies](#proxies)).
- **Client:** for an `https://` endpoint the agent applies Go's standard verification: the certificate chain must lead to a root in the system pool, or in the pool named by `SSL_CERT_FILE` / `SSL_CERT_DIR`, and must match the endpoint's host name.

### Proxies

- **Client:** the cloned default transport keeps `Proxy: http.ProxyFromEnvironment`, so `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` (and their lower-case forms) apply to the REST and streaming clients alike ([`net/http.ProxyFromEnvironment`](https://pkg.go.dev/net/http#ProxyFromEnvironment)).
- **Client:** `start` reports the `env-http-proxy` feature when `HTTP_PROXY` or `http_proxy` is present in its environment, and `env-godebug` when `GODEBUG` is present ([`clicommand/agent_start.go` L309-L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L309-L315), [L1867-L1870](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1867-L1870)). `HTTPS_PROXY` alone, which is what governs the default `https://` endpoint, does not trigger `env-http-proxy`. Feature semantics belong to [BK-AGENT-015](015-compatibility-and-capabilities.md).
- **Client:** proxy and gateway error pages are a recognised failure mode: they produce `ErrorResponse` snippets or retryable `UndecodableResponseError`s, as described above.

### HTTP debugging and tracing

These are client-side diagnostics with no effect on the wire. They are documented because they decide what a server operator can expect to see in agent logs, and what leaks into them.

- **Client:** `--debug-http` / `BUILDKITE_AGENT_DEBUG_HTTP` and `--trace-http` / `BUILDKITE_AGENT_TRACE_HTTP` ([`clicommand/global.go` L80-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L80-L90)) set `Config.DebugHTTP` / `TraceHTTP` ([L604-L613](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L604-L613)), which `doRequest` and `cacheDo` pass to `agenthttp.Do` ([`api/client.go` L348-L352](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L352)). `--debug-http` is exported to jobs; `--trace-http` is not ([`agent/job_runner.go` L656](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L656)). Output goes through the debug log level, so it appears only when the logger is at debug level (`--debug` or `--log-level debug`, [`clicommand/global.go` L492-L503](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L492-L503)). The streaming RPC does not go through `agenthttp.Do` and is never dumped or traced.
- **Client, request dump:** `httputil.DumpRequestOut` runs before `client.Do`, with the body included unless `Content-Type` contains `multipart/form-data` ([`internal/agenthttp/do.go` L24-L36](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L24-L36)). It does not contain `Authorization`, because that header is added later inside `authenticatedTransport`. That omission is the only redaction. Request bodies (including the gzip chunk bytes), server-specified headers and URLs are dumped verbatim.
- **Client, response dump:** `httputil.DumpResponse(resp, true)` logs the status, headers and full decompressed body without redaction ([`internal/agenthttp/do.go` L63-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L63-L70)). Job payloads with job tokens, OIDC tokens and secret values are dumped the same way. The executor keeps some of these out of job logs by giving its clients a discarding or buffered logger ([`internal/job/api.go` L137-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L137-L144), [`internal/job/executor.go` L1207-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1207-L1212)).
- **Client (observed in a local experiment):** in [E1](#local-experiments), with `DebugHTTP: true` and a debug-level logger, the request dumps contained no `Authorization` line although the server received `Authorization: Token regtok`, and the response dump of the registration call contained `"access_token":"acc"` verbatim.
- **Client, always at debug level:** every request logs `<METHOD> <URL>` before sending and `↳ <METHOD> <URL>` with `proto`, `status` and duration after ([`internal/agenthttp/do.go` L47-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L47-L61)), whatever the debug-http setting.
- **Client, tracing:** `--trace-http` attaches an `httptrace.ClientTrace` that records timings (DNS, connect, TLS handshake, first byte and so on), `hostPort`, connection reuse and idle state, the local address, method and URI ([`internal/agenthttp/do.go` L124-L181](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/do.go#L124-L181)). It logs one line per request: at debug level on success, at error level when the request fails at the network level (L50-L55, L71-L73). It records no headers or bodies.

## Retry classification (summary)

The transport hands back three kinds of failure: an `ErrorResponse` with a status, an `UndecodableResponseError`, or a network-level error with no response. Their classification as retryable or not, implemented in `api/retryable.go`, together with backoff and `Retry-After` handling, is owned by [BK-AGENT-014](014-error-handling-and-reliability.md).

## Wire format

### Request headers

| Header | Value | Presence | Notes |
|--------|-------|----------|-------|
| `Authorization` | `Token <token>` | always on agent-API requests with a non-empty token | Set in transport; replaces any earlier value; follows redirects |
| `User-Agent` | `buildkite-agent/<ver>.<build> (<os>; <arch>)` or `buildkite-agent/api` | always | See [`User-Agent`](#user-agent) |
| `Accept` | `application/json` | JSON and cache requests | Extra values possible if a per-call header adds `Accept` |
| `Content-Type` | `application/json` | JSON and cache requests with a body | `text/plain` on chunk upload |
| `Content-Encoding` | `gzip` | chunk upload only | [BK-AGENT-008](008-job-logs.md) |
| `Accept-Encoding` | `gzip` on REST paths; `identity` on streaming | always | `gzip` added by Go; `identity` set by ConnectRPC |
| `Buildkite-Timeout-Milliseconds` | decimal integer > 0 | JSON and cache requests whose context has a deadline | Advisory |
| `Buildkite-*` (server-specified) | as given | when the client's set is non-empty | Canonicalised names; from env or `request_headers` |
| `X-Buildkite-Lock-Acquire-Job` | `1` | job acquisition | [BK-AGENT-006](006-job-acquisition.md) |
| `X-Buildkite-Backoff-Sequence` | attempt count | job acquisition, pipeline upload and status poll | [BK-AGENT-006](006-job-acquisition.md), [BK-AGENT-010](010-pipeline-uploads.md) |

### Error body

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `message` | string | optional | Shown in the error string. All other fields are ignored. |

```json
{"message": "audience is not allowed"}
```

### `request_headers`

The wire format of `request_headers` (a JSON object in registration and polling ping responses; a `RequestHeaders` protobuf message in streaming ping messages) and its environment-variable form are specified in [BK-AGENT-002](002-authentication-and-credentials.md#wire-format).

## Configuration and gates

| Flag | Environment variable | Default | Effect |
|------|----------------------|---------|--------|
| `--endpoint` | `BUILDKITE_AGENT_ENDPOINT` | `https://agent-edge.buildkite.com/v3` | Base URL for REST; origin of the streaming RPC. Exported to jobs as the current, possibly server-assigned, endpoint. |
| `--no-http2` | `BUILDKITE_NO_HTTP2` | `false` | HTTP/1.1 only, ALPN `http/1.1`; `no-http2` feature reported. Exported to jobs. |
| `--debug-http` | `BUILDKITE_AGENT_DEBUG_HTTP` | `false` | Dump requests (without `Authorization`) and full responses at debug level. Exported to jobs. |
| `--trace-http` | `BUILDKITE_AGENT_TRACE_HTTP` | `false` | Per-request timing trace. Not exported to jobs. |
| `--token` | `BUILDKITE_AGENT_TOKEN` | — | Registration token for `start` ([`clicommand/global.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L41-L46)); [BK-AGENT-002](002-authentication-and-credentials.md) |
| `--agent-access-token` | `BUILDKITE_AGENT_ACCESS_TOKEN` | — | Token for job-side subcommands ([`clicommand/global.go` L34-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L39)); [BK-AGENT-002](002-authentication-and-credentials.md) |
| — | `BUILDKITE_REQUEST_HEADER_*` | none | Initial `Buildkite-*` header set for every client in the process |
| — | `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | none | Go proxy selection; `HTTP_PROXY` also reports `env-http-proxy` |
| — | `SSL_CERT_FILE`, `SSL_CERT_DIR` | none | Go root-CA locations; the only way to trust a private CA |
| — | `GODEBUG` | none | Go runtime settings that can change TLS and HTTP behaviour; reports `env-godebug` |

There is no flag for the client timeout, the TLS configuration or the HTTP/2 health-check intervals.

**Client:** `start` reports the `streaming-pings` feature only when the *configured* endpoint's host is exactly `agent-edge.buildkite.com` and the ping mode is not `poll-only` ([`clicommand/agent_start.go` L254-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L254-L258)). Its consequences for a backend on another host are covered by [BK-AGENT-005](005-dispatch-streaming.md) and [BK-AGENT-015](015-compatibility-and-capabilities.md).

## Local experiments

Some **Client** statements above are labelled as observed in a local experiment. Each experiment is a small Go program that calls the exported `api` package of the baseline checkout against `net/http/httptest` servers on `127.0.0.1`, and prints what the server received.

To reproduce:

1. Check out `buildkite/agent` at `1b991151183e6b644b1cb8a1710281e62d161e31`.
2. In an empty directory outside the checkout, create `main.go` from the listing below and a `go.mod` containing:

   ```text
   module wire

   go 1.27.3

   require github.com/buildkite/agent/v4 v4.0.0

   replace github.com/buildkite/agent/v4 => /path/to/buildkite/agent
   ```

3. Copy the checkout's `go.sum` into the directory, then run `GOFLAGS=-mod=mod go mod tidy` and `go run .` with Go 1.27.3, the version `go.mod` declares at the baseline. `go mod tidy` reaches the module proxy for any module not already in the local module cache; if the cache holds them all, adding `GOPROXY=off` lets it run offline.

**E1** prints every request as the server saw it: method, request URI, headers (sorted) and raw body. It also prints the client's debug log. It sets `BUILDKITE_REQUEST_HEADER_BUILDKITE_FROM_ENV=envval` and builds a client with endpoint `<server>/v3/`, token `regtok`, user agent `ua-test` and `DebugHTTP: true`. With a 30 s context it calls `Register`; the server answers with `access_token`, an `endpoint` of `<server>/v9/` and three `request_headers`. It then calls `FromAgentRegisterResponse`, `Connect` with `context.Background()`, `AcquireJob` with two extra headers, `UploadChunk` and `SearchArtifacts`.

<details><summary>E1 source</summary>

```go
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
)

func main() {
	os.Setenv("BUILDKITE_REQUEST_HEADER_BUILDKITE_FROM_ENV", "envval")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		keys := []string{}
		for k := range r.Header { keys = append(keys, k) }
		sort.Strings(keys)
		fmt.Printf("== %s %s proto=%s\n", r.Method, r.RequestURI, r.Proto)
		for _, k := range keys { fmt.Printf("   %s: %q\n", k, r.Header[k]) }
		fmt.Printf("   body=%q\n", b)
		switch r.URL.Path {
		case "/v3/register":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"id":"a","access_token":"acc","endpoint":"`+"http://"+r.Host+`/v9/","request_headers":{"Buildkite-Shard":"s1","X-Not-Allowed":"no","Buildkite-From-Env":"server"}}`)
		default:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{}`)
		}
	}))
	defer srv.Close()
	l := logger.NewConsoleLogger(logger.NewTextPrinter(os.Stdout), os.Exit)
	l.SetLevel(logger.DEBUG)
	c := api.NewClient(l, api.Config{Endpoint: srv.URL + "/v3/", Token: "regtok", UserAgent: "ua-test", DebugHTTP: true})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reg, _, err := c.Register(ctx, &api.AgentRegisterRequest{Name: "n"})
	fmt.Println("register err", err)
	c2 := c.FromAgentRegisterResponse(reg)
	fmt.Println("new endpoint", c2.Config().Endpoint)
	_, err = c2.Connect(context.Background())
	fmt.Println("connect err", err)
	_, _, err = c2.AcquireJob(ctx, "job.with.dots/x", api.Header{Name: "X-Buildkite-Lock-Acquire-Job", Value: "1"}, api.Header{Name: "Accept", Value: "text/plain"})
	fmt.Println("acquire err", err)
	_, err = c2.UploadChunk(ctx, "j1", &api.Chunk{Data: []byte("hello"), Sequence: 1, Offset: 0, Size: 5})
	fmt.Println("chunk err", err)
	_, _, err = c2.SearchArtifacts(ctx, "b1", &api.ArtifactSearchOptions{Query: "a b/*.txt", IncludeRetriedJobs: true})
	fmt.Println("search err", err)
}
```

</details>

**E2** uses two servers. The API server's registration response sets `request_headers` to `Buildkite-Shard` and `buildkite-lower`. Its `/v3/ping` answers `302` to the second server, which logs the `Authorization` and `Buildkite-Shard` headers it receives. `/v3/jobs/gz` returns a gzip-encoded JSON body with an unknown field, `/v3/jobs/empty` returns `204`, and `/v3/jobs/err` returns `422` with `{"message":"nope"}`.

<details><summary>E2 source</summary>

```go
package main

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
)

func main() {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("OTHER HOST got %s %s Authorization=%q Buildkite-Shard=%q\n", r.Method, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Buildkite-Shard"))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"action":"idle"}`)
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/register":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"acc","request_headers":{"Buildkite-Shard":"s1","buildkite-lower":"x"}}`)
		case "/v3/ping":
			http.Redirect(w, r, other.URL+"/elsewhere", http.StatusFound)
		case "/v3/jobs/gz":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w); fmt.Fprint(gz, `{"id":"gz","unknown_field":1}`); gz.Close()
		case "/v3/jobs/empty":
			w.WriteHeader(204)
		case "/v3/jobs/err":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(422)
			fmt.Fprint(w, `{"message":"nope","errors":["x"]}`)
		}
	}))
	defer srv.Close()
	c := api.NewClient(logger.Discard, api.Config{Endpoint: srv.URL + "/v3", Token: "reg"})
	reg, _, err := c.Register(context.Background(), &api.AgentRegisterRequest{})
	fmt.Println("reg", err)
	c = c.FromAgentRegisterResponse(reg)
	fmt.Printf("stored headers %v\n", c.ServerSpecifiedRequestHeaders())
	p, _, err := c.Ping(context.Background())
	fmt.Printf("ping %+v %v\n", p, err)
	j, _, err := c.GetJobState(context.Background(), "gz")
	fmt.Printf("gz %+v %v\n", j, err)
	j, resp, err := c.GetJobState(context.Background(), "empty")
	var u *api.UndecodableResponseError
	fmt.Printf("empty %v status=%v undecodable=%v retryable=%v\n", err, resp.StatusCode, errors.As(err, &u), api.IsRetryableError(err))
	_, resp, err = c.GetJobState(context.Background(), "err")
	var er *api.ErrorResponse
	errors.As(err, &er)
	fmt.Printf("err %v msg=%q\n", err, er.Message)
}
```

</details>

## Open questions

- **Q-001-01:** Does the production server use `User-Agent` for anything (version gating, analytics, feature decisions)? Job secret fetches arrive with `buildkite-agent/api` instead of the versioned string, so any such use would treat them differently.
- **Q-001-02:** Does the production server read `Buildkite-Timeout-Milliseconds`, and how? The values can exceed the agent's real 60 s limit (for example ~330000 on job acquisition). It is unknown whether the server caps its work by the header, by its own limits, or both.
- **Q-001-03:** Does the production server ever issue `request_headers` whose names contain `_`, or two names that differ only in case? Names with `_` do not survive the round trip through `BUILDKITE_REQUEST_HEADER_*` into job-side processes, and case-only duplicates collapse to one canonical name with a nondeterministic value.
- **Q-001-04:** What does the production error body contain beyond `message`, for example an `errors` array, and do any statuses come without a body? The client reads only `message`, so extra fields are invisible to it, but they matter for parity.
- **Q-001-05:** Does the production API ever answer agent requests with `3xx` redirects, for example during endpoint migration? The client follows them and re-sends `Authorization` and the server-specified headers to whatever host is named.
- **Q-001-06:** May an `endpoint` assigned in a register or ping response be on a different host, or carry a path other than `/v3`? The REST path prefix is kept, but the streaming RPC URL drops it and always targets the new origin's root.
- **Q-001-07:** How does the streaming ping RPC behave when `--no-http2` restricts ALPN to `http/1.1`? Does the gRPC stream fail and fall back to polling, and does the production server gate streaming on the `no-http2` feature?
