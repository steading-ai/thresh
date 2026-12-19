# ADR 0006: Ingress and the native API

Status: accepted

## Context

Thresh has two interfaces over one domain layer (R30):

- the Buildkite agent edge, `/v3/*`, plain HTTP and JSON with gzip-compressed log chunks (`docs/specs/001-transport-and-conventions.md`, `docs/specs/008-job-logs.md`);
- the native API (R29), protobuf over Connect, including server-streaming procedures for log tails and event watches (R33).

`docs/architecture.md` decisions 6 and 7 outline them. This ADR fixes how requests reach the code, the Lambda entry points, the native API's services and how calls are authorized. Field names, verbs, pagination and idempotency follow Workshop's `docs/adr/0002-api-conventions.md`, which governs wherever this ADR names an operation.

The AWS facts it rests on:

| Fact | Source |
|---|---|
| HTTP APIs have a 30-second integration timeout and a 10 MB payload limit, neither adjustable | <https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-quotas.html> |
| "Response streaming is only supported for REST APIs", and it "works for all REST API endpoint types" | <https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode.html> |
| A streaming REST integration uses the URI `…/2021-11-15/functions/<arn>/response-streaming-invocations`; a stream lasts up to 15 minutes, with an idle timeout of 5 minutes on Regional endpoints and 30 seconds on edge-optimized ones; bandwidth is limited to 2 MB/s after the first 10 MB; request streaming isn't supported; the function writes JSON metadata, then 8 null bytes within the first 16 KB, then the body | <https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode-lambda.html>, <https://docs.aws.amazon.com/apigateway/latest/developerguide/response-streaming-lambda-configure.html> |
| HTTP APIs cost $1.00 per million requests for the first 300 million a month, REST APIs $3.50 per million for the first 333 million (us-east-1); **unverified** against a docs page, since the pricing page gives them only in worked examples | <https://aws.amazon.com/api-gateway/pricing/> |
| HTTP and REST API stages can be mapped to one custom domain, which must be Regional with the TLS 1.2 policy for HTTP APIs; WebSocket APIs can't share a domain with either; API Gateway strips the mapping's path before invoking the API | <https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html> |
| Lambda supports response streaming on Node.js managed runtimes; a custom runtime streams by setting `Lambda-Runtime-Function-Response-Mode: streaming` and `Transfer-Encoding: chunked` on its Runtime API response | <https://docs.aws.amazon.com/lambda/latest/dg/configuration-response-streaming.html>, <https://docs.aws.amazon.com/lambda/latest/dg/runtimes-custom.html> |
| Lambda's timeout is at most 30 minutes; synchronous payloads are at most 6 MB each way; a streamed response is at most 200 MB | <https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html> |
| SnapStart doesn't support OS-only runtimes such as `provided.al2023` | <https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html> |
| Both API types can disable their default `execute-api` endpoint (`disableExecuteApiEndpoint`) | <https://docs.aws.amazon.com/apigateway/latest/api/API_RestApi.html>, <https://docs.aws.amazon.com/apigatewayv2/latest/api-reference/apis-apiid.html> |

## Topology

One Regional custom domain with the TLS 1.2 security policy carries every route. API Gateway strips an API mapping's path before invoking the API ([mappings](https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html)), and Connect addresses a procedure by its full path, `/<package>.<Service>/<Method>`, so routing by service is done with routes inside one HTTP API, not with mappings:

| Mapping | API | Routes | Lambda |
|---|---|---|---|
| none (the domain root) | HTTP API | `ANY /v3/{proxy+}` | edge, which serves the agent protocol under `/v3` (`docs/specs/001-transport-and-conventions.md`) |
| | | `GET /.well-known/{proxy+}` | edge: OpenID discovery and JWKS (`docs/security.md` "Keys") |
| | | `GET /env/credentials` | edge: a job's AWS credentials for the SDKs' container credential provider (`docs/security.md` "Workload identity") |
| | | `$default` | API: every unary Connect procedure, the GitHub webhook receiver at `/webhooks/github` (`docs/webhooks.md`), and `/dev/*` when enabled |
| `stream` | REST API, Regional endpoint, STREAM transfer mode | `ANY /{proxy+}` | API, streaming entry |

A client calls unary procedures at `https://<domain>/` and server-streaming procedures at `https://<domain>/stream`, where the Lambda sees the same `/<package>.<Service>/<Method>` path. A REST event's `path` keeps the mapping's base path, as the deployment showed (`thresh#108`), so the adapter takes the request path from the event's `resource` with its path parameters filled in, which is relative to the API. The generated clients choose the base URL from the procedure's streaming kind, so no service is split by hand. Only `WatchLog` and `WatchEvents` stream today; every other procedure, `GetLog` included, pays the HTTP API's price.

The REST API's endpoint type is Regional: its idle timeout is 5 minutes there and 30 seconds on edge-optimized endpoints ([transfer mode](https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode.html)). It lists `application/proto` and `application/connect+proto` as binary media types, so protobuf bodies reach the Lambda unaltered; whether that holds under STREAM transfer mode is **unverified** and recorded in `docs/local-limitations.md`.

Both APIs disable their default `execute-api` endpoints, so the custom domain is the only way in. Authentication happens in the application, identically for every route (`docs/specs/002-authentication-and-credentials.md` for the agent edge; [`docs/security.md`](../security.md) and [ADR 0004](0004-credentials-and-isolation.md) for both), so no route depends on an API Gateway authorizer.

## Lambda entry points

Each binary mode is an `http.Handler` wrapped by Workshop's `lambdahttp` adapter:

- **payload v2** for the HTTP API: the edge, the unary API and `/dev`;
- **REST proxy, STREAM** for the `stream` mapping: the handler's writes become the streamed body after the metadata prelude;
- **REST proxy, buffered** is supported by the adapter but unused by this topology.

The api function serves both the HTTP API and the `stream` mapping, so its default entry, `THRESH_ENTRY=any`, is the adapter's `lambdahttp.Any`. It reads each event's shape and serves a payload v2 event buffered, from a handler that answers the server-streaming procedures `404`, and a REST proxy event streamed, from one that serves them. One function, with one role, then sits behind both integrations; `http` and `stream` pin it to one.

The domain and API code see only `http.Handler`. Locally, the gateway shim invokes the same entry points with the same event shapes, so local and deployed code paths match.

Streaming procedures live within the REST STREAM limits. The server ends a `Watch` stream after at most 14 minutes, under the 15-minute stream limit and well under the Lambda's own 30-minute timeout, with its last `cursor`. It sends a heartbeat message (a response carrying only the current `cursor`) at least every 60 seconds, under the Regional 5-minute idle timeout. A client resumes with `after` (Workshop ADR 0002, decision 3).

## Go response streaming on Lambda

The Lambda custom runtime documentation lists `Lambda-Runtime-Function-Response-Mode: streaming` on the Runtime API response as how a runtime streams (<https://docs.aws.amazon.com/lambda/latest/dg/runtimes-custom.html>), and `aws-lambda-go` v1.55.1 sends no such header: it posts a handler's `io.Reader` response to the Runtime API as a chunked body of unknown length, with any error in trailers (`lambda/runtime_api_client.go`). Go on `provided.al2023` streams behind REST STREAM all the same. On 2026-12-19, `WatchEvents` through the deployed `stream` mapping answered `200` with its first frame in about 0.5 seconds, delivered events about one to two seconds after they occurred, spread over a 331-second stream rather than at its end, and sent cursor-only heartbeats 30 seconds apart on a quiet stream (`thresh#108`). The `aws && streaming` spec holds such a stream past the REST API's 5-minute idle timeout (`docs/development.md`). Neither fallback this ADR held in reserve, a streaming-aware Runtime API client or a sidecar in the style of Lambda Web Adapter, is needed.

## The native API

Eight services, designed around Thresh's domain rather than Buildkite's REST API. Every `List` is paginated, filterable and bounded (R32); every mutation takes a `request_id` (Workshop ADR 0002, decision 4); every `Watch` resumes with `after`.

| Service | Operations | Scope |
|---|---|---|
| `BuildService` | `GetBuild`, `ListBuilds`, `GetBuildGraph` | read |
| | `SubmitBuild`, `CancelBuild`, `RetryJob`, `UnblockJob` | submit |
| `JobService` | `GetJob`, `ListJobs` | read |
| `LogService` | `GetLog` (a bounded byte range), `WatchLog` (stream) | read |
| `EventService` | `WatchEvents` (stream, resumable) | read |
| `ArtifactService` | `ListArtifacts`, `GetArtifactDownloadUrl` | read |
| `ReportService` | `ListAnnotations`, `ListJobErrors` | read |
| `CapacityService` | `GetLimits`, `GetUsage`, `GetSpendingEstimate` | read |
| `OperatorService` | `GetPipeline`, `ListPipelines`, `CreatePipeline`, `UpdatePipeline`, `DeletePipeline`, `GetCluster`, `ListClusters`, `CreateCluster`, `UpdateCluster`, `DeleteCluster`, `GetQueue`, `ListQueues`, `CreateQueue`, `UpdateQueue`, `DeleteQueue`, `SetLimits`, `SetSpendingLimit`, `SetPrices`, `GetEnvironment`, `ListEnvironments`, `TerminateEnvironment`, `GetSecret`, `ListSecrets`, `CreateSecret`, `UpdateSecret`, `DeleteSecret`, `CreateToken`, `ListTokens`, `RevokeToken` | operate |

`GetLog` is a range read, not a paged `List`: it takes an `int64 offset` into the job's log and a `max_bytes` clamped to a documented server maximum (R32); Workshop's `max_page_size` option covers only `page_size`, so this maximum is the server's own constant until Workshop offers a matching option, and returns the bytes, the next offset and a `cursor`. `WatchLog` resumes from an opaque `after` like every `Watch`; a log cursor happens to encode a byte offset, and the `cursor` from `GetLog` is valid as `after`, so a client can read the log so far and then follow it. `CancelBuild`, `TerminateEnvironment`, the `Delete` operations and `RevokeToken` are destructive in Workshop's sense and carry its destructive marker; `WatchLog` and `WatchEvents` opt in to bounded MCP tools.

### Scopes (R31)

A native API token carries one scope:

- **read**: every `Get`, `List` and `Watch` outside `OperatorService`;
- **submit**: read, plus `SubmitBuild`, `CancelBuild`, `RetryJob` and `UnblockJob`;
- **operate**: submit, plus all of `OperatorService`, including token management.

Each scope implies those before it. A token may also be restricted to named pipelines, outside which it sees no builds, and may expire. This is not role-based access control: a token is for a person, an agent or an automation, and its scope says what kind of caller it is. A call outside the token's scope fails with `permission_denied` before any state is read or written.

### The development submission route

`/dev/*` submits a pipeline of independent command steps before `BuildService` exists, so the agent path can be exercised end to end early. It is enabled only by configuration, off by default, and refused where `THRESH_ENV` is `aws`, which every deployment must set; it requires a static development token from configuration, since no operate token can be issued before `OperatorService` exists. Once `BuildService.SubmitBuild` lands it is removed, or kept for tests only.

### Interval knobs

The edge reads `heartbeat_interval`, `job_status_interval` and `chunks_interval_seconds` from operator configuration and returns them to agents. Configuration validation refuses zero or negative values: the agent panics on a non-positive `heartbeat_interval` or `job_status_interval` (`docs/specs/003-agent-lifecycle.md` "Zero or invalid intervals"), and silently falls back to 1 second for a non-positive `chunks_interval_seconds` (`docs/specs/008-job-logs.md`), which an operator wouldn't intend.

### Reporting to GitHub

The GitHub webhook (`docs/webhooks.md`) brings builds in; commit statuses report them back. The reactor posts them, from the table's stream, on a webhook build's creation and each change of its commit state. It is the component that already sees every build transition, and posting a record's status again repeats what GitHub shows, so the stream's at-least-once delivery needs no record of what was posted (R20). A record replayed out of order, by the stream's recovery, can post an older state, which the build's next change replaces. A status GitHub refuses for good is logged and dropped rather than retried, and each request is bounded by a timeout, so GitHub never holds up the other builds on a shard. The API and the edge never call GitHub.

Thresh authenticates as a GitHub App rather than with a personal or fine-grained token. An app's installation tokens last an hour and carry only the permission the app was granted, **Commit statuses**, on the repositories it is installed on; a person's token outlives its use, belongs to an account that may leave, and a fine-grained one names its repositories by hand (<https://docs.github.com/en/apps/creating-github-apps/about-creating-github-apps/deciding-when-to-build-a-github-app>). The app's private key is a SecureString parameter only the reactor may read.

## Rejected alternatives

- **A Lambda function URL for streaming**: function URLs stream natively, but they are a second ingress with their own domain and authentication path to keep identical to the first.
- **A REST API for everything**: $3.50 rather than $1.00 per million requests on the agent edge, which carries every heartbeat, ping, status poll and log chunk.
- **A WebSocket API for streams**: it can't share a custom domain with HTTP or REST APIs ([mappings](https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html)), and Connect streams over HTTP, not WebSockets.

## Consequences

- The agent edge and every unary procedure cost HTTP API prices; only the two `Watch` procedures pay REST prices.
- Streaming procedures depend on fallback (a) or (b) until a deployment proves `aws-lambda-go` streams; `docs/local-limitations.md` records the risk, since the local stack can't exercise it.
- Whether an HTTP API passes a gzip-encoded request body to Lambda intact is **unverified**; `docs/local-limitations.md` records it, and the deployment epic must prove log-chunk upload before relying on it.
