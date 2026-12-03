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
| HTTP APIs cost $1.00 per million requests for the first 300 million a month, REST APIs $3.50 per million for the first 333 million (us-east-1) | <https://aws.amazon.com/api-gateway/pricing/> |
| HTTP and REST API stages can be mapped to one custom domain, which must be Regional with the TLS 1.2 policy for HTTP APIs; WebSocket APIs can't share a domain with either | <https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html> |
| Lambda supports response streaming on Node.js managed runtimes; a custom runtime streams by setting `Lambda-Runtime-Function-Response-Mode: streaming` and `Transfer-Encoding: chunked` on its Runtime API response | <https://docs.aws.amazon.com/lambda/latest/dg/configuration-response-streaming.html>, <https://docs.aws.amazon.com/lambda/latest/dg/runtimes-custom.html> |
| Lambda's timeout is at most 30 minutes; synchronous payloads are at most 6 MB each way; a streamed response is at most 200 MB | <https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html> |
| SnapStart doesn't support OS-only runtimes such as `provided.al2023` | <https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html> |
| Both API types can disable their default `execute-api` endpoint (`disableExecuteApiEndpoint`) | <https://docs.aws.amazon.com/apigateway/latest/api/API_RestApi.html>, <https://docs.aws.amazon.com/apigatewayv2/latest/api-reference/apis-apiid.html> |

## Topology

One Regional custom domain with the TLS 1.2 security policy carries every route, through API mappings:

| Mapping | API | Lambda | Why |
|---|---|---|---|
| `v3` | HTTP API | edge | the agent edge is the high-volume path, and every agent call is short and unary |
| `thresh.v1.BuildService`, `thresh.v1.JobService`, `thresh.v1.ArtifactService`, `thresh.v1.CapacityService`, `thresh.v1.OperatorService` | HTTP API | API | unary Connect procedures at the HTTP API's price |
| `thresh.v1.LogService`, `thresh.v1.EventService` | REST API stage, STREAM transfer mode | API, streaming entry | these services hold the streaming procedures, and API Gateway streams only through REST |
| `dev` | HTTP API | API | the development submission route, off by default (below) |

Connect addresses a procedure as `/<package>.<Service>/<Method>`, so mapping by service name sends each service's procedures to one API. `LogService`'s unary `GetLog` goes through the REST stage with its streaming sibling; it pays the REST price, which is acceptable for a read a person or agent issues, not the agent edge. Whether an API mapping key may contain the dots of a service name is **unverified**; if it may not, the streaming services move under a `stream` mapping and clients use that prefix as their base URL for them.

Both APIs disable their default `execute-api` endpoints, so the custom domain is the only way in. Authentication happens in the application, identically for every route (`docs/security.md`, which ADR 0004 will establish), so no route depends on an API Gateway authorizer.

## Lambda entry points

Each binary mode is an `http.Handler` wrapped by Workshop's `lambdahttp` adapter:

- **payload v2** for HTTP API routes: the edge and the unary API;
- **REST proxy, buffered**, available for REST routes that don't stream;
- **REST proxy, STREAM**, for the streaming services: the handler's writes become the streamed body after the metadata prelude.

The domain and API code see only `http.Handler`. Locally, the gateway shim invokes the same entry points with the same event shapes, so local and deployed code paths match.

Streaming procedures live within the REST STREAM limits: the server ends a `Watch` stream before 15 minutes with its last `cursor`, and sends a heartbeat message (a response carrying only the current `cursor`) at least every 60 seconds, so neither the 15-minute limit nor the 5-minute idle timeout cuts a stream mid-message. A client resumes with `after` (Workshop ADR 0002, decision 3).

## The Go streaming risk

Lambda streams a custom runtime's response only when the runtime sets `Lambda-Runtime-Function-Response-Mode: streaming` on its Runtime API response. `aws-lambda-go` v1.55.1, the latest release, provides `events.APIGatewayProxyStreamingResponse` for exactly this REST STREAM integration and documents its URI, but no code in it sets `Lambda-Runtime-Function-Response-Mode`. Whether Go on `provided.al2023` streams end to end behind REST STREAM is therefore **unverified**, and if it doesn't, the native API's streaming procedures don't work on AWS.

Two fallbacks, to be verified and chosen in the deployment epic, not built now:

- **(a)** a small streaming-aware Runtime API client inside Workshop's `lambdahttp` adapter, which sets the response-mode header itself;
- **(b)** a sidecar adapter in the style of Lambda Web Adapter, which runs the handler as a local HTTP server and streams its responses.

Either changes only the adapter or the packaging, never domain or API code. Unary procedures and the agent edge are unaffected.

## The native API

Seven services, designed around Thresh's domain rather than Buildkite's REST API. Every `List` is paginated, filterable and bounded (R32); every mutation takes a `request_id` (Workshop ADR 0002, decision 4); every `Watch` resumes with `after`.

| Service | Operations | Scope |
|---|---|---|
| `BuildService` | `GetBuild`, `ListBuilds` | read |
| | `SubmitBuild`, `CancelBuild`, `RetryJob`, `UnblockStep` | submit |
| `JobService` | `GetJob`, `ListJobs`, `GetJobGraph` | read |
| `LogService` | `GetLog` (a byte range from an offset), `WatchLog` (stream) | read |
| `EventService` | `WatchEvents` (stream, resumable) | read |
| `ArtifactService` | `ListArtifacts`, `GetArtifactDownloadUrl` | read |
| `CapacityService` | `GetLimits`, `GetUsage`, `GetSpendingEstimate` | read |
| `OperatorService` | pipelines, clusters and queues (`Get`, `List`, `Create`, `Update`, `Delete`), `SetLimits`, `SetPrices`, `ListEnvironments`, `TerminateEnvironment`, tokens (`CreateToken`, `ListTokens`, `RevokeToken`) | operate |

`GetLog`'s offset is a byte position in the job's log, returned with the next offset, not a page token: a log is one ordered byte stream, and its position means the same thing to `GetLog` and `WatchLog`. `CancelBuild`, `TerminateEnvironment`, the `Delete` operations and `RevokeToken` are destructive in Workshop's sense and carry its destructive marker; `WatchLog` and `WatchEvents` opt in to bounded MCP tools.

### Scopes (R31)

A native API token carries one scope:

- **read**: every `Get`, `List` and `Watch` outside `OperatorService`;
- **submit**: read, plus `SubmitBuild`, `CancelBuild`, `RetryJob` and `UnblockStep`;
- **operate**: submit, plus all of `OperatorService`, including token management.

Each scope implies those before it. This is not role-based access control: a token is for a person, an agent or an automation, and its scope says what kind of caller it is. A call outside the token's scope fails with `permission_denied` before any state is read or written.

### The development submission route

`/dev/*` submits a single-step pipeline before `BuildService` exists, so the agent path can be exercised end to end early. It is enabled only by configuration, off by default, and requires an operate token. Once `BuildService.SubmitBuild` lands it is removed, or kept for tests only.

### Interval knobs

The edge reads `heartbeat_interval`, `job_status_interval` and `chunks_interval_seconds` from operator configuration and returns them to agents. Configuration validation refuses zero or negative values, because the agent panics on a non-positive interval (`docs/specs/003-agent-lifecycle.md` "Zero or invalid intervals").

## Rejected alternatives

- **A Lambda function URL for streaming**: function URLs stream natively, but they are a second ingress with their own domain and authentication path to keep identical to the first.
- **A REST API for everything**: $3.50 rather than $1.00 per million requests on the agent edge, which carries every heartbeat, ping, status poll and log chunk.
- **A WebSocket API for streams**: it can't share a custom domain with HTTP or REST APIs ([mappings](https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html)), and Connect streams over HTTP, not WebSockets.

## Consequences

- The agent edge and the unary API cost HTTP API prices; only log and event reads pay REST prices.
- Streaming procedures depend on fallback (a) or (b) until a deployment proves `aws-lambda-go` streams; `docs/local-limitations.md` records the risk, since the local stack can't exercise it.
- Whether an HTTP API passes a gzip-encoded request body to Lambda intact is **unverified**; `docs/local-limitations.md` records it, and the deployment epic must prove log-chunk upload before relying on it.
