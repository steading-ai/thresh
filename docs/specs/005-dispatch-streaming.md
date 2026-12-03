---
id: BK-AGENT-005
title: "Work Dispatch: Streaming Pings"
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/pings_streaming.go
    - api/pings_streaming_test.go
    - api/client.go
    - api/proto/agentedge.proto
    - api/proto/gen/agentedge.pb.go
    - api/proto/gen/agentedgev1connect/agentedge.connect.go
    - internal/agenthttp/client.go
    - internal/agenthttp/auth.go
    - agent/agent_worker.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_debouncer.go
    - agent/agent_worker_debouncer_test.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_action.go
    - agent/agent_worker_test.go
    - agent/agent_pool.go
    - agent/baton.go
    - agent/baton_test.go
    - agent/fake_api_server_test.go
    - clicommand/agent_start.go
    - clicommand/global.go
    - version/version.go
    - go.mod
    - connectrpc.com/connect@v1.21.1/client.go
    - connectrpc.com/connect@v1.21.1/client_stream.go
    - connectrpc.com/connect@v1.21.1/duplex_http_call.go
    - connectrpc.com/connect@v1.21.1/protocol.go
    - connectrpc.com/connect@v1.21.1/protocol_grpc.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-004
  - BK-AGENT-006
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-005: Work Dispatch: Streaming Pings

## Summary

Streaming pings are a server-push alternative to the HTTP polling ping of [BK-AGENT-004](004-dispatch-polling.md). The agent opens one long-lived server-streaming RPC, `agentedge.v1.AgentEdgeService/StreamPings`, over the gRPC protocol, and the server pushes actions on it: resume (idle), pause, disconnect, job assignment, and keepalive. A message can also replace the agent's server-specified `Buildkite-*` request headers.

The agent initiates the stream after registration and connection ([BK-AGENT-003](003-agent-lifecycle.md)), once per agent worker. It is used in the `auto` ping mode (the default), where it runs alongside the polling loop and the two hand off to each other through a _baton_, and in the `stream-only` mode, where it is the only source of dispatch. In `poll-only` mode the agent never opens a stream ([`agent/agent_worker.go` L361-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L361-L380)).

Streaming is optional for a compatible server. In `auto` mode the agent tries the stream regardless of what the server supports or what features the agent advertised (see [Configuration and gates](#configuration-and-gates)). A server that rejects it with an unrecoverable code makes the agent fall back to polling for the rest of the worker's life. Any other failure makes the agent poll while it keeps retrying the stream. Agents started with `--ping-mode stream-only` cannot work against a server without it.

Three client components carry the capability:

- the RPC client, `api.(*Client).StreamPings` ([`api/pings_streaming.go` L29-L136](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L29-L136)), which opens the stream, bounds its setup, and applies header changes;
- the streaming loop, `runStreamingPingLoop` ([`agent/agent_worker_streaming.go` L15-L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L15-L315)), which reconnects, tracks stream health, and turns messages into internal actions;
- the debouncer and baton ([`agent/agent_worker_debouncer.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go), [`agent/baton.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/baton.go)), which coalesce pushed actions while one is being handled, and decide whether the stream or the polling loop is in charge.

What an action _does_ once it reaches the action handler (pause, resume, disconnect, run a job, disconnect-after-job) is shared with polling and belongs to [BK-AGENT-004](004-dispatch-polling.md). Accepting a dispatched job belongs to [BK-AGENT-006](006-job-acquisition.md).

## Interaction sequences

### Stream lifecycle

The happy path: setup, the first message, a header change, a routine reconnect after `DEADLINE_EXCEEDED`, and a job dispatch.

```mermaid
sequenceDiagram
    autonumber
    participant S as Streaming loop
    participant C as api.Client.StreamPings
    participant Srv as Server
    participant D as Debouncer
    participant A as Action loop

    Note over S: jitter in [0, window), window = 1 s * 2^min(attempts, 6)
    S->>C: StreamPings(agent_id)
    C->>Srv: POST /agentedge.v1.AgentEdgeService/StreamPings<br/>application/grpc, Authorization: Token …, Buildkite-* headers
    Note over C: setup timer = API client timeout (60 s default)
    Srv-->>C: 200, response headers
    Srv-->>C: message 1 (resume)
    Note over C: first complete message: timer disarmed,<br/>no whole-response timeout from here
    C-->>S: iterator
    S->>D: action "" (resume), healthy
    D->>A: idle action (holds baton)
    A-->>D: done
    Srv-->>C: keepalive
    Note over S: health reset, not forwarded
    Srv-->>C: resume + request_headers {Buildkite-X: v}
    C->>C: replace stored headers (changed)
    C-->>S: yield message
    S->>D: action "" (resume)
    C-->>Srv: cancel request (stream restarted for new headers)
    Note over S: wait remainder of window, then jitter
    S->>C: StreamPings(agent_id)
    C->>Srv: POST … with Buildkite-X: v
    Srv-->>C: message (resume)
    Srv-->>C: job_assigned {job.id: J}
    S->>D: jobID J
    D->>A: run job J
    A->>Srv: job.accept J (BK-AGENT-006), run, finish
    Srv-->>C: trailers grpc-status: 4 (DEADLINE_EXCEEDED)
    Note over S: routine end: health unchanged, reconnect
```

### Failure, polling fallback, and recovery (`auto` mode)

```mermaid
sequenceDiagram
    autonumber
    participant S as Streaming loop
    participant Srv as Server
    participant D as Debouncer
    participant P as Ping loop
    participant A as Action loop

    Note over D: starts healthy, holding the baton
    S->>Srv: StreamPings
    Srv-->>S: grpc-status 14 (UNAVAILABLE) or HTTP 503
    S->>D: unhealthy
    D->>D: release baton (once no action is in flight)
    P->>P: acquire baton
    P->>Srv: GET /ping (BK-AGENT-004)
    Srv-->>P: job J
    P->>A: run job J (ping loop holds baton until done)
    Note over S: backoff: window doubles to at most 64 s
    S->>Srv: StreamPings
    Srv-->>S: message (resume)
    S->>D: healthy resume (pending)
    A-->>P: job done
    P->>P: release baton
    D->>D: acquire baton
    D->>A: idle action
    Note over P: blocked on the baton while the stream is healthy
```

### Unrecoverable rejection

```mermaid
sequenceDiagram
    autonumber
    participant S as Streaming loop
    participant Srv as Server
    participant D as Debouncer
    participant P as Ping loop
    participant W as Worker

    S->>Srv: StreamPings
    Srv-->>S: UNAUTHENTICATED / PERMISSION_DENIED / UNIMPLEMENTED<br/>(or HTTP 401 / 403 / 404)
    S->>S: return error, close channel to debouncer
    D->>D: input closed: exit, release baton (even with an action in flight)
    alt ping mode auto
        S->>W: error logged, treated as success
        P->>Srv: polling for the rest of the worker's life
    else ping mode stream-only
        S->>W: error returned from Start
        Note over W: no source of actions remains: worker stops
    end
```

### Disconnect over the stream

```mermaid
sequenceDiagram
    autonumber
    participant Srv as Server
    participant S as Streaming loop
    participant D as Debouncer
    participant W as Worker

    Srv-->>S: disconnect {reason}
    S->>D: action "disconnect"
    S->>W: internalStop() (closes stop channel)
    Note over S: exits even if the server keeps the stream open
    Note over W: running job (if any) continues to completion,<br/>then the worker returns and the pool calls Disconnect (BK-AGENT-003)
```

## State machines

### Streaming loop and stream health

The streaming loop keeps its own notion of health (the `attempts` counter and an outage timestamp), separate from the debouncer's `healthy` flag. They diverge: keepalives and unknown actions reset the loop's health but never reach the debouncer.

```mermaid
stateDiagram-v2
    [*] --> Jitter
    Jitter --> Connecting: random wait in [0, window)
    Connecting --> Streaming: headers + first complete message within API timeout
    Connecting --> WindowRemainder: recoverable error or setup timeout / unhealthy to debouncer
    Connecting --> WindowRemainder: clean end with zero messages / no health change
    Connecting --> Exited: Unauthenticated, PermissionDenied, Unimplemented

    Streaming --> Streaming: resume, pause, valid job_assigned / forward, attempts = 0
    Streaming --> Streaming: keepalive or unknown action / attempts = 0, not forwarded
    Streaming --> WindowRemainder: request_headers changed (after forwarding the action)
    Streaming --> WindowRemainder: DEADLINE_EXCEEDED or clean end / health unchanged
    Streaming --> WindowRemainder: other error, empty job id, nil message / unhealthy to debouncer
    Streaming --> Exited: unrecoverable code
    Streaming --> Stopped: disconnect / forward, internalStop()

    WindowRemainder --> Jitter: window elapsed
    Jitter --> Stopped: agent stop
    WindowRemainder --> Stopped: agent stop
    Exited --> [*]
    Stopped --> [*]
```

### Debouncer and baton

```mermaid
stateDiagram-v2
    [*] --> Holding: Start acquires baton for debouncer
    Holding --> InFlight: healthy message / send it to action loop
    Holding --> Released: unhealthy / release baton now
    InFlight --> InFlight: healthy message / coalesce into pending
    InFlight --> InFlight: result and something pending / send next
    InFlight --> Holding: result, nothing pending
    InFlight --> InFlight: result after job in disconnect-after-job / synthetic idle
    InFlight --> InFlightUnhealthy: unhealthy / defer release
    InFlightUnhealthy --> InFlight: healthy message / coalesce
    InFlightUnhealthy --> Released: result / release baton
    Released --> Released: unhealthy
    Released --> AwaitingBaton: healthy message / pending
    AwaitingBaton --> Released: unhealthy
    AwaitingBaton --> Holding: baton acquired, nothing to send
    AwaitingBaton --> InFlight: baton acquired / send pending
    Holding --> [*]: stop, context done, input closed / release baton
    Released --> [*]: stop, context done, input closed
```

`InFlight` means an action has been handed to the action loop and its result channel has not yet fired. For a job, that is the whole of acceptance and execution. A `pause` or idle action completes at once. A `disconnect` never completes; the worker stops instead.

## Operations

### dispatch.stream_pings

#### RPC and transport

- **Client:** procedure `/agentedge.v1.AgentEdgeService/StreamPings`, a server-streaming RPC: one request message, a stream of response messages ([`api/proto/agentedge.proto` L52-L54](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L52-L54), [`agentedge.connect.go` L23-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/gen/agentedgev1connect/agentedge.connect.go#L23-L39)).
- **Client:** the protocol is gRPC, not the Connect protocol, because the client passes `connect.WithGRPC()` ([`api/pings_streaming.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L41-L46)). The codec is binary Protobuf (connect-go's default, [`client.go` L325-L341](https://github.com/connectrpc/connect-go/blob/v1.21.1/client.go#L325-L341); connect-go is pinned at v1.21.1 by [`go.mod` L8](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/go.mod#L8)).
- **Client:** the HTTP method is `POST` and the request body is a single gRPC length-prefixed message with a fixed `Content-Length`; it is not streamed ([`duplex_http_call.go` L75-L103](https://github.com/connectrpc/connect-go/blob/v1.21.1/duplex_http_call.go#L75-L103), [L138-L160](https://github.com/connectrpc/connect-go/blob/v1.21.1/duplex_http_call.go#L138-L160)).

#### Base URL

- **Client:** the base URL is the API client's current endpoint with its path replaced by `/`. connect-go trims the trailing slash and appends the procedure, so an endpoint of `https://agent-edge.buildkite.com/v3` produces `https://agent-edge.buildkite.com/agentedge.v1.AgentEdgeService/StreamPings` ([`api/pings_streaming.go` L33-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L33-L46), [`agentedge.connect.go` L53-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/gen/agentedgev1connect/agentedge.connect.go#L53-L64)). Only the path is replaced; scheme, host, port and any query string are kept.
- **Client:** the endpoint is the one the worker's API client holds at the moment of each connection attempt: the endpoint returned by registration, if non-empty ([`api/client.go` L176-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L176-L195)), or an endpoint later adopted from a polling ping response ([`agent/agent_worker_ping.go` L251-L265](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L251-L265)). Each reconnect reads `a.apiClient` again ([`agent/agent_worker_streaming.go` L182](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L182)). Endpoint rotation is owned by [BK-AGENT-002](002-authentication-and-credentials.md).
- **Server (required):** the service MUST be reachable at `/agentedge.v1.AgentEdgeService/StreamPings` at the root of the same origin as the REST API endpoint. A path prefix on the REST endpoint (such as `/v3`) is not carried over.

#### HTTP version

- **Client:** the stream shares the REST API client's transport ([`api/client.go` L74-L76](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L74-L76), [L115-L122](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L115-L122)). That transport enables HTTP/1.1 always and HTTP/2 unless `--no-http2` is set; unencrypted HTTP/2 (h2c) is never enabled ([`internal/agenthttp/client.go` L69-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L69-L101)). So the stream uses HTTP/2 only over TLS with ALPN `h2`. It uses HTTP/1.1 with `--no-http2` (ALPN restricted to `http/1.1`), with an `http://` endpoint, or when the server does not negotiate `h2`. See [Go `net/http.Protocols`](https://pkg.go.dev/net/http#Protocols) for the transport semantics.
- **Client:** connect-go's gRPC client does not require HTTP/2 for server-streaming calls. It rejects HTTP/1.x responses only for bidirectional streams ([`duplex_http_call.go` L356-L366](https://github.com/connectrpc/connect-go/blob/v1.21.1/duplex_http_call.go#L356-L366)). The agent's own worker tests run the stream over HTTP/1.1: the fake server is a plain `httptest.NewServer` with no TLS ([`agent/fake_api_server_test.go` L110-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L110-L117)). The `api` package tests use HTTP/2 over TLS and assert that the request arrives as HTTP/2 ([`api/pings_streaming_test.go` L236-L249](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L236-L249)). No upstream test combines `--no-http2` with a TLS endpoint; [BK-AGENT-015](015-compatibility-and-capabilities.md) tracks that as Q-015-05.
- **Client (observed in a local experiment):** a probe program built against the baseline checkout ran a connect-go `AgentEdgeService` handler on `httptest` servers. The handler sent `resume`, then `keepalive`, then ended with `DEADLINE_EXCEEDED`. The program called `api.NewClient(...).StreamPings` with `Endpoint: <server>/v3` and `Token` set, under three setups:
  - plain `http://`: the server saw HTTP/1.1;
  - TLS with `EnableHTTP2`: the server saw HTTP/2.0;
  - TLS with `EnableHTTP2` and `DisableHTTP2: true` (the `--no-http2` setting): the server saw HTTP/1.1.

  In all three cases the client received both messages and then the final code `deadline_exceeded`. So `--no-http2` moves the stream to HTTP/1.1, and gRPC trailers arrive intact over HTTP/1.1 from a Go `net/http` server.
- **Client:** over HTTP/2, the transport sends HTTP/2 PING frames on an idle connection after 10 s and fails the connection if no reply arrives within 5 s ([`internal/agenthttp/client.go` L81-L90](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L81-L90)). This is the only liveness check the agent configures itself. The transport is a clone of Go's `http.DefaultTransport` ([L71](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L71)), whose dialer also enables TCP keep-alives (30 s in Go 1.27, [`net/http/transport.go`](https://github.com/golang/go/blob/go1.27.3/src/net/http/transport.go#L47-L51)) on both HTTP/1.1 and HTTP/2. There is no application-level read timeout on an established stream.
- **Server (required):** to deliver stream dispatch to agents that reach it over HTTP/1.1, and always for agents in `--ping-mode stream-only`, the server MUST implement gRPC over HTTP/1.1, delivering the `grpc-status` trailer through chunked transfer-encoding trailers. Without a `grpc-status` trailer the client reports `INTERNAL` (no trailers at all) or `UNKNOWN` ([`protocol_grpc.go` L718-L731](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L718-L731)). The agent treats either as a recoverable error that makes the stream unhealthy.
- **Server (inferred):** a server that streams only over HTTP/2 can still serve HTTP/1.1 agents through polling. If it rejects their stream requests with HTTP 404 or gRPC `UNIMPLEMENTED`, `auto`-mode agents fall back permanently. Any other rejection leaves them retrying at most once per 64 s window while they poll. This rests on the error mapping under [Errors and the agent's reaction](#errors-and-the-agents-reaction).
- **Open:** whether the production endpoint serves gRPC over HTTP/1.1 (Q-005-07). Coverage of `--no-http2` is also tracked by [BK-AGENT-015](015-compatibility-and-capabilities.md) as Q-015-05.

#### Authentication

- **Client:** the credential is the agent access token from registration, added as `Authorization: Token <access-token>` by the shared transport wrapper ([`internal/agenthttp/auth.go` L26-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/auth.go#L26-L65), [`api/client.go` L105-L115](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L105-L115), [L178-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L178-L189)). The fake server authenticates the stream by this header alone ([`agent/fake_api_server_test.go` L119-L124](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L119-L124)). Token semantics are owned by [BK-AGENT-002](002-authentication-and-credentials.md).
- **Server (inferred):** the codes for an invalid or revoked token (`UNAUTHENTICATED`, HTTP 401) and for a valid token that may not stream (`PERMISSION_DENIED`, HTTP 403) both end streaming for the worker; see [Errors and the agent's reaction](#errors-and-the-agents-reaction).

#### Request headers

| Header | Value | Source |
|--------|-------|--------|
| `Content-Type` | `application/grpc` | connect-go, Protobuf codec ([`protocol_grpc.go` L853-L865](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L853-L865)) |
| `Te` | `trailers` | connect-go ([`protocol_grpc.go` L259-L263](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L259-L263)) |
| `Accept-Encoding` | `identity` | connect-go: compression is per message, not per HTTP body ([`protocol_grpc.go` L249-L252](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L249-L252)) |
| `Grpc-Accept-Encoding` | `gzip` | connect-go's default compressor ([`client.go` L338-L339](https://github.com/connectrpc/connect-go/blob/v1.21.1/client.go#L338-L339), [`protocol_grpc.go` L256-L258](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L256-L258)) |
| `User-Agent` | `buildkite-agent/<version>.<build> (<os>; <arch>)` | agent, overriding connect-go's default on every request ([`api/pings_streaming.go` L18-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L18-L27), [`version/version.go` L74-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L74-L84)) |
| `Authorization` | `Token <access-token>` | shared transport |
| `Buildkite-*` | server-specified values | agent's stored request headers, snapshotted at setup ([`api/pings_streaming.go` L53-L61](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L53-L61)) |

- **Client:** the test [`TestStreamPingsSendsAgentMetadata`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L66-L100) asserts the exact `User-Agent` and `agent_version`.
- **Client:** the request carries no `Grpc-Encoding`, so the request message is never compressed ([`protocol_grpc.go` L253-L255](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L253-L255)).
- **Client:** `Grpc-Timeout` is sent only when the call's context has a deadline ([`protocol_grpc.go` L266-L274](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L266-L274)). The worker's context has none; the setup bound is enforced by a client-side timer that cancels the context, not by a deadline ([`api/pings_streaming.go` L63-L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L63-L74)). So the agent sends no `Grpc-Timeout`.
- **Client:** `Buildkite-Timeout-Milliseconds`, which REST requests carry ([`api/client.go` L275-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L275-L284); [BK-AGENT-001](001-transport-and-conventions.md)), is absent: the stream does not build its request through `newRequest`, and its context has no deadline.
- **Client:** the stored `Buildkite-*` headers are the same set used by REST requests. They are seeded from `BUILDKITE_REQUEST_HEADER_*` environment variables and replaced by registration, polling ping, and stream responses ([`api/client.go` L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155), [L197-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L228)). The header mechanism itself is owned by [BK-AGENT-002](002-authentication-and-credentials.md). An established stream is not affected by header changes from polling pings; they apply at the next connection.

#### Request message

`StreamPingsRequest` with `agent_id` set to the registration response's agent UUID and `agent_version` set to the bare release version, such as `4.15.0` ([`api/pings_streaming.go` L76-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L76-L79), [`version/version.go` L23-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L23-L25), [`agent/agent_worker_streaming.go` L182](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L182)). See [Wire format](#wire-format).

- **Client:** the baseline agent always sends `agent_version`. The proto comment states that older agents omit the field and "won't receive stream keepalives" ([`api/proto/agentedge.proto` L7-L9](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L7-L9)).
- **Server (inferred):** agents that omit `agent_version` are not sent `keepalive`, and should receive only `resume`, `pause`, `disconnect` and `job_assigned`, each with an action set. The basis is the proto comment above and the git-history note below. The baseline client itself ignores unknown actions, so this protects older agents only.
- **Server (required):** the server MUST NOT rely on `keepalive` reaching agents whose request omits `agent_version`.
- **Server (inferred):** `agent_version` is a capability signal, so the server can gate other message types by version. `agent_id` duplicates the identity already carried by the access token; whether the server checks that they agree is open (Q-005-06).

> [!NOTE]
> **From git history, not baseline behaviour.** Commit [`fbdcda3d2`](https://github.com/buildkite/agent/commit/fbdcda3d2384e12e69070d3363db75770e408a02) ("Handle ping stream keepalives without changing agent state", first contained in tag `v4.10.0`) added `agent_version`, `KeepaliveAction`, and the `keepalive` and default cases in `handle`. Its message gives the reason: "Send the clean agent version in StreamPingsRequest for server-side version gating". Before that commit, `handle` had no default case. A message with no recognised action, including a keepalive, a future action, or a message carrying only `request_headers`, therefore fell through to the debouncer as action `""`, which resumes a paused agent and marks it idle. At the baseline, such messages take the default branch and are ignored. This is the basis for the inference above about agents that omit `agent_version`; it describes pre-v4.10.0 agents, not baseline behaviour.

#### Stream setup

- **Client:** `StreamPings` does not return until the response headers and the first complete message have arrived. A timer equal to the API client's timeout runs over that whole period, and when it fires it cancels the request and fails setup with connect code `DEADLINE_EXCEEDED` ([`api/pings_streaming.go` L63-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L63-L103)). The timeout is 60 s in production: the agent sets no `api.Config.Timeout` ([`clicommand/global.go` L599-L631](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L631)), so the `agenthttp` default applies ([`internal/agenthttp/client.go` L14-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L14-L22)). [`TestStreamPingsSetupTimeout`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L102-L156) shows that no headers, headers alone, and a partial message all fail setup.
- **Client:** once the first message arrives the timer is disarmed, and the stream has no whole-response timeout. The streaming HTTP client is a copy of the API client with `Timeout` set to zero ([`api/client.go` L125-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L125-L129); [`TestStreamPingsDoesNotUseAPIClientTimeout`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L36-L64)).
- **Client:** a complete but empty message (no action, no headers) satisfies setup ([`api/pings_streaming_test.go` L164-L168](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L164-L168)). A stream that ends cleanly (`grpc-status: 0`) before any message also "succeeds": the iterator yields nothing, health is unchanged, and the backoff counter is not reset. The client treats `io.EOF` as no error ([`client_stream.go` L212-L220](https://github.com/connectrpc/connect-go/blob/v1.21.1/client_stream.go#L212-L220)). If the server keeps ending streams this way, `attempts` climbs and the window grows to 64 s. If the debouncer is still healthy and holding the baton, as it is at worker start or after a healthy stream, polling stays blocked throughout and the agent receives no dispatch at all ([`agent/agent_worker_streaming.go` L209-L221](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L209-L221), [`agent/agent_worker_debouncer.go` L81-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L81-L85), [`agent/agent_worker.go` L365-L366](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L365-L366)).
- **Server (required):** to establish a stream, the server MUST send HTTP 200, a gRPC content type, and one complete message within the agent's API timeout (60 s by default). Otherwise the attempt counts as a recoverable failure and the stream is marked unhealthy.
- **Server (inferred):** only forwarded actions reach the debouncer, and only they return it to healthy after an outage, which is what takes the baton back from the polling loop (see [Arbitration with polling](#arbitration-with-polling)). A first message that is only a keepalive or empty therefore satisfies setup but leaves an `auto`-mode agent polling. At worker start, before any outage, the debouncer already holds the baton, so until the first action arrives the agent receives no instructions at all. An action stating the agent's current state (`resume`, `pause`, or a waiting `job_assigned`) avoids both. The upstream tests always open with `resume` or `pause` ([`agent/agent_worker_test.go` L1240-L1264](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1240-L1264), [L1432-L1437](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1432-L1437)).
- **Open:** what the production server sends first (Q-005-03).
- **Server (inferred):** at worker start, and after any healthy stream ends, the debouncer holds the baton. A slow first message therefore delays all dispatch, for up to the setup timeout.

#### Response messages and their handling

Each received message is processed in two steps.

1. **Client:** the RPC client applies `request_headers` if the field is present. A present field replaces the stored `Buildkite-*` set wholesale. A present field with an empty or absent `values` map clears it. Keys that do not begin with the literal, case-sensitive prefix `Buildkite-` are dropped, and the rest are canonicalised. The client then yields the message, and only after that ends the stream if the effective header set changed ([`api/pings_streaming.go` L108-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L108-L130), [`api/client.go` L197-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L228)). Repeating the current set does not restart the stream. [`TestAgentWorker_Streaming_RequestHeadersRestartStream`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1132-L1225) covers set, repeat, and clear.
2. **Client:** the streaming loop dispatches on the `action` oneof ([`agent/agent_worker_streaming.go` L224-L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L224-L315)):

| Action | Agent behaviour | Health | Forwarded to debouncer |
|--------|-----------------|--------|------------------------|
| `resume` | Treated as "idle", internal action `""` ([L253-L254](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L253-L254)) | healthy, backoff reset | yes |
| `pause` | Logs `Pause reason: …` if `reason` is non-empty, internal action `pause` ([L256-L260](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L256-L260)) | healthy | yes |
| `disconnect` | Logs, and logs `Disconnect reason: …` if non-empty, internal action `disconnect`. After forwarding, calls `internalStop()` and leaves the loop even if the server keeps the stream open ([L262-L267](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L262-L267), [L301-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L301-L307)) | n/a (stops) | yes |
| `job_assigned` with non-empty `job.id` | Internal action `""` with that job ID ([L269-L270](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L269-L270)) | healthy | yes |
| `job_assigned` with absent `job` or empty `id` | Treated as a fault ([L271-L274](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L271-L274)) | unhealthy; stream abandoned and reconnected | as `unhealthy` |
| `keepalive` | Debug log only ([L276-L279](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L276-L279)) | healthy, backoff reset | no |
| absent or unknown action | Ignored ([L281-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L281-L284)) | healthy, backoff reset | no |
| nil message | Defensive branch: connect-go never yields a nil message after a successful receive ([L247-L249](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L247-L249)) | unhealthy | as `unhealthy` |

- **Client:** [`TestAgentWorker_Streaming_NonActionsPreservePause`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1396-L1494) shows that a keepalive or an unknown field (number 99) after a pause neither resumes the agent nor counts as idleness. [`TestAgentWorker_Streaming_Pause_Resume_Disconnect`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1339-L1394) and [`TestAgentWorker_Streaming_Disconnect`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1085-L1130) show that a disconnect ends the worker without a single polling ping.
- **Server (required):** every `job_assigned` MUST carry a `job` with a non-empty `id`; otherwise the agent discards the stream as faulty.
- **Server (inferred):** agents that send `agent_version` handle `keepalive` without any state change, so it can keep intermediaries from closing an idle stream. The client imposes no keepalive interval; the production cadence is open (Q-005-01).
- **Server (inferred):** because the baseline agent ignores unknown actions, a future action number is safe for agents that behave like the baseline. See the history note under [Request message](#request-message) for older agents.
- **Client:** a `disconnect` received while a job runs closes the worker's stop channel. The running job is not interrupted. The stop channel is watched only by the ping, streaming, debouncer and action loops and by job acquisition, never by `AcceptAndRunJob` or `RunJob` (from a search for `.stop` in `agent/`; see the comment at [`agent/agent_worker.go` L523-L530](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L523-L530)). The action loop blocks in `AcceptAndRunJob` until the job ends ([`agent/agent_worker_action.go` L177](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L177)). The worker then returns and the agent pool calls the disconnect API ([`agent/agent_pool.go` L124-L131](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L124-L131); [BK-AGENT-003](003-agent-lifecycle.md)). Unlike a local graceful stop, this path does not call the agent stop API ([`agent/agent_worker.go` L426-L451](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L426-L451)). What the action loop does with a `disconnect` is owned by [BK-AGENT-004](004-dispatch-polling.md).

#### Response validation and compression

- **Client:** connect-go accepts a response only if the HTTP status is 200 and `Content-Type` is `application/grpc` or `application/grpc+proto` ([`protocol_grpc.go` L675-L708](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L675-L708), [L1011-L1036](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L1011-L1036)). Any other content type is `UNKNOWN`, or `INTERNAL` for a different gRPC codec, and either is recoverable.
- **Client:** response messages may be gzip-compressed if the server sets `Grpc-Encoding: gzip`. Any other encoding fails as `INTERNAL` ([`protocol_grpc.go` L692-L704](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L692-L704)).
- **Open:** whether the production server compresses response messages (Q-005-10).
- **Client:** the client reads the final status from the `grpc-status` and `grpc-message` trailers. It also accepts a trailers-only response, with no body and the status in the response headers ([`protocol_grpc.go` L385-L400](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol_grpc.go#L385-L400)).
- **Server (required):** the server MUST respond with status 200, a gRPC Protobuf content type, gRPC length-prefixed Protobuf messages, and a `grpc-status` trailer. Response compression is optional, and if used MUST be `gzip`.

#### Errors and the agent's reaction

Non-200 HTTP statuses are mapped to codes before the agent sees them ([`protocol.go` L401-L424](https://github.com/connectrpc/connect-go/blob/v1.21.1/protocol.go#L401-L424)). The agent then classifies the code ([`agent/agent_worker.go` L182-L201](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L182-L201), [`agent/agent_worker_streaming.go` L182-L203](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L182-L203), [L229-L245](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L229-L245)):

| Condition | gRPC code (HTTP equivalent) | Agent reaction |
|-----------|-----------------------------|----------------|
| Unrecoverable, at setup or mid-stream | `UNAUTHENTICATED` (401), `PERMISSION_DENIED` (403), `UNIMPLEMENTED` (404) | Streaming loop returns the error. `auto`: logged at info, the error is discarded, and polling continues alone for the rest of the worker's life. `stream-only`: logged at error, and the worker's `Start` returns the error ([`agent/agent_worker.go` L335-L356](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L335-L356)) |
| Mid-stream, after at least one message | `DEADLINE_EXCEEDED` | Routine end: reconnect, health unchanged, no outage logged |
| Setup timeout, or server status before any message | `DEADLINE_EXCEEDED` | Recoverable failure: unhealthy |
| Clean end | `OK` | Reconnect, health unchanged |
| Anything else | e.g. `UNAVAILABLE` (429, 502, 503, 504), `INTERNAL` (400; also HTTP/2 `RST_STREAM INTERNAL_ERROR`), `UNKNOWN` (other statuses), `CANCELED`, network errors | Unhealthy: baton handed to polling in `auto`; reconnect with backoff |

- **Client:** `INTERNAL` is deliberately recoverable, because transport resets from load balancers surface as `INTERNAL` ([`agent/agent_worker.go` L187-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L187-L190)).
- **Client:** in `stream-only` mode the debouncer exits when the streaming loop closes its channel, the action loop exits once both inputs are closed, and the worker stops ([`agent/agent_worker_action.go` L37-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L37-L42)).
- **Client:** the reverse holds in `auto` mode. If the ping loop stops on an unrecoverable polling error ([BK-AGENT-004](004-dispatch-polling.md)), only its channel to the action loop closes. The streaming loop, debouncer and action loop keep running, so the worker continues on the stream alone ([`agent/agent_worker_ping.go` L133-L141](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L133-L141), [`agent/agent_worker_action.go` L37-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L37-L42), [L56-L62](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L56-L62)). From then on, an unhealthy stream releases the baton to nobody, as in `stream-only` mode. The worker's `Start` returns the joined error only once every loop has ended ([`agent/agent_worker.go` L390-L400](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L390-L400)). [`TestAgentWorker_UnrecoverableErrorInPing`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L981-L1028) stops the worker only because its fake server has no streaming route: the stream gets HTTP 404, which is `UNIMPLEMENTED`, and falls back first.
- **Client:** tests: [`TestAgentWorker_Streaming_UnrecoverableError_Fallback`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1763-L1813) (`PERMISSION_DENIED` gives exactly one polling ping, then a polled disconnect); [`TestAgentWorker_Streaming_RecoverableError_Fallback_Resume`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1815-L1870) (`UNAVAILABLE`, then a successful reconnect); [`TestAgentWorker_Streaming_LogsOnlyHealthChanges`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1227-L1337) (mid-stream `DEADLINE_EXCEEDED` is not an outage, and repeated failures log once).
- **Server (inferred):** the agent treats a `DEADLINE_EXCEEDED` or `OK` end after at least one message as routine. The client comment says the deadline-exceeded end is something "we want to happen every so often" ([`agent/agent_worker_streaming.go` L237-L242](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L237-L242)), and commit [`f479deaee`](https://github.com/buildkite/agent/commit/f479deaee0699aafe0d04590510443fd40383cfc) is titled "Allow server-managed ping stream lifetimes". Ending with any other code is read as an outage and hands dispatch to polling until a new stream delivers an action.
- **Open:** what lifetime the production server enforces, and with which code it ends streams (Q-005-02).
- **Server (inferred):** only `UNIMPLEMENTED` (HTTP 404), `UNAUTHENTICATED` (401) and `PERMISSION_DENIED` (403) stop an agent from retrying the stream. Of these, only `UNIMPLEMENTED` does not suggest a credential problem. Every other error leaves `auto`-mode agents retrying the stream indefinitely, at most once per 64 s window, while they poll.

#### Reconnect and backoff

- **Client:** before each attempt the loop computes `window = 1 s << min(attempts, 6)` (1, 2, 4, 8, 16, 32, then 64 s). It increments `attempts`, waits a uniformly random jitter in `[0, window)`, connects, and after the stream ends waits out the rest of the window before the next iteration ([`agent/agent_worker_streaming.go` L51-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L51-L120)). Attempts therefore start at most once per window, and the start times are spread uniformly within it.
- **Client:** any healthy message (an action, a keepalive or an unknown action) sets `attempts` to 0 ([L161-L176](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L161-L176)). The window's end timer starts before the connection attempt ([L69-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L69-L70)). So after a stream that delivered a healthy message ends, the loop first waits for whatever remains of the window in which that attempt started. It then jitters in `[0, 1 s)`, because `attempts` is 0 and the next window is 1 s. A stream that outlives its window therefore reconnects within `[0, 1 s)`. A stream that ends early in a long window, such as the first stream after several failures, waits out the rest of that window, up to 64 s. This applies alike to header-change restarts, `DEADLINE_EXCEEDED` ends and clean ends. Failures without an intervening healthy message double the window up to 64 s. A setup that closes cleanly with no messages does not reset `attempts`.
- **Client:** a stopping agent cancels the stream context, which the server sees as a cancelled request (HTTP/2 `RST_STREAM`, or a closed HTTP/1.1 connection). The loop exits without counting that as an outage ([L30-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L30-L37), [L137-L159](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L137-L159); [`TestStreamPingsCancellation`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L158-L234)).
- **Client:** the stream is not retried within an attempt; connect-go does not retry. Cross-cutting retry policy is in [BK-AGENT-014](014-error-handling-and-reliability.md).

#### Ordering, delivery and idempotency

- **Client:** the protocol has no acknowledgement. The only signal that the agent acted on `job_assigned` is the subsequent `job.accept` call ([BK-AGENT-006](006-job-acquisition.md)). Messages the server wrote but the agent never received before a stream broke are lost.
- **Client:** the debouncer does not deduplicate job IDs. Every `job_assigned` with a non-empty ID is appended to a queue, and each queued ID is eventually handed to the action loop ([`agent/agent_worker_debouncer.go` L108-L142](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L108-L142)). In normal mode the action loop calls accept for each one ([`agent/agent_worker_action.go` L174-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L174-L189)), so a duplicate `job_assigned` produces a second accept attempt for the same job once the first has finished. In disconnect-after-job mode, the first action after a completed job disconnects the agent; a second assigned job is logged as an error and not accepted ([`agent/agent_worker_action.go` L155-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L155-L163)).
- **Client:** the debouncer's queue survives stream reconnects and unhealthy periods. A job delivered on the stream shortly before the stream failed can be dispatched later, after the polling loop has handed out other work, or the same job.
- **Server (inferred):** because the agent does not deduplicate, a server that re-sends an unaccepted assignment causes a second accept call. The agent retries retryable accept errors up to 30 times, 5 s apart ([`agent/agent_worker_action.go` L204-L223](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L204-L223)). A retryable error for an already-accepted job therefore stalls the agent for about 150 s; a non-retryable error ends the attempt at once. Accept semantics are owned by [BK-AGENT-006](006-job-acquisition.md).
- **Open:** whether the production server re-sends unaccepted assignments (Q-005-04).
- **Client:** a failed accept leaves a streaming agent waiting. The action loop logs the error and reports it on the result channel ([`agent/agent_worker_action.go` L177-L189](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L177-L189)). The debouncer treats an error result as nothing special: it neither re-queues the job nor asks for work ([`agent/agent_worker_debouncer.go` L158-L162](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L158-L162)). The polling loop's "bail out, re-ping, and try the whole process again" ([`agent/agent_worker_action.go` L204-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L204-L206)) has no stream equivalent. The agent acts again only when the server pushes another action, or when an outage hands dispatch to polling.
- **Open:** how the production server re-dispatches after a rejected or failed accept on a streaming agent (Q-005-11).
- **Server (inferred):** the agent is not built to receive a second `job_assigned` before the current job has finished. The debouncer comment says the backend "should never try to dispatch more jobs before the existing ones have run" ([`agent/agent_worker_debouncer.go` L52-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L52-L55)). Extra assignments are queued and run in order.
- **Client:** after a job finishes, a streaming agent does not ask for more work. The polling loop pings again right after a job ([`agent/agent_worker_ping.go` L164-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L164-L192)), but the stream has no request side. A streaming agent receives its next work only when the server pushes it. The job finish call is described in [BK-AGENT-007](007-job-execution-lifecycle.md).

## Arbitration with polling

### Baton

- **Client:** the baton is a one-slot channel used as a mutex that can appear in `select`, with two actors: `debouncer` and `ping` ([`agent/baton.go` L5-L72](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/baton.go#L5-L72); [`TestBaton_NoDroppedBatonDeadlock`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/baton_test.go#L10-L43)). Only the holder may hand an action to the action loop.
- **Client:** in `auto` and `stream-only` modes the debouncer takes the baton before any loop starts ([`agent/agent_worker.go` L361-L377](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L361-L377)). The stream is presumed healthy until proven otherwise, so no polling ping happens at start-up while the stream is setting up.
- **Client:** the ping loop takes the baton before each ping and holds it until the resulting action, including a whole job, completes ([`agent/agent_worker_ping.go` L103-L127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L103-L127)). Between pings it waits for the ping interval and jitter without the baton, which gives a healthy debouncer the chance to take it.
- **Client:** the debouncer gives the baton up only when the stream reports unhealthy, and only once no action it sent is still in progress ([`agent/agent_worker_debouncer.go` L87-L106](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L87-L106), [L146-L156](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L146-L156); [`TestDebouncer_StreamUnhealthyDuringAction_ReleasesBaton`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer_test.go#L12-L83)). It tries to take the baton back whenever its last forwarded message was healthy ([L81-L85](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L81-L85)). It also releases the baton on exit ([L41-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L41-L45)).
- **Client:** the debouncer's `healthy` flag is set only by forwarded messages (`healthy = !msg.unhealthy`, [L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L93)). A keepalive or unknown action, which is not forwarded, cannot end polling after an outage.
- **Client:** in `stream-only` mode there is no ping loop. An unhealthy stream releases the baton to nobody, and pending actions wait until the stream is healthy again.
- **Client:** when the debouncer exits (agent stop, context done, or the streaming loop closing its channel after an unrecoverable error), its deferred release gives up the baton even if an action it sent is still running ([`agent/agent_worker_debouncer.go` L36-L45](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L36-L45), [L87-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L87-L91)). In `auto` mode, after an unrecoverable stream error during a job, the ping loop can take the baton and ping while the job is still running. The action it receives waits until the action loop finishes the job.

### Debouncer coalescing

The debouncer sits between the streaming loop and the action loop, so that the stream keeps being read while an action, usually a job, runs ([`agent/agent_worker_debouncer.go` L7-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L7-L29)). It keeps one pending action (`""` meaning resume or next job, `pause`, or `disconnect`), a FIFO queue of job IDs, and a flag saying whether anything is pending.

- **Client:** with nothing pending, a healthy message becomes the pending action, and its job ID, if any, is queued ([L108-L116](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L108-L116)).
- **Client:** with something pending, `disconnect` wins and is never replaced. Otherwise the new action replaces the pending one: pause after resume becomes pause, resume after pause becomes resume, and `job_assigned` counts as resume. Job IDs are always appended ([L118-L142](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L118-L142)).
- **Client:** the debouncer sends when it is healthy, holds the baton, has nothing in progress, and has something pending. A job ID goes out only with a pending action of `""`. After a job is sent, `pending` stays true while jobs remain queued. After a `pause` or `disconnect` is sent, queued jobs stay queued and `pending` becomes false ([L186-L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L186-L218)).
- **Client:** coalescing only happens while the debouncer cannot send at once: during an action in progress (a running job), while the ping loop holds the baton, or while the stream is unhealthy. When the agent is idle and healthy, each message is forwarded as it arrives.
- **Client:** after a job, at most one non-job action is delivered: whatever the last pause or resume during the job left pending. If nothing arrived during the job, nothing is delivered.
- **Client:** in disconnect-after-job mode, after a job completes successfully with nothing pending, the debouncer synthesises an idle action, so that the action loop disconnects promptly without waiting for another stream message ([L164-L181](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_debouncer.go#L164-L181); [`TestAgentWorker_Streaming_DisconnectAfterJob_PromptDisconnect`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1664-L1761)). An acquire-job agent's single job runs before the loops start and never passes through the debouncer ([`agent/agent_worker.go` L295-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L318); [`TestAgentWorker_Streaming_Start_AcquireJob_Pause_Unpause`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1496-L1571)).

Worked consequences for a server, all **Client** behaviour derived from the rules above:

- `job_assigned J`, then `pause` while a previous job runs: the agent is paused when the job ends, and J stays queued in the agent. A later `resume` or `job_assigned` dispatches J, possibly long after the server stopped expecting it. Whether the production server ever sends such a sequence is open (Q-005-08).
- `pause`, then `job_assigned J` while a job runs: the pause is discarded and J runs.
- `job_assigned J` while the agent is idle and paused: J is forwarded at once. How the action loop handles a job while paused is owned by [BK-AGENT-004](004-dispatch-polling.md).
- `disconnect` at any point: the streaming loop stops the worker at once, whatever the debouncer holds.

### Polling and streaming delivering the same job

- **Client:** in `auto` mode both channels can be active across one outage. The polling loop can receive job J from `GET /ping` and hold the baton for the whole job. Meanwhile the stream reconnects and delivers `job_assigned J`, which the debouncer queues. When the polled job finishes and the ping loop releases the baton, the debouncer takes it and dispatches J again, so the agent calls accept for J a second time.
- **Open:** whether the production server returns jobs to `/ping` while the same agent has an open stream, and which channel it treats as authoritative (Q-005-09). Accept-time handling of the resulting duplicate is described in [BK-AGENT-006](006-job-acquisition.md).

## Wire format

Messages are proto3 binary Protobuf in gRPC length-prefixed framing: one byte compressed-flag (`0`, or `1` with `Grpc-Encoding`), a four-byte big-endian length, then the message ([`api/pings_streaming_test.go` L111-L112](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L111-L112), [L166-L167](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L166-L167)). The schema is [`api/proto/agentedge.proto`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L1-L54) and the generated code is [`api/proto/gen/agentedge.pb.go`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/gen/agentedge.pb.go). JSON names are the protojson names; they do not appear on the wire.

### `agentedge.v1.StreamPingsRequest`

| # | Field | JSON name | Type | Presence | Default | Notes |
|---|-------|-----------|------|----------|---------|-------|
| 1 | `agent_id` | `agentId` | `string` | always set by the agent | `""` | Registration response agent UUID |
| 2 | `agent_version` | `agentVersion` | `string` | always set by the baseline agent | `""` | Bare release version, without the build-number suffix of `User-Agent` |

### `agentedge.v1.StreamPingsResponse`

| # | Field | JSON name | Type | Presence | Notes |
|---|-------|-----------|------|----------|-------|
| 1 | _reserved_ `endpoint` | — | — | reserved | **Client:** the agent's proto reserves number 1 and the name `endpoint`. In git history the field was never defined in this repository: it is absent from the first vendored proto ([`056a17d70`](https://github.com/buildkite/agent/commit/056a17d70dd40b13518b96318d61b38f3ee29bb0)), and [`c3ea8aa53`](https://github.com/buildkite/agent/commit/c3ea8aa53d4a6590f4a54b54f97deb71de14882e) reserved it. The baseline client decodes number 1 as an unknown field. **Open:** why it is reserved (Q-005-12) |
| 2 | `resume` | `resume` | `ResumeAction` | oneof `action` | Idle or resume |
| 3 | `pause` | `pause` | `PauseAction` | oneof `action` | |
| 4 | `disconnect` | `disconnect` | `DisconnectAction` | oneof `action` | |
| 5 | `job_assigned` | `jobAssigned` | `JobAssignedAction` | oneof `action` | |
| 7 | `keepalive` | `keepalive` | `KeepaliveAction` | oneof `action` | Only for agents that sent `agent_version` |
| 6 | `request_headers` | `requestHeaders` | `RequestHeaders` | optional message, outside the oneof | Absent means no change; present replaces the whole set |

The `action` oneof may be unset; the agent then ignores the action but still applies `request_headers`. Field 6 sits outside the oneof, so a message may carry both an action and new headers, and the agent processes the action before restarting.

### Nested messages

| Message | # | Field | Type | Notes |
|---------|---|-------|------|-------|
| `RequestHeaders` | 1 | `values` | `map<string, string>` | Keys must begin with the case-sensitive `Buildkite-`; others are dropped. Empty map clears all stored headers |
| `ResumeAction` | — | — | — | Empty |
| `PauseAction` | 1 | `reason` | `string` | Logged at info if non-empty |
| `DisconnectAction` | 1 | `reason` | `string` | Logged at info if non-empty |
| `JobAssignedAction` | 1 | `job` | `Job` | Required by the agent; absent is a fault |
| `KeepaliveAction` | — | — | — | Empty; "Keeps the stream active without changing agent state" |
| `Job` | 1 | `id` | `string` | Job UUID; empty is a fault |

### Examples

The examples are protojson renderings for readability; the wire carries binary Protobuf.

Request:

```json
{ "agentId": "0199d3a0-5b1e-7c41-9f7e-2f6b8d1c4a10", "agentVersion": "4.15.0" }
```

First message, agent free to work:

```json
{ "resume": {} }
```

Job dispatch with a header rotation in the same message (the agent forwards the job, then reconnects with the new headers):

```json
{
  "jobAssigned": { "job": { "id": "0199d3a1-0c2f-7a8b-b1d4-6e5f3a2c9d87" } },
  "requestHeaders": { "values": { "Buildkite-Edge-Shard": "7" } }
}
```

Pause, disconnect, keepalive:

```json
{ "pause": { "reason": "Paused by an administrator" } }
```

```json
{ "disconnect": { "reason": "Agent stopped from the dashboard" } }
```

```json
{ "keepalive": {} }
```

The smallest valid first message is an empty `StreamPingsResponse`, framed as five bytes:

```text
00 00 00 00 00
```

## Configuration and gates

| Setting | Effect on this RPC |
|---------|--------------------|
| `--ping-mode` / `BUILDKITE_AGENT_PING_MODE` | `auto` (default): stream, poll, and debouncer all run, with the stream preferred. `stream-only`: no polling, and unrecoverable stream errors stop the worker. `poll-only` (alias `ping-only`): no stream ([`clicommand/agent_start.go` L68-L80](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L68-L80), [L797-L802](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L797-L802), [L911-L918](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L911-L918); [`agent/agent_worker.go` L24-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L24-L27)) |
| `--no-http2` / `BUILDKITE_NO_HTTP2` | Stream runs over HTTP/1.1 ([`clicommand/global.go` L55-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L55-L59)) |
| `--endpoint` / `BUILDKITE_AGENT_ENDPOINT` | Sets the origin of the stream (after registration may override it) and decides whether `streaming-pings` is advertised |
| `--no-feature-reporting` | Suppresses the `streaming-pings` feature; does not stop streaming |
| `--disconnect-after-job` | Enables the debouncer's synthetic idle action |
| `BUILDKITE_REQUEST_HEADER_*` | Initial `Buildkite-*` headers sent on the stream |

- **Client:** the `streaming-pings` feature is advertised at registration only when feature reporting is on, the configured `--endpoint` host is exactly `agent-edge.buildkite.com` (no port), and the ping mode is not `poll-only` ([`clicommand/agent_start.go` L243-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L243-L258)). Feature advertisement is owned by [BK-AGENT-015](015-compatibility-and-capabilities.md).
- **Client:** whether the agent streams does _not_ depend on that feature. In `auto` and `stream-only` the worker opens the stream against any endpoint ([`agent/agent_worker.go` L361-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L361-L380)). An agent pointed at a third-party backend therefore calls `StreamPings` without having advertised `streaming-pings`. An agent that has fallen back permanently still advertised it at registration.
- **Server (inferred):** `streaming-pings` cannot serve as a capability signal for a backend at another host. The request's existence, `agent_version`, and `User-Agent` are what such a server can observe. A backend that answers the path with HTTP 404 or gRPC `UNIMPLEMENTED` makes `auto`-mode agents stop trying.
- **Open:** how the production server uses the `streaming-pings` feature (Q-005-05).
- **Client:** no experiment gates streaming at this commit; `internal/experiments` has no streaming entry.

## Open questions

- **Q-005-01** — What keepalive interval does the production server use, and which intermediary idle timeout does it target? The client imposes none.
- **Q-005-02** — What maximum stream lifetime does the production server enforce, and does it end streams with `DEADLINE_EXCEEDED`, `OK`, or both? The client tolerates either after at least one message.
- **Q-005-03** — What does the production server send as the first message on a new stream: the agent's current state (`resume`, `pause`, or a pending `job_assigned`), or sometimes a keepalive? Only an action restores debouncer health after an outage.
- **Q-005-04** — Does the production server re-send an unaccepted `job_assigned` on every new stream (at-least-once), and how does it handle the duplicate accept that the debouncer's lack of deduplication can then cause?
- **Q-005-05** — How does the production server use the `streaming-pings` feature, given that agents stream regardless of it and only advertise it for `agent-edge.buildkite.com`? For example, does it decide per agent whether to dispatch over the stream or `/ping`?
- **Q-005-06** — Does the server check that `agent_id` matches the agent identified by the access token, and with what code does it reject a mismatch?
- **Q-005-07** — Does the production endpoint serve gRPC over HTTP/1.1, as `--no-http2` agents require, and what does it return when it does not?
- **Q-005-08** — Does the production server ever send `pause` after `job_assigned` for a job the agent has not yet accepted? If so, it must expect the agent to keep that job queued and dispatch it on the next `resume`.
- **Q-005-09** — While an agent has an open, healthy stream, can `/ping` (used when the debouncer reports unhealthy) return the same job the stream assigned? Which channel does the server consider authoritative?
- **Q-005-10** — Does the production server compress response messages (`Grpc-Encoding: gzip`)?
- **Q-005-11** — After a streaming agent's accept fails or is rejected, how and when does the production server dispatch work to it again? The agent does not re-queue the job or ask for work.
- **Q-005-12** — Why does the agent's proto reserve field 1 `endpoint` in `StreamPingsResponse`? Did a server-side schema once define it, for example for endpoint rotation over the stream?
