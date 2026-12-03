---
id: BK-AGENT-003
title: Agent Registration and Lifecycle
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/agents.go
    - api/heartbeats.go
    - api/tracing.go
    - api/client.go
    - api/retryable.go
    - core/client.go
    - core/client_test.go
    - core/controller.go
    - core/job_controller.go
    - clicommand/commands.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
    - agent/agent_worker.go
    - agent/agent_worker_heartbeat.go
    - agent/agent_worker_action.go
    - agent/agent_worker_ping.go
    - agent/agent_pool.go
    - agent/agent_watchdog.go
    - agent/agent_watchdog_test.go
    - agent/idle_monitor.go
    - agent/idle_monitor_test.go
    - agent/tags.go
    - agent/tags_test.go
    - agent/k8s_tags_test.go
    - agent/gcp_meta_data_test.go
    - api/client_test.go
    - agent/integration/job_environment_integration_test.go
    - clicommand/agent_stop_test.go
    - clicommand/agent_pause_test.go
    - clicommand/agent_resume_test.go
    - agent/k8s_tags.go
    - agent/control_plane_job_logs.go
    - agent/control_plane_tracing.go
    - agent/job_runner.go
    - agent/agent_worker_test.go
    - agent/agent_worker_stop_test.go
    - agent/fake_api_server_test.go
    - clicommand/agent_start.go
    - clicommand/agent_start_test.go
    - clicommand/agent_stop.go
    - clicommand/agent_pause.go
    - clicommand/agent_resume.go
    - clicommand/global.go
    - internal/concurrently/map.go
    - internal/system/version_dump.go
    - internal/system/version_dump_windows.go
    - version/version.go
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-004
  - BK-AGENT-005
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-008
  - BK-AGENT-014
  - BK-AGENT-015
status: reviewed
---

# BK-AGENT-003: Agent Registration and Lifecycle

## Summary

This specification covers an agent's life against the control plane, from registration to disconnection. An "agent" here means one registered worker. A single `buildkite-agent start` process registers one worker per `--spawn` slot, and each worker has its own identity, access token and lifecycle.

The lifecycle is unconditional for every agent started with `buildkite-agent start`. It has four steps:

1. **Register** (`agent.register`) with a registration token. The response gives the worker its identity, an access token and timing intervals.
2. **Connect** (`agent.connect`) with the access token.
3. **Run.** The worker sends periodic heartbeats (`agent.heartbeat`) and, in parallel, receives work through dispatch. Dispatch is specified in [BK-AGENT-004](004-dispatch-polling.md) and [BK-AGENT-005](005-dispatch-streaming.md).
4. **Disconnect** (`agent.disconnect`) when the worker ends.

Two further operations change a running agent:

- When the process is asked to stop gracefully, the worker reports this with `agent.stop`.
- Jobs can run the CLI commands `buildkite-agent stop`, `pause` and `resume`. These send `agent.stop`, `agent.pause` and `agent.resume` to the control plane, which then changes the agent's behaviour through dispatch.

The `core` package is a library driver that uses a smaller subset: register, connect, acquire, run, disconnect. It sends no heartbeats and no pings ([`core/controller.go` L22-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L22-L91); job calls via [`core/job_controller.go` L36-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L36-L64)).

Run modes (`--acquire-job`, `--disconnect-after-job`, `--disconnect-after-idle-timeout`, `--disconnect-after-uptime`) change what is registered and when the worker disconnects. They are summarised in [Run modes](#run-modes).

Credentials are owned by [BK-AGENT-002](002-authentication-and-credentials.md). Transport, headers and error bodies are owned by [BK-AGENT-001](001-transport-and-conventions.md). Feature semantics are owned by [BK-AGENT-015](015-compatibility-and-capabilities.md).

## Interaction sequences

### Long-running agent (default mode)

```mermaid
sequenceDiagram
    autonumber
    participant P as agent start process
    participant W as AgentWorker (one per spawn)
    participant S as Control plane

    P->>P: FetchTags (cloud/host sources), Features()
    par one registration per spawn slot, concurrently
        P->>S: POST /register (registration token)
        S-->>P: 200 {id, name, access_token, endpoint, intervals, ...}
    end
    P->>P: run agent-startup hook (BUILDKITE_AGENT_IDS / NAMES)
    par each worker concurrently
        W->>S: POST /connect (access token, no body)
        S-->>W: 2xx (body ignored)
        par heartbeat loop
            loop every heartbeat_interval
                W->>S: POST /heartbeat {"sent_at": ...}
                S-->>W: 2xx {"sent_at": ..., "received_at": ...}
            end
        and dispatch loops (BK-AGENT-004 / 005)
            W->>S: GET /ping and/or StreamPings
            S-->>W: idle / job / pause / disconnect
        end
        Note over W: action loop ends (disconnect action, idle timeout, uptime, stop)
        W->>S: POST /disconnect (up to 4 attempts, 1 s apart)
    end
    P->>P: run agent-shutdown hook
```

### Acquire-job mode

```mermaid
sequenceDiagram
    autonumber
    participant W as AgentWorker (spawn = 1)
    participant S as Control plane

    W->>S: POST /register {ignore_in_dispatches: true, features: [..., "acquire-job", ...]}
    alt 422 {"message":"Job is not eligible for job acquisition registration"}
        S-->>W: 422
        Note over W: no connect, no disconnect, process exits 27
    else 2xx
        S-->>W: registration response
        W->>S: POST /connect
        Note over W: heartbeat loop starts
        W->>S: PUT /jobs/{id}/acquire (BK-AGENT-006)
        alt acquire rejected (422)
            S-->>W: 422
            W->>S: POST /disconnect
            Note over W: exit 27
        else acquired
            S-->>W: job
            Note over W,S: start, logs, finish (BK-AGENT-007 / 008)
            loop until an action other than "pause"
                W->>S: GET /ping
                S-->>W: pause (stays alive) / other
            end
            W->>S: POST /disconnect
        end
    end
```

### Graceful shutdown (first SIGTERM or SIGINT)

```mermaid
sequenceDiagram
    autonumber
    participant OS as Signal
    participant W as AgentWorker
    participant J as Job runner
    participant S as Control plane

    OS->>W: SIGTERM / SIGINT (first)
    W->>W: StopGracefully(): close stop channel
    par async graceful-stop report (5 s timeout, single attempt)
        W->>S: POST /stop {}
        S-->>W: any status (failure only logged)
    and running job (if any) continues to completion
        J->>S: job finish (BK-AGENT-007)
    end
    Note over W: ping, stream and action loops exit, heartbeat loop cancelled
    W->>W: Disconnect() waits for the /stop report to finish
    W->>S: POST /disconnect
```

### Forced shutdown (second SIGTERM/SIGINT, any SIGQUIT, or first SIGTERM under the Kubernetes executor)

```mermaid
sequenceDiagram
    autonumber
    participant OS as Signal
    participant W as AgentWorker
    participant J as Job runner
    participant S as Control plane

    OS->>W: SIGQUIT, or second SIGTERM/SIGINT
    W->>W: StopUngracefully(): close stop channel
    W->>J: Cancel(CancelReasonAgentStopping) (blocks until cancelled)
    J->>S: job finish with signal details (BK-AGENT-007)
    W->>S: POST /disconnect
    Note over W: no POST /stop is sent on this path<br/>(unless an earlier graceful stop already sent one)
    Note over OS,W: if the process has not exited after cancel grace period + 1 s, os.Exit(1)
    OS->>W: third SIGTERM/SIGINT: os.Exit(1) immediately, without disconnect
```

### Unrecoverable heartbeat

```mermaid
sequenceDiagram
    participant W as AgentWorker
    participant S as Control plane
    W->>S: POST /heartbeat
    S-->>W: any non-2xx status other than 429 or 5xx (for example 401, 404)
    Note over W: StopUngracefully(): cancels any running job
    W->>S: POST /disconnect (up to 4 attempts, even if the token is now invalid)
```

### `core` package driver

```mermaid
sequenceDiagram
    participant C as core.Controller user
    participant S as Control plane
    C->>S: POST /register {ignore_in_dispatches: true, features: ["agent-core"]}
    C->>S: POST /connect
    C->>S: PUT /jobs/{id}/acquire (BK-AGENT-006)
    C->>S: PUT /jobs/{id}/start, POST /jobs/{id}/chunks, PUT /jobs/{id}/finish (BK-AGENT-007 / 008)
    C->>S: POST /disconnect (Close)
    Note over C,S: no heartbeats, no pings
```

## State machines

### Worker lifecycle

```mermaid
stateDiagram-v2
    [*] --> Registering
    Registering --> [*]: non-retryable error, 5 min deadline, or JAT 422 (exit 27)
    Registering --> Registered: 2xx
    Registered --> [*]: startup hook failed, or a sibling registration failed (never connected)
    Registered --> Connecting
    Connecting --> Failed: 10 attempts exhausted (no disconnect sent)
    Connecting --> Running: 2xx
    state Running {
        [*] --> Idle
        Idle --> Busy: job dispatched and accepted / acquired
        Busy --> Idle: job finished
        Idle --> Paused: dispatch action "pause"
        Paused --> Idle: any other action
        Paused --> Paused: "pause"
    }
    Running --> StoppingGracefully: SIGTERM/SIGINT (first) → POST /stop {}
    StoppingGracefully --> Cancelling: second signal / SIGQUIT
    Running --> Cancelling: SIGQUIT, unrecoverable heartbeat
    Running --> Disconnecting: "disconnect" action, idle timeout, uptime reached (not paused), acquire-job done, disconnect-after-job done
    StoppingGracefully --> Disconnecting: current job finished (or no job)
    Cancelling --> Disconnecting: job cancelled
    Disconnecting --> [*]: POST /disconnect (≤ 4 attempts)
    Failed --> [*]
```

**Client:** The `Idle`/`Busy` states are tracked in `agentWorkerState` and exposed through `/status.json` ([`agent/agent_worker.go` L134-L165](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L134-L165), [`agent/agent_pool.go` L159-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L159-L197)). `Paused` is local to the action loop. While paused, the worker keeps pinging and heartbeating ([`agent/agent_worker_action.go` L115-L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L115-L143)).

### Signal handling

| Signal | Effect |
|--------|--------|
| SIGTERM / SIGINT (first) | `StopGracefully` on every worker. Under the Kubernetes executor `interruptCount` starts at 1, so the first SIGTERM is already the forced stop and the second exits immediately ([`clicommand/agent_start.go` L1595-L1598](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1595-L1598)). |
| SIGTERM / SIGINT (second) | `StopUngracefully` on every worker, concurrently. A watchdog calls `os.Exit(1)` after `cancel-signal-timeout + cancel-cleanup-timeout + 1 s`. |
| SIGTERM / SIGINT (third; second under the Kubernetes executor) | `os.Exit(1)` immediately. No disconnect is sent. **Server (inferred):** the server then treats these agents as lost; this rests only on the agent's own log text ("agents will be considered lost", [`clicommand/agent_start.go` L1630-L1634](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1630-L1634)). See Q-003-04 and Q-003-08. |
| SIGQUIT | Same as the second SIGTERM. |
| SIGHUP | Registered with the signal handler, then ignored. |

Source: [`clicommand/agent_start.go` L1568-L1646](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1568-L1646), [L1494-L1503](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1494-L1503). The root context is cancelled only when the command returns ([L859-L860](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L859-L860)), so signals do not cancel in-flight API calls, and `POST /disconnect` runs on a live context.

**Client:** the handler is installed with `signal.Notify` only after registration and the `agent-startup` hook ([`clicommand/agent_start.go` L1502](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1502), [`clicommand/agent_start.go` L1575-L1588](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1575-L1588)). A SIGTERM or SIGINT during registration or the startup hook gets Go's default behaviour: the process dies at once, and any registrations that already succeeded are abandoned without connect or disconnect (see Q-003-04).

## Operations

All seven operations use the JSON-over-HTTP conventions of [BK-AGENT-001](001-transport-and-conventions.md). In particular:

- When the request body argument is `nil`, no body and no `Content-Type` are sent ([`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)).
- Response bodies are decoded only for `agent.register` and `agent.heartbeat` ([`api/client.go` L348-L387](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L348-L387)).
- A 2xx response whose body fails to decode becomes an `UndecodableResponseError`. That error is classified as retryable ([`api/retryable.go` L50-L57](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L50-L57), [L99-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L99-L120)).

### agent.register

**Method and path:** `POST /register`, relative to the configured endpoint (default `https://agent-edge.buildkite.com/v3`, [`clicommand/global.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L29)). Client: [`api/agents.go` L46-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L46-L59).

**Credential:** `registration-token` (`--token`). Under acquire-job mode this may be a job acquisition token. Token kinds are covered in [BK-AGENT-002](002-authentication-and-credentials.md).

**Request body:** `AgentRegisterRequest`. See [Wire format](#register-request). The fields are populated as follows.

- `name`
  - **Client:** `--name` / `BUILDKITE_AGENT_NAME` (default empty), with every `%spawn` replaced by the 1-based spawn index ([`clicommand/agent_start.go` L1391-L1392](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1391-L1392)). No other placeholder is substituted by the agent. The packaged config files ship `name="%hostname-%spawn"`, so `%hostname` reaches the server literally.
  - **Server (inferred):** the server expands `%hostname` (presumably from the `hostname` field) and assigns a name when `name` is empty. This rests only on the packaged default and the absence of client-side substitution. See Q-003-01.
- `hostname`
  - **Client:** `os.Hostname()`. It is empty if the lookup fails.
- `os`
  - **Client:** a free-form OS version dump, not an OS identifier ([`internal/system/version_dump.go` L13-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/system/version_dump.go#L13-L26), [`version_dump_windows.go` L18-L22](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/system/version_dump_windows.go#L18-L22)). The value by platform:
    - darwin: output of `sw_vers`
    - linux: concatenated contents of `/etc/*-release` (multi-line)
    - BSDs and Solaris: `uname -sr`
    - AIX: `oslevel -s`
    - Windows: `Windows version M.m (Build N) (ProductType …)\n`
    - anything else, or on failure: empty
- `arch`
  - **Client:** `runtime.GOARCH`, for example `amd64` or `arm64`.
- `script_eval_enabled`
  - **Client:** `!--no-command-eval` ([L1352](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1352)). Defaults to `true` in `core` ([`core/controller.go` L25-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L25-L34)).
- `ignore_in_dispatches`
  - **Client:** `true` when `--acquire-job` is set ([L1354-L1357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1354-L1357)). Always `true` for `core` ([`core/controller.go` L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L59)).
  - **Server (inferred):** an agent registered this way is never offered dispatched jobs.
- `priority`
  - **Client:** a string, omitted when empty. Its value depends on `--spawn-with-priority` ([L1394-L1412](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1394-L1412)):
    - `static` (default): `--priority`
    - `ascending`: `"1"`, `"2"`, …
    - `descending`: `"-1"`, `"-2"`, …
  - **Server (inferred):** the value is an integer-valued string, and higher values receive work first. This rests on the flag help text.
- `version`
  - **Client:** the embedded `VERSION` file, for example `4.15.0` ([`version/version.go` L23-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L23-L25)).
- `build`
  - **Client:** the build number linked in at build time, default `"x"` ([`version/version.go` L14-L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L14-L20), [L37-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L37-L39)).
- `meta_data` (tags)
  - **Client:** a list of strings, conventionally `key=value` but bare words such as `linux` are allowed. The list is assembled by `FetchTags` ([`agent/tags.go` L81-L309](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/tags.go#L81-L309)) and then `--queue` ([`clicommand/agent_start.go` L1302-L1332](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1302-L1332)), in this order:
    1. `--tags`.
    2. Kubernetes executor only: every `BUILDKITE_K8S_*` environment variable, as `k8s:<lower-kebab>=value` ([`agent/k8s_tags.go` L9-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/k8s_tags.go#L9-L26)).
    3. `--tags-from-host`: `hostname=`, `os=` (`GOOS`), `arch=`, and `machine-id=` when available.
    4. `--tags-from-ec2-meta-data`: `aws:*` keys such as `aws:instance-id`, `aws:instance-type`, `aws:ami-id`, `aws:region`, `aws:availability-zone`, `aws:account-id`, `aws:architecture`, `aws:instance-life-cycle`. Up to 5 attempts.
    5. `--tags-from-ec2-meta-data-paths`.
    6. `--tags-from-ec2-tags`. Up to 5 attempts, and an empty result is retried.
    7. `--tags-from-ecs-meta-data`: `ecs:*`.
    8. `--tags-from-gcp-meta-data`: `gcp:instance-id`, `gcp:instance-name`, `gcp:machine-type`, `gcp:preemptible`, `gcp:project-id`, `gcp:zone`, `gcp:region`.
    9. `--tags-from-gcp-meta-data-paths`.
    10. `--tags-from-gcp-labels`.
    11. `queue=<--queue>`, appended last. The agent exits (`Fatalf`) if any tag assembled before this step, from `--tags` or any host, k8s or cloud source, already starts with `queue=` after trimming whitespace.
  - **Client:** cloud-source failures are logged and skipped unless `--fail-on-missing-tags` is set.
  - Tests: [`agent/tags_test.go` L15-L561](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/tags_test.go#L15-L561) (per-source fetching, all sources combined, and `--fail-on-missing-tags`), [`agent/k8s_tags_test.go` L10](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/k8s_tags_test.go#L10), and [`agent/gcp_meta_data_test.go` L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/gcp_meta_data_test.go#L14).
  - **Client:** within one source, order follows Go map iteration and is not deterministic. Duplicate keys are not removed.
  - **Client:** with no tags, the field is sent as `null`, not `[]`.
  - **Server (inferred):** an agent registered with no `queue` tag is treated as being in the default queue. This rests on packaged config comments. See Q-003-06.
- `pid`
  - **Client:** `os.Getpid()`, omitted when 0.
- `machine_id`
  - **Client:** `machineid.ProtectedID("buildkite-agent")`, an app-scoped hash of the host machine ID. Omitted when the lookup fails.
- `features`
  - **Client:** built by `AgentStartConfig.Features` ([`clicommand/agent_start.go` L243-L322](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L243-L322)). The values, in order, with the condition for each:
    - `git-mirrors`: git mirrors path set
    - `streaming-pings`: endpoint host is `agent-edge.buildkite.com` and ping mode is not `poll-only`
    - `acquire-job`
    - `opentelemetry-tracing`
    - `control-plane-otlp-tracing` and `control-plane-otlp-job-logs`: always
    - `disconnect-after-job`
    - `disconnect-after-idle`
    - `disconnect-after-uptime`
    - `no-plugins`
    - `no-script-eval`
    - `no-http2`
    - `allowed-repositories`
    - `allowed-plugins`
    - `experiment-<name>`: one per enabled experiment
    - `env-http-proxy`: `HTTP_PROXY` or `http_proxy` is set
    - `env-godebug`: `GODEBUG` is set
    - `opentelemetry-metrics`
  - **Client:** `--no-feature-reporting` sends `[]`, which also drops the two `control-plane-otlp-*` capabilities.
  - **Client:** `core` sends `["agent-core"]`.
  - Semantics belong to [BK-AGENT-015](015-compatibility-and-capabilities.md).

**Client:** `version`, `build`, `pid`, `arch`, `machine_id`, `hostname` and `os` are overwritten inside `core.Client.Register` whatever the caller passes ([`core/client.go` L256-L263](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L256-L263)). The expensive values (`machine_id`, `hostname`, `os`) are computed once per process ([L253-L254](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L253-L254), [L396-L413](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L396-L413)).

**Server (required):** with `--spawn N`, the server receives N registrations that carry identical `hostname`, `os`, `pid`, `machine_id`, `meta_data` and `features`. Under `static` priority, `name` and `priority` can be identical too. The server MUST accept each as a distinct agent and MUST NOT use any of those fields as an identity or deduplication key.

**Response:** `AgentRegisterResponse`. See [Wire format](#register-response). What the agent does with each field:

| Field | Agent behaviour |
|-------|-----------------|
| `id` | Worker identity. It is the agent ID for streaming pings ([BK-AGENT-005](005-dispatch-streaming.md)). It appears in `/status.json` and in the lifecycle hook env `BUILDKITE_AGENT_IDS` ([`clicommand/agent_start.go` L1652-L1665](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1652-L1665)). REST calls never put it in a path: they identify the agent by token. |
| `name` | Used in logs, the `agent_name` metrics tag, and `BUILDKITE_AGENT_NAMES`. |
| `access_token` | Replaces the registration token for every later call by this worker ([`api/client.go` L178-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L178-L195)). Covered by [BK-AGENT-002](002-authentication-and-credentials.md). |
| `endpoint` | When non-empty, replaces the base URL for later calls ([`agent/agent_worker_test.go` L603-L666](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L603-L666)). Covered by [BK-AGENT-002](002-authentication-and-credentials.md). |
| `request_headers` | When non-null, only the `Buildkite-*` entries are kept and sent on every later request ([`api/client.go` L199-L228](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L199-L228)). Covered by [BK-AGENT-002](002-authentication-and-credentials.md). |
| `ping_interval` | Seconds. Sets the polling tick and the jitter bound ([`agent/agent_worker_ping.go` L26-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L26-L35), [L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L65)). Covered by [BK-AGENT-004](004-dispatch-polling.md). |
| `job_status_interval` | Seconds. Sets the job-state polling period ([`agent/agent_worker.go` L577](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L577)). Covered by [BK-AGENT-007](007-job-execution-lifecycle.md). |
| `heartbeat_interval` | Seconds. Sets the heartbeat tick ([`agent/agent_worker_heartbeat.go` L15-L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L15-L16)). Twice this value is the systemd watchdog health window ([`agent/agent_watchdog.go` L58-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_watchdog.go#L58-L64)). |
| `meta_data` | Only logged ("Successfully registered agent … with tags […]") ([`core/client.go` L317-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L317-L318)). It does not replace local tags. |
| `tracing`, `otel` | Merged into the worker's configuration by `ApplyControlPlaneOTel`. `otel` takes precedence; `tracing` is used only when `otel` is absent. Local settings win ([`agent/control_plane_job_logs.go` L20-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_job_logs.go#L20-L35), [`agent/control_plane_tracing.go` L53-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing.go#L53-L88)). Semantics are in [BK-AGENT-015](015-compatibility-and-capabilities.md) and [BK-AGENT-008](008-job-logs.md). |
| `warnings` | Each distinct `message` is logged once per process at warning level, deduplicated across spawned workers ([`clicommand/agent_start.go` L1429-L1445](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1429-L1445)). Open: when the server sends warnings, and whether `message` is the only field (Q-003-09). |

**Zero or invalid intervals:** the agent applies no defaults or validation to `ping_interval` or `heartbeat_interval`. Both are passed to `time.NewTicker`, which panics on a non-positive duration (Go standard library, `src/time/tick.go`, go1.27.3). Because the panic happens in a worker goroutine, it terminates the whole process.

- **Server (required):** `heartbeat_interval` MUST be a positive integer. The heartbeat loop starts for every worker in every mode ([`agent/agent_worker.go` L279-L293](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L279-L293)).
- **Server (required):** `ping_interval` MUST be a positive integer whenever the agent may poll, which is every ping mode except `stream-only` ([`agent/agent_worker.go` L361-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L361-L380)).
- **Client:** `job_status_interval` is not effectively defaulted either. `NewJobRunner` stores its config in the runner at [`agent/job_runner.go` L199-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L199-L206), then sets a 1 s fallback on its local copy at [L220-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L220-L222). The job-state poller reads the stored copy ([L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1083)), so `0` or a negative value reaches `time.NewTicker` and panics once a job's process starts. The poller is specified in [BK-AGENT-007](007-job-execution-lifecycle.md).
- **Server (required):** `job_status_interval` MUST be a positive integer if the agent will run any job.
- **Client:** a missing interval decodes to `0`, so the panic rules apply to omission too. An interval sent as a JSON string, such as `"5"`, fails to decode. The failure is treated as an undecodable response and retried until the registration deadline (Client (observed in a local experiment): a scratch Go module with a `replace` directive pointing at the baseline checkout decoded `{"ping_interval":"5"}` into `api.AgentRegisterResponse` and got `cannot unmarshal string into Go struct field AgentRegisterResponse.ping_interval of type int`. The same program confirmed that unknown fields and `null` decode without error, and printed the request encodings given in [Wire format](#wire-format)). The retry follows from [`api/client.go` L380-L382](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L380-L382) and [`api/retryable.go` L103-L107](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L103-L107).

**Server (required):**

- A successful response MUST be a decodable JSON object. An empty or non-JSON 2xx body is retried until the deadline and never yields a registration.
- `access_token` MUST be non-empty, because it becomes the credential for every later call.

**Retry policy** (`core.Client.Register`, [`core/client.go` L249-L329](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L249-L329)):

- **Client:** the whole operation has a 5-minute deadline (`context.WithTimeout`). Because the request context has a deadline, every attempt carries `Buildkite-Timeout-Milliseconds` ([BK-AGENT-001](001-transport-and-conventions.md)).
- **Client:** attempts are unlimited within that deadline (`roko.TryForever`; the loop and attempt counting are in [`roko` `retrier.go` L277-L300](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L277-L300) at v1.4.0, the version `go.mod` requires). The wait before retry *n* is uniformly random in `[L/2, L)`, where `L = min(2 s · 2^min(n,4), 30 s)`. That gives 1–2 s, 2–4 s, 4–8 s, 8–16 s, then 15–30 s ([`core/client_test.go` L25-L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client_test.go#L25-L74)).
- **Client:** retryable errors are 429, 5xx, transport errors, and undecodable bodies. Any other status stops immediately after one attempt, for example 401 or 422 ([`core/client_test.go` L76-L147](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client_test.go#L76-L147)).
- **Client:** on a retryable response, a `Retry-After` header is honoured. Both delta-seconds and HTTP-date forms are accepted. The wait becomes Retry-After plus the jittered backoff, can exceed the 30 s cap, and stays bounded by the deadline. Zero, negative, past or unparsable values are ignored.
- **Client:** if Retry-After points past the deadline, registration fails with a deadline error after a single attempt ([L182-L205](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client_test.go#L182-L205)).

**Job acquisition token rejection:**

- **Client:** a `422` whose JSON `message` is exactly `Job is not eligible for job acquisition registration` is wrapped as `core.ErrJobAcquisitionRejected` ([`core/client.go` L301-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L301-L307)). `agent start` then exits with status 27 ([`clicommand/agent_start.go` L1472-L1474](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1472-L1474), [L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L70)).
- **Client:** any other 422 message, and 401, exits 1. Each case makes exactly one request ([`clicommand/agent_start_test.go` L351-L428](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_test.go#L351-L428)).
- **Server (required):** to make an orchestrator treat a job as unacquirable at registration time, the server MUST respond `422` with exactly that `message`. The match is literal and case-sensitive.

**Spawn and the registration loop** ([`clicommand/agent_start.go` L1361-L1477](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1361-L1477)):

- **Client:** `--spawn-per-cpu k` sets spawn to `NumCPU·k`. It cannot be combined with `--spawn` > 1.
- **Client:** `--acquire-job` requires spawn = 1. Otherwise spawn must be at least 1 ([`clicommand/agent_start.go` L1370-L1378](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1370-L1378)).
- **Client:** one request is built per slot, differing only in `name` and `priority`. Requests are sent concurrently, up to `GOMAXPROCS` at a time ([`internal/concurrently/map.go` L29-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/concurrently/map.go#L29-L95)).
- **Client:** the first failure cancels the registrations still in flight and aborts startup. Registrations that already succeeded are abandoned: they never connect and never disconnect. An `agent-startup` hook failure ([L1486-L1491](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1486-L1491)) also abandons every registered worker. See Q-003-04.

**`cl.Ping` near L1837 is not a control-plane call.** It is `leaderPinger`, a 100 ms health check of the local "Agent API" leader over a Unix socket (`GET http://agent/api/leader/v0/ping`). It runs only with the `agent-api` experiment ([L1029-L1035](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1029-L1035), [L1793-L1865](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1793-L1865)). A compatible backend needs nothing for it.

**Call sites:** [`clicommand/agent_start.go` L1436](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1436) and [`core/controller.go` L57-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L57-L64). Test fake: [`agent/fake_api_server_test.go` L462-L477](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L462-L477).

### agent.connect

**Method and path:** `POST /connect`. No body and no `Content-Type` are sent, and the response body is ignored ([`api/agents.go` L63-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L63-L70)). **Credential:** `agent-access-token`, against the endpoint and headers from registration.

**Client:**

- **Retry:** 10 attempts in total, 5 s apart (constant, no jitter). `WithMaxAttempts` counts total attempts, not retries ([`roko` `retrier.go` L226-L236](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L226-L236), [L43-L51](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L43-L51)). Any error is retried, including 4xx; nothing breaks the loop early ([`core/client.go` L165-L179](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L165-L179)). The context has no deadline, so no timeout header is sent.
- **Concurrency:** workers connect concurrently, each in its own goroutine ([`agent/agent_pool.go` L96-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L96-L100), [L112-L135](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L112-L135)).
- **On final failure:** the worker never starts, no disconnect is sent, and the worker is marked failed for the systemd watchdog. Sibling workers keep running.
- **Ordering:** a worker sends no heartbeat, ping or job call before connect succeeds.

**Server (inferred):** connect moves the agent from "registered" to "connected/online". Because 4xx responses are retried for about 45 s, a permanent rejection should still use a 4xx; the agent simply takes longer to give up. See Q-003-03.

**Call sites:** [`agent/agent_worker.go` L475-L477](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L475-L477) and [`core/controller.go` L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L70). Tests: [`api/client_test.go` L30-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client_test.go#L30-L95) serves `/connect` and calls `Connect`, and [`agent/integration/job_environment_integration_test.go` L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_environment_integration_test.go#L120) stubs it for an acquire-job run.

### agent.heartbeat

**Method and path:** `POST /heartbeat`, with body `{"sent_at": "<RFC 3339 nano, local offset>"}` ([`api/heartbeats.go` L9-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/heartbeats.go#L9-L31)). **Credential:** `agent-access-token`.

**Response:** decoded into the same `Heartbeat` struct, so the server may echo `sent_at` and add `received_at`.

- **Client:** both values are used only in a debug log line ([`agent/agent_worker.go` L515](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L515)).
- **Client:** the test fake returns `received_at` in RFC 3339 ([`agent/fake_api_server_test.go` L430-L460](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L430-L460)).
- **Server (required):** a 2xx response MUST carry a JSON body. `{}` or `null` is enough. An empty body is undecodable, so the heartbeat counts as failed and the health endpoint reports an error.

**Schedule:**

- **Client:** the heartbeat is driven by a ticker at `heartbeat_interval`. The first heartbeat is sent one full interval after the worker starts, not immediately. It runs during jobs, while paused, and in every ping mode ([`agent/agent_worker_heartbeat.go` L10-L52](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L10-L52)).
- **Client:** if retries outlast the interval, the missed ticks are dropped.
- **Client:** the loop is cancelled when the worker's `Start` returns, before disconnect.

**Retry** ([`agent/agent_worker.go` L480-L517](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L480-L517)):

- **Client:** each heartbeat gets 10 attempts, 5 s apart.
- **Client:** a non-2xx response with any status other than 429 or 5xx is **unrecoverable**, whatever its body: `checkResponse` turns every non-2xx into an `ErrorResponse`, and the only escape is an error string that happens to end in a transport suffix such as `EOF` ([`api/client.go` L500-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L500-L523), [`api/retryable.go` L77-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/retryable.go#L77-L82)). The retry loop breaks, `StopUngracefully` is called (which cancels any running job), and the worker ends with an error ([`agent/agent_worker_heartbeat.go` L23-L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L23-L28), [`agent/agent_worker_test.go` L1030-L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1030-L1083)).
- **Client:** other failures are logged. The loop waits for the next tick and records `lastHeartbeatError`, which makes `/agent/<n>` on the health server return 500 ([`agent/agent_worker.go` L614-L630](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L614-L630)).

**Server (required):** a server that wants a worker to stop, cancelling its job, can answer heartbeat with a 4xx other than 429, for example 401 or 404. A server that does not want that MUST NOT answer heartbeats with such a status.

**Server (inferred):** the server uses heartbeats to decide liveness ("lost" agents). The agent's own watchdog treats more than 2 × `heartbeat_interval` without contact as unhealthy ([`agent/agent_watchdog_test.go` L44-L114](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_watchdog_test.go#L44-L114)). The `core` driver never heartbeats. See Q-003-08.

### agent.disconnect

**Method and path:** `POST /disconnect`. No body is sent and the response is ignored ([`api/agents.go` L75-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L75-L82)). The test fixture answers with `{"id": …, "connection_state": "disconnected"}`, which the agent does not read ([`agent/agent_worker_test.go` L42-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L42-L88)). **Credential:** `agent-access-token`.

**Client:**

- **Retry:** 4 attempts, 1 s apart. Any error is retried, including 4xx. When all attempts fail, the agent logs "If this agent still appears online, you may have to manually stop it" ([`core/client.go` L184-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L184-L208), [`agent/agent_worker_test.go` L90-L161](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L90-L161)).
- **Ordering:**
  - Sent once per worker that connected successfully, deferred in `runWorker`. It is therefore sent after every end-of-run path, including unrecoverable ping or heartbeat errors, when the token may already be invalid ([`agent/agent_pool.go` L124-L125](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L124-L125)).
  - It waits for any in-flight graceful-stop report to finish first ([`agent/agent_worker.go` L604-L612](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L604-L612)).
  - It is not sent if connect failed, or on the third-signal `os.Exit`.

**Client:** `POST /disconnect` goes through the `core.Client` built when the worker was created, which shares the registration-time API client ([`agent/agent_worker.go` L208-L229](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L208-L229), [`agent/agent_worker.go` L611](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L611)). A ping-driven endpoint switch ([BK-AGENT-004](004-dispatch-polling.md)) replaces only `AgentWorker.apiClient` ([`agent/agent_worker_ping.go` L252-L264](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L252-L264)). After a switch, heartbeat, the graceful-stop report and job calls use the new endpoint, while disconnect still goes to the endpoint from registration (or the configured one). Connect and acquire also use the registration-time client, but they run before any ping.

**Server (required):** for the agent to be recorded as disconnected after a ping-driven endpoint switch, the registration-time endpoint MUST accept `POST /disconnect` for that agent's token. The agent itself tolerates a failed disconnect: it makes 4 attempts and logs the failure ([BK-AGENT-014](014-error-handling-and-reliability.md)). [BK-AGENT-002](002-authentication-and-credentials.md) gives the broader rule that the previous endpoint must keep serving the agent, because running jobs and acquisition also stay on it. See Q-003-10.

**Server (inferred):** disconnect should be idempotent. The agent may repeat it after a lost response, and may send it with a token the server has already revoked. Neither case breaks the agent, which only logs a final failure. Open: the statuses and bodies the server returns for disconnect, stop, pause and resume on an agent that is already disconnected, stopped or paused (Q-003-07).

**Call sites:** `runWorker` and `core.Controller.Close` ([`core/controller.go` L78-L80](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L78-L80)).

### agent.stop

**Method and path:** `POST /stop` ([`api/agents.go` L84-L97](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L84-L97)), with a JSON body and `Content-Type: application/json`. There are two callers, and they differ in credential and intent.

Because the two callers use different credentials, the coverage manifest lists both for this one operation: `credential: [agent-access-token, job-access-token]`.

**1. Graceful-stop report from the worker itself** (`reportGracefulStopToAPI`, [`agent/agent_worker.go` L411-L451](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L411-L451)).

- **Client:** the body is `{}`. "Empty" means an empty object: `force` is omitted because it is false.
- **Client:** the credential is `agent-access-token`, the worker's own access token.
- **Client:** it is sent once per worker, on the first `StopGracefully`, in a goroutine with a 5 s timeout. Because of the timeout, a `Buildkite-Timeout-Milliseconds` header of about 5000 is sent.
- **Client:** it is a single attempt with no retry. Any error or status is only logged ("Failed to report graceful stop to Buildkite").
- **Client:** disconnect waits for it, so on the wire `POST /stop` always precedes `POST /disconnect` ([`agent/agent_worker_stop_test.go` L136-L206](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_stop_test.go#L136-L206)).
- **Client:** it is **not** sent by `StopUngracefully`, by a dispatch-initiated disconnect, by idle or uptime exits, or when no stop was requested. It is also skipped when `StopGracefully` finds the stop channel already closed for any reason, for example because the action loop ended and its deferred `internalStop` ran ([`agent/agent_worker.go` L428-L437](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L428-L437), [`agent/agent_worker_action.go` L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L20)) ([L208-L244](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_stop_test.go#L208-L244)).
- **Client:** the job, if any, continues meanwhile and finishes before the disconnect.

**2. CLI `buildkite-agent stop [--force]`** ([`clicommand/agent_stop.go` L57-L87](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop.go#L57-L87)).

- **Client:** the body is `{}`, or `{"force":true}` with `--force`.
- **Client:** the credential is `job-access-token`: `--agent-access-token` / `BUILDKITE_AGENT_ACCESS_TOKEN`, which is required ([`clicommand/global.go` L34-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L34-L39), [L409-L415](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L409-L415)). Inside a job that variable holds the **job token** when the job carried one, otherwise the agent access token ([`agent/job_runner.go` L191-L196](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L191-L196), [L636-L639](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L639)).
- **Client:** retry is 5 attempts, 1 s apart plus jitter in `[0, 1 s)` (`roko.WithJitter`, [`retrier.go` L13](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L13), [L122-L127](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L122-L127)). It stops early on non-retryable responses (any status other than 429 or 5xx).
- **Client:** the command does not signal the local agent process. Any effect reaches the agent only through the control plane.

**Server (required):**

- The request carries no agent identifier, so the server MUST resolve the target agent from the credential alone. For a job token, that is the agent running the job.

**Client:** the agent abandons its own report after 5 s and ignores its status. A slow or failed answer only produces a warning, and disconnect proceeds.

**Server (inferred):** stop marks the agent as stopping so it receives no further jobs, then delivers a `disconnect` dispatch action ([BK-AGENT-004](004-dispatch-polling.md)). With `force`, the server also cancels the current job, which the agent observes through job-state polling ([BK-AGENT-007](007-job-execution-lifecycle.md)). The source does not show how the server tells a self-report apart from an operator request. See Q-003-02.

### agent.pause

**Method and path:** `POST /pause`, with body `{"note": "...", "timeout_in_minutes": N}`. Both fields are `omitempty`, so with no flags the body is `{}` ([`api/agents.go` L99-L113](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L99-L113)). The only caller is the CLI `buildkite-agent pause [--note] [--timeout-in-minutes]` (env `BUILDKITE_AGENT_PAUSE_NOTE`, `BUILDKITE_AGENT_PAUSE_TIMEOUT_MINUTES`). It uses `job-access-token` and the same retry policy as the CLI stop ([`clicommand/agent_pause.go` L64-L95](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_pause.go#L64-L95)).

**Client:** a running agent learns it is paused only from a `pause` dispatch action. While paused it accepts no job (a job in a `pause` ping is ignored), keeps pinging and heartbeating, counts as busy for the idle monitor, and defers an uptime exit until resumed ([`agent/agent_worker_action.go` L115-L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L115-L143), [`agent/agent_worker_ping.go` L268-L271](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L268-L271)).

**Server (required):** the server MUST resolve the agent from the credential. To make the pause take effect, it MUST return `pause` on dispatch until the pause ends.

**Server (inferred):** `timeout_in_minutes` makes the server resume the agent automatically, and `note` is stored for display. Both rest on the flag help text. See Q-003-05.

### agent.resume

**Method and path:** `POST /resume`, with no body ([`api/agents.go` L115-L123](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L115-L123)). The only caller is the CLI `buildkite-agent resume`, with `job-access-token` and the same retry policy as above ([`clicommand/agent_resume.go` L47-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_resume.go#L47-L75)).

**Client:** the agent leaves `Paused` on the next dispatch action that is not `pause`.

**Server (inferred):** after resume, dispatch stops returning `pause`.

The commands are registered at top level as `buildkite-agent stop|pause|resume`, in the "commands that can be run within a Buildkite job" category ([`clicommand/commands.go` L118](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L118), [L127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L127), [L146](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/commands.go#L146)). Each has a unit test against a stub server that answers `204 No Content` with no body ([`clicommand/agent_stop_test.go` L12-L43](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_stop_test.go#L12-L43), [`clicommand/agent_pause_test.go` L12-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_pause_test.go#L12-L42), [`clicommand/agent_resume_test.go` L12-L42](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_resume_test.go#L12-L42)). **Client:** a 2xx without a body is therefore accepted for all three, because the agent does not decode their responses.

## Run modes

| Mode | Registration differences | Ends when | Protocol notes |
|------|--------------------------|-----------|----------------|
| Default | — | A `disconnect` dispatch action, a signal, or an unrecoverable ping/heartbeat error | — |
| `--acquire-job <id>` | `ignore_in_dispatches: true`, feature `acquire-job`, spawn must be 1 | After the job, the first dispatch action that is not `pause` ([`agent/agent_worker_action.go` L147-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L147-L153)) | The job is acquired before any ping, while heartbeats already run ([`agent/agent_worker.go` L295-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L318)). The ping loop then only detects pause ([`agent/agent_worker_test.go` L344-L424](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L344-L424)). Exit 27 on rejection and 28 when locked ([`clicommand/agent_start.go` L1513-L1539](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1513-L1539)). Acquisition is in [BK-AGENT-006](006-job-acquisition.md). |
| `--disconnect-after-job` | Feature `disconnect-after-job` | The first non-`pause` action after one job ran without an error from accept or run. `ranJob` is set only when `AcceptAndRunJob` returns nil ([`agent/agent_worker_action.go` L176-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L176-L192)) | Job finish sends `ignore_agent_in_dispatches: true` ([`agent/agent_worker_action.go` L230-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L230-L238), [`agent/agent_worker_test.go` L426-L516](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L426-L516)). Finish is in [BK-AGENT-007](007-job-execution-lifecycle.md). Each spawned worker runs one job. |
| `--disconnect-after-idle-timeout <s>` | Feature `disconnect-after-idle` | Every worker in the process has been idle (or ended) for the timeout, measured from the worker that most recently became idle | A single monitor spans all workers. Pause and running jobs count as busy, a worker that has ended counts as idle, and once all are ended the exit is immediate ([`agent/idle_monitor.go` L62-L117](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/idle_monitor.go#L62-L117), [`agent/idle_monitor_test.go` L8-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/idle_monitor_test.go#L8-L91)). Idleness is recorded when a dispatch returns no job, and when a job ends (`AcceptAndRunJob` defers `MarkIdle`, [`agent/agent_worker_action.go` L200-L202](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L200-L202)). A worker that has not yet reported idle or busy blocks the exit. |
| `--disconnect-after-uptime <s>` | Feature `disconnect-after-uptime` | The uptime has elapsed, the worker is not paused, and no job is running (the action loop checks between actions) | Per worker ([`agent/agent_worker_action.go` L26-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L26-L31), [L84-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L84-L93), [`agent/agent_worker_test.go` L518-L601](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L518-L601)). |

**Client:** every mode ends with `POST /disconnect`. None of the dispatch-, idle-, uptime- or mode-driven exits sends `POST /stop`.

**Server (inferred):** the server learns that these exits are intentional only from `disconnect` (and, for disconnect-after-job, from `ignore_agent_in_dispatches`).

The dispatch actions (`pause`, `disconnect`, idle, job) and the action loop are specified in [BK-AGENT-004](004-dispatch-polling.md) and [BK-AGENT-005](005-dispatch-streaming.md).

## Process orchestration (local, protocol-relevant)

- **Agent pool** ([`agent/agent_pool.go` L67-L157](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L67-L157)). **Client:** runs `connect → Start → disconnect` per worker in parallel and waits for all of them. `StopGracefully` is applied to each worker in turn. `StopUngracefully` is applied concurrently and blocks until job cancellation completes. One worker ending (for example on a `disconnect` action) does not stop its siblings.
- **Health server** (`--health-check-addr`, [L41-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L41-L64), [L199-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L199-L208)). **Client:** serves these local routes:
  - `/`: always `OK: Buildkite agent is running`
  - `/agent/<spawn-index>`: 500 when the last heartbeat failed
  - `/status`: the internal status page
  - `/status.json`: `health`, `aggregate_status`, and per-worker `id`, `status` (`idle`/`busy`), `current_job_id` and `spawn_index`
  - `/metrics`
- **systemd watchdog** ([`agent/agent_watchdog.go` L39-L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_watchdog.go#L39-L110)). **Client:** when `WATCHDOG_USEC` is set, the agent notifies systemd every half-interval, but only while every worker either has contacted the control plane within 2 × `heartbeat_interval` (counted from connect until the first heartbeat succeeds) or is not running. Failed workers stay unhealthy. As a result, sustained heartbeat failure can make systemd restart the process, which produces a new registration.
- **Lifecycle hooks.** **Client:** `agent-startup` runs after all registrations and before any connect. `agent-shutdown` is deferred just before `agent-startup` runs, so it runs when the pool returns and also when the startup hook fails ([`clicommand/agent_start.go` L1486-L1491](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1486-L1491)).

## Wire format

### Register request

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `name` | string | always (may be `""`) | Default `""`. Only `%spawn` is substituted; any other placeholder, such as `%hostname`, reaches the server verbatim |
| `hostname` | string | always | `""` on lookup failure |
| `os` | string | always | Free-form, possibly multi-line, version dump |
| `arch` | string | always | Go `GOARCH` |
| `script_eval_enabled` | bool | always | |
| `ignore_in_dispatches` | bool | always | |
| `priority` | string | omitted when empty | Integer as a string, may be negative |
| `version` | string | always | |
| `build` | string | always | Default `"x"` |
| `meta_data` | array of string, or `null` | always | `null` when there are no tags |
| `pid` | integer | omitted when 0 | Same value for every spawned worker |
| `machine_id` | string | omitted when empty | Same for every spawned worker |
| `features` | array of string, or `null` | always | `[]` with `--no-feature-reporting`; `null` only if a library caller passes nil |

```json
{
  "name": "%hostname-1",
  "hostname": "ci-host-7",
  "os": "NAME=\"Ubuntu\"\nVERSION=\"24.04 LTS\"\n...",
  "arch": "amd64",
  "script_eval_enabled": true,
  "ignore_in_dispatches": false,
  "priority": "1",
  "version": "4.15.0",
  "build": "12345",
  "meta_data": ["queue=default", "aws:instance-id=i-0abc"],
  "pid": 4242,
  "machine_id": "9f86d081884c7d65...",
  "features": ["streaming-pings", "control-plane-otlp-tracing", "control-plane-otlp-job-logs"]
}
```

### Register response

Unknown fields are ignored (Go `encoding/json`). A type mismatch fails the whole decode, and the attempt is then retried as undecodable.

| JSON name | Type | Presence | Default if absent | Notes |
|-----------|------|----------|-------------------|-------|
| `id` | string | required in practice | `""` | Used as the streaming agent ID |
| `name` | string | expected | `""` | |
| `access_token` | string | **required** | `""` | |
| `endpoint` | string | optional | keep current | |
| `request_headers` | object string→string | optional | keep current | Non-`Buildkite-*` keys are dropped |
| `ping_interval` | integer (s) | **required > 0** unless stream-only | 0 → crash | |
| `job_status_interval` | integer (s) | **required > 0** if a job runs | 0 → crash | Panics once a job's process starts (BK-AGENT-007) |
| `heartbeat_interval` | integer (s) | **required > 0** | 0 → crash | |
| `meta_data` | array of string | optional | — | Logged only |
| `tracing` | object | optional | — | Pointer; `{backend, propagate_traceparent, exporter{endpoint, protocol, headers}}` ([`api/tracing.go` L7-L34](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L7-L34)) |
| `otel` | object | optional | — | Pointer; `{enabled, job_logs, exporter}`; supersedes `tracing` |
| `warnings` | array of `{message}` | optional | — | |

```json
{
  "id": "0190f3c2-....",
  "name": "ci-host-7-1",
  "access_token": "<opaque>",
  "endpoint": "https://agent-edge.buildkite.com/v3",
  "request_headers": {"Buildkite-Region": "us"},
  "ping_interval": 10,
  "job_status_interval": 5,
  "heartbeat_interval": 60,
  "meta_data": ["queue=default"],
  "warnings": [{"message": "This agent version is no longer supported"}]
}
```

### Heartbeat

| JSON name | Type | Presence | Notes |
|-----------|------|----------|-------|
| `sent_at` | string | always in the request | RFC 3339 with nanoseconds and the local UTC offset |
| `received_at` | string | `omitempty`; optional in the response | Logged only |

```json
{"sent_at": "2026-12-02T10:15:30.123456789+11:00"}
```

```json
{"sent_at": "2026-12-02T10:15:30.123456789+11:00", "received_at": "2026-12-01T23:15:30Z"}
```

### Stop, pause, resume, connect, disconnect

| Operation | Request body | `Content-Type` sent | Response body read |
|-----------|--------------|---------------------|--------------------|
| `agent.connect` | none | no | no |
| `agent.disconnect` | none | no | no |
| `agent.stop` (worker) | `{}` | yes | no |
| `agent.stop` (CLI) | `{}` or `{"force":true}` | yes | no |
| `agent.pause` | `{}`, `{"note":"…"}`, `{"timeout_in_minutes":60}`, or both | yes | no |
| `agent.resume` | none | no | no |

For these operations, only the status code matters to the agent, together with the error body `message` described in [BK-AGENT-001](001-transport-and-conventions.md).

## Retry summary

| Operation | Attempts | Interval | Stops early on | Total bound |
|-----------|----------|----------|----------------|-------------|
| register | unlimited | jittered backoff, 1–2 s up to 15–30 s, plus Retry-After | any status other than 429/5xx; non-retryable transport errors | 5 min deadline |
| connect | 10 | 5 s | nothing | about 45 s plus request time |
| heartbeat | 10 per tick | 5 s | any non-2xx status other than 429/5xx (unrecoverable) | — |
| disconnect | 4 | 1 s | nothing | about 3 s plus request time |
| stop (worker report) | 1 | — | — | 5 s timeout |
| stop / pause / resume (CLI) | 5 | 1 s + [0, 1 s) | non-429/5xx | — |

Cross-cutting semantics are in [BK-AGENT-014](014-error-handling-and-reliability.md).

## Configuration and gates

The configuration that changes this protocol:

- `--token`: registration credential
- `--endpoint`
- `--name`: `%spawn`
- `--priority`
- `--spawn`, `--spawn-per-cpu`, `--spawn-with-priority`
- `--tags`, `--queue`
- `--tags-from-host`, `--tags-from-ec2-meta-data[-paths]`, `--tags-from-ec2-tags`, `--tags-from-ecs-meta-data`, `--tags-from-gcp-meta-data[-paths]`, `--tags-from-gcp-labels`
- `--fail-on-missing-tags` and the `--wait-for-*-timeout` flags
- the Kubernetes executor, which adds k8s tags and makes SIGTERM ungraceful
- `--no-command-eval`
- `--no-feature-reporting`
- `--acquire-job`, `--reflect-exit-status`
- `--disconnect-after-job`, `--disconnect-after-idle-timeout`, `--disconnect-after-uptime`
- `--ping-mode`, which decides whether `ping_interval` is used
- `--health-check-addr`
- `--cancel-signal-timeout` and the cancel cleanup timeout, which bound the forced-exit watchdog
- `WATCHDOG_USEC` (systemd)
- `BUILDKITE_AGENT_ACCESS_TOKEN` / `--agent-access-token` and `BUILDKITE_AGENT_ENDPOINT` for the CLI commands
- the experiment that enables the local Agent API; it has no control-plane effect

Each wire-affecting flag also has an environment-variable alias. [BK-AGENT-015](015-compatibility-and-capabilities.md) keeps the single table of those aliases.

Flag definitions: [`clicommand/agent_start.go` L393-L431](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L393-L431), [L477-L557](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L477-L557), [L635-L684](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L635-L684), [L721-L738](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L721-L738), [L798-L802](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L798-L802).

## Open questions

- **Q-003-01:** Does the server substitute `%hostname`, or other placeholders, in `name`? What name does it assign when `name` is `""`? The agent substitutes only `%spawn`.
- **Q-003-02:** What are the server semantics of `POST /stop`?
  - How does it distinguish the worker's own graceful-stop report (agent access token, `{}`) from an operator's `buildkite-agent stop` (job token or agent access token, optional `force`)?
  - Does it deliver `disconnect` through dispatch, and when?
  - Does `force` cancel the running job through job state?
- **Q-003-03:** What does `POST /connect` change server-side? Which status does it return for an unknown or already-disconnected agent? The agent retries every error ten times.
- **Q-003-04:** How and when does the server reap registrations that never connect? These arise when a sibling spawn registration fails or the startup hook fails. How does it reap agents that never disconnect, such as a third-signal exit or a crash?
- **Q-003-05:** Semantics of `timeout_in_minutes` and `note` on pause. Does a timed pause end with the server simply ceasing to return `pause`?
- **Q-003-06:** Does the server normalise or default `meta_data` (for example `queue=default` when it is `null` or lacks `queue`), and is the response `meta_data` that normalised set?
- **Q-003-07:** Which status codes and bodies does the server return for `disconnect`, `stop`, `pause` and `resume` on an agent that is already disconnected, stopped or paused? Is disconnect idempotent?
- **Q-003-08:** How does the server decide an agent is lost? Does it use heartbeat age, and with what multiple of `heartbeat_interval`? How does that interact with `core`-driven agents, which never heartbeat or ping, and with acquire-job agents during long jobs?
- **Q-003-09:** When does the server populate `warnings`, and is `message` the only field?
- **Q-003-10:** After a ping-driven endpoint switch, is the endpoint the agent switched away from expected to stay valid for the agent's token? The agent keeps sending `POST /disconnect` there.
