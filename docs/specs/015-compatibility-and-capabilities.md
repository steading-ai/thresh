---
id: BK-AGENT-015
title: Compatibility, Versioning and Capability Matrix
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - clicommand/agent_start.go
    - clicommand/agent_start_executor.go
    - clicommand/cache_restore.go
    - clicommand/cancel_signal.go
    - clicommand/pipeline_upload.go
    - clicommand/agent_start_test.go
    - clicommand/meta_data_exists.go
    - clicommand/global.go
    - clicommand/kubernetes_bootstrap.go
    - api/agents.go
    - api/client.go
    - api/jobs.go
    - api/pings.go
    - api/pings_streaming.go
    - api/pings_streaming_test.go
    - api/repository_access_token.go
    - api/tracing.go
    - api/proto/agentedge.proto
    - agent/agent_configuration.go
    - agent/agent_pool.go
    - agent/agent_worker.go
    - agent/agent_worker_action.go
    - agent/agent_worker_heartbeat.go
    - agent/agent_worker_ping.go
    - agent/agent_worker_streaming.go
    - agent/agent_worker_test.go
    - agent/control_plane_job_logs.go
    - agent/control_plane_tracing.go
    - agent/fake_api_server_test.go
    - agent/integration/job_environment_integration_test.go
    - agent/job_errors.go
    - agent/job_runner.go
    - agent/log_streamer.go
    - agent/run_job.go
    - core/api_client.go
    - core/client.go
    - core/controller.go
    - core/doc.go
    - core/job_controller.go
    - core/options.go
    - internal/agenthttp/client.go
    - internal/experiments/experiments.go
    - internal/job/api.go
    - internal/job/artifacts.go
    - internal/job/checkout.go
    - internal/job/checkout_metadata.go
    - internal/job/checkout_origin_clonekit.go
    - internal/job/executor.go
    - internal/job/plugin.go
    - internal/process/process.go
    - kubernetes/doc.go
    - kubernetes/client.go
    - metrics/metrics.go
    - version/version.go
    - version/version_test.go
    - EXPERIMENTS.md
related:
  - BK-AGENT-001
  - BK-AGENT-002
  - BK-AGENT-003
  - BK-AGENT-004
  - BK-AGENT-005
  - BK-AGENT-006
  - BK-AGENT-007
  - BK-AGENT-008
  - BK-AGENT-009
  - BK-AGENT-010
  - BK-AGENT-011
  - BK-AGENT-012
  - BK-AGENT-013
  - BK-AGENT-014
status: reviewed
---

# BK-AGENT-015: Compatibility, Versioning and Capability Matrix

## Summary

This specification describes how the agent's use of the control-plane protocol varies with its version, its configuration, its run mode and its experiments, and which operations a compatible server must implement for which agent configurations. It owns no operations; each operation is specified by the document linked from the matrix in [Capability matrix](#capability-matrix).

The protocol has no explicit version negotiation. Compatibility rests on four mechanisms, described below:

1. A static `/v3` path prefix that is part of the configured endpoint, not something the client adds ([Versioning](#versioning)).
2. Self-description by the agent at registration: `version`, `build`, the `User-Agent` header and a `features` array ([Capability advertisement](#capability-advertisement)).
3. Optional, additive response fields that the client consumes when present and ignores when absent, decoded by a JSON decoder that tolerates unknown fields ([Server-to-agent capability signals](#server-to-agent-capability-signals)).
4. Server-side gating on reported versions, which is inferred. The client sends `agent_version` on the stream, and a proto comment says older agents, which omit it, won't receive keepalives ([Stream keepalive gating](#stream-keepalive-gating)).

The `features` array is, in the client's own words, a usage-measurement signal that the operator can switch off. The client never makes its own protocol behaviour conditional on whether it advertised a feature, so a server cannot rely on the array to predict what the client will do. See [Reliability of advertisement](#reliability-of-advertisement).

## Interaction sequences

### Capability exchange at registration

```mermaid
sequenceDiagram
    autonumber
    participant Op as Operator config
    participant A as agent start
    participant S as Server
    participant X as OTLP collector

    Op->>A: flags, env, config file, --experiment
    A->>A: Features(): build features[] (empty if --no-feature-reporting)
    A->>A: Tags: --tags, --tags-from-*, --queue
    loop for each of --spawn workers (concurrently)
        A->>S: POST register {name, priority, version, build, features, meta_data, script_eval_enabled, ignore_in_dispatches, ...}
        S-->>A: {id, access_token, endpoint?, request_headers?, ping/heartbeat/job_status intervals, tracing?, otel?, warnings?}
        A->>A: log each distinct warning once
        A->>A: ApplyControlPlaneOTel (otel wins over tracing, local config wins over both)
        A->>A: switch to access_token, endpoint, request_headers
    end
    A->>S: POST connect (per worker)
    alt ping-mode auto or stream-only
        A->>S: StreamPings {agent_id, agent_version} (path /, not /v3)
        S-->>A: actions, plus keepalive only for agents the server deems able to handle it
    end
    alt ping-mode auto or poll-only
        A->>S: GET ping (on ping_interval, or when the stream is unhealthy)
    end
    opt server supplied otel / tracing exporter
        A-->>X: OTLP traces / job logs (external, not the control plane)
    end
```

### Configuration-dependent startup paths

```mermaid
stateDiagram-v2
    [*] --> Registered: register + connect
    Registered --> Acquiring: --acquire-job set
    Registered --> Dispatch: otherwise
    Acquiring --> Dispatch: job run (or rejected) — ping/stream loop still runs to observe pause
    state Dispatch {
        [*] --> Auto: ping-mode auto
        [*] --> PollOnly: ping-mode poll-only / ping-only
        [*] --> StreamOnly: ping-mode stream-only
        Auto --> PollOnly: stream fails unrecoverably (Unauthenticated, PermissionDenied, Unimplemented)
        StreamOnly --> [*]: stream fails unrecoverably (worker terminates)
    }
    Dispatch --> Disconnecting: disconnect action, idle timeout, uptime limit, one job done (disconnect-after-job / acquire-job), stop
    Disconnecting --> [*]: POST disconnect
```

The second diagram summarises behaviour specified in [BK-AGENT-003](003-agent-lifecycle.md), [BK-AGENT-004](004-dispatch-polling.md), [BK-AGENT-005](005-dispatch-streaming.md) and [BK-AGENT-006](006-job-acquisition.md); it is included only to show which configuration selects which path. Mode selection is in [`agent/agent_worker.go` L295-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L380) and the unrecoverable codes in [`agent/agent_worker.go` L182-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L182-L193).

## Capability advertisement

### The `features` array

**Client:** `AgentStartConfig.Features` builds the array once and the same value is placed in every register request, including all `--spawn` workers ([`clicommand/agent_start.go` L243-L322](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L243-L322), used at [L1348-L1359](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1348-L1359)). The JSON field is `features`, a string array without `omitempty` ([`api/agents.go` L19](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/agents.go#L19)). `Features` never returns `nil`, so the field is always present, and is `[]` when reporting is disabled.

**Client:** if `--no-feature-reporting` (`BUILDKITE_AGENT_NO_FEATURE_REPORTING`) is set, the array is empty regardless of configuration ([L244-L246](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L244-L246)). The flag's help text describes the array's purpose: "We use this information to measure feature usage" ([L680-L684](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L680-L684)).

**Client:** the order of entries is not stable. Fixed entries are appended in source order, but `experiment-*` entries come from iterating a Go map ([`internal/experiments/experiments.go` L167-L178](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L167-L178)), whose order is randomised.

**Server (required):** a server MUST treat `features` as an unordered set, and MUST accept an empty array and unknown strings.

| Feature string | Exact condition that adds it | What it tells the server | Protocol behaviour that depends on it |
|---|---|---|---|
| `git-mirrors` | `--git-mirrors-path` is non-empty ([L250-L252](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L250-L252)) | The agent keeps local Git mirrors. | None on the wire from the agent. Mirrors interact with job-supplied remote-mirror URLs, see [BK-AGENT-012](012-secrets-oidc-repository-credentials.md). |
| `streaming-pings` | `--endpoint` parses as a URL whose `Host` (including any port) equals `agent-edge.buildkite.com`, so `agent-edge.buildkite.com:443` does not match, and ping mode is not `poll-only` (or `ping-only`, which is canonicalised to `poll-only`) ([L254-L258](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L254-L258), [L916-L918](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L916-L918)) | The agent will open a `StreamPings` stream. | **None in the client.** The worker opens the stream in `auto` and `stream-only` modes for any endpoint host ([`agent/agent_worker.go` L361-L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L361-L380)). See [Reliability of advertisement](#reliability-of-advertisement). |
| `acquire-job` | `--acquire-job` is non-empty ([L260-L262](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L260-L262)) | The agent registers to run one named job. | The same condition sets `ignore_in_dispatches: true` ([L1357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1357)) and drives the acquire path ([BK-AGENT-006](006-job-acquisition.md)). |
| `opentelemetry-tracing` | `--opentelemetry-tracing` is true ([L264-L266](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L264-L266); test [`clicommand/agent_start_test.go` L25-L31](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_test.go#L25-L31)) | Local OTel tracing is enabled. | None on the control plane. Traces go to an OTLP destination. |
| `control-plane-otlp-tracing` | Always, unless reporting is disabled ([L268-L271](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L268-L271)) | The agent can consume `tracing` from the register response. | **Server (inferred):** the `AgentTracing` doc comment says the policy "may be included … when the agent advertises the control-plane-otlp-tracing capability" ([`api/tracing.go` L3-L6](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L3-L6)). The client applies the policy whether or not it advertised. |
| `control-plane-otlp-job-logs` | Always, unless reporting is disabled ([L271](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L271)); asserted by [`agent/integration/job_environment_integration_test.go` L92-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_environment_integration_test.go#L92-L100) | The agent can consume `otel` (including `job_logs`) from the register response. | **Server (inferred):** `AgentOTel` is "shared registration policy for agents advertising control-plane-otlp-job-logs" ([`api/tracing.go` L13-L21](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L13-L21)). See [BK-AGENT-008](008-job-logs.md). |
| `disconnect-after-job` | `--disconnect-after-job` is true ([L273-L275](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L273-L275)) | The agent will run one job per worker and then disconnect. | The finish request carries `ignore_agent_in_dispatches: true` ([`agent/agent_worker_action.go` L229-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L229-L238), field at [`api/jobs.go` L56-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L56-L63)); see [BK-AGENT-007](007-job-execution-lifecycle.md). |
| `disconnect-after-idle` | `--disconnect-after-idle-timeout` ≠ 0 ([L277-L279](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L277-L279)) | All workers will disconnect once all have been idle for the timeout. | Client-side timer only; ends with the normal disconnect ([`agent/agent_worker_action.go` L95-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L95-L99)). |
| `disconnect-after-uptime` | `--disconnect-after-uptime` ≠ 0 ([L281-L283](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L281-L283)) | The agent will stop taking work after a fixed lifetime. | Client-side timer; a paused agent waits to be resumed before exiting ([`agent/agent_worker_action.go` L84-L93](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L84-L93)). |
| `no-plugins` | `--no-plugins` is true ([L285-L287](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L285-L287)) | The agent will not load plugins. | None on the wire; enforced locally. |
| `no-script-eval` | `--no-command-eval` is true ([L289-L291](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L289-L291)) | The agent refuses arbitrary commands. | Duplicates `script_eval_enabled: false` in the same request ([L1352](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1352)). |
| `no-http2` | `--no-http2` is true ([L293-L295](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L293-L295)) | The agent's HTTP client will use HTTP/1.1 only. | Transport, see [BK-AGENT-001](001-transport-and-conventions.md) and [`--no-http2`](#--no-http2). |
| `allowed-repositories` | `--allowed-repositories` is non-empty ([L297-L299](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L297-L299)) | The agent will refuse jobs whose repository does not match. | Refusal is reported through finish with `signal_reason: agent_refused` and, when opted in, a captured error ([`agent/run_job.go` L236-L281](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L236-L281)). |
| `allowed-plugins` | `--allowed-plugins` is non-empty ([L301-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L301-L303)) | The agent will refuse jobs using other plugins. | As for `allowed-repositories`. |
| `experiment-<name>` | One entry per experiment enabled with `--experiment` / `BUILDKITE_AGENT_EXPERIMENT` ([L305-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L305-L307)). Unknown and promoted names are included too, because `Enabled` lists every enabled key ([`internal/experiments/experiments.go` L118-L135](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L118-L135), [L167-L178](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L167-L178)) | Operator opt-ins; `<name>` is free text. | See [Experiments](#experiments). |
| `env-http-proxy` | Environment variable `HTTP_PROXY` or `http_proxy` exists, even if empty ([L309-L311](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L309-L311), [L1867-L1870](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1867-L1870)) | An HTTP proxy is configured in the environment. | None. The transport is cloned from Go's default and so honours proxy variables ([`internal/agenthttp/client.go` L68-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L68-L70)), but the check does not look at `HTTPS_PROXY`, which is the variable that governs an `https` endpoint (Q-015-09). |
| `env-godebug` | Environment variable `GODEBUG` exists ([L313-L315](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L313-L315)) | Go runtime debug settings are in effect. | None. |
| `opentelemetry-metrics` | `--opentelemetry-metrics` is true ([L317-L319](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L317-L319)) | The agent exports metrics over OTLP. | None on the control plane. The exporter is configured from `OTEL_EXPORTER_OTLP_*` ([`metrics/metrics.go` L130-L175](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/metrics/metrics.go#L130-L175)). |
| `agent-core` | Sent as the only feature by `core.NewController` ([`core/controller.go` L57-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L57-L64)); never sent by `agent start` | The registrant is a library client, not a full agent. | See [The `core` library client](#the-core-library-client). |

### Reliability of advertisement

**Client:** no client code path reads the features it advertised. Three consequences follow.

1. `streaming-pings` under-reports. An agent pointed at any host other than `agent-edge.buildkite.com` (a compatible server, a proxy, or the pre-v3.122.0 default `agent.buildkite.com`, see [Evolution](#evolution-across-releases)) omits it, yet still opens the stream in `auto` and `stream-only` modes. The host check was added in [`5c3f300`](https://github.com/buildkite/agent/commit/5c3f300fe472f96ecd2382f8932c94b6f31453d3) (v3.120.0) and has not changed since.
2. `--no-feature-reporting` removes every entry, including `control-plane-otlp-*`, but `ApplyControlPlaneOTel` still runs on every registration response ([`clicommand/agent_start.go` L1453](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1453)).
3. The `experiment-*` names are operator text and need not name a real experiment.

**Server (required):** a server that implements `StreamPings` and supports `--ping-mode stream-only` agents MUST dispatch over the stream to agents that did not advertise `streaming-pings`; such an agent has no other way to receive work. A server MUST NOT reject a registration for lacking any feature string, because the operator can suppress them all. How the server should otherwise treat such an agent is open (Q-015-02).

**Server (inferred):** the `api/tracing.go` comments suggest the server decides whether to include `tracing` or `otel` in the register response from `features` ([`api/tracing.go` L3-L21](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L3-L21)). Including them for an agent that did not advertise is harmless to agents at or after the baseline, which apply them unconditionally. Older agents ignore unknown fields ([Unknown-field tolerance](#unknown-field-tolerance)). Whether the server uses `features` for anything beyond measurement is open (Q-015-01).

### Other register fields that act as capability or policy signals

The full schema is owned by [BK-AGENT-003](003-agent-lifecycle.md). This section covers only the fields that tell the server what the agent can or will do.

| Field | Source of value | Signal |
|---|---|---|
| `script_eval_enabled` (bool, always present) | `!--no-command-eval` ([L1352](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1352)); `core` defaults to `true`, overridable with `WithScriptEvalEnabled` ([`core/options.go` L80-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/options.go#L80-L86)) | **Server (inferred):** the agent refuses jobs whose command it would have to evaluate, so the server can avoid dispatching such jobs to it. The client enforces this locally whatever the server does. |
| `ignore_in_dispatches` (bool, always present) | `true` iff `--acquire-job` is set ([L1354-L1357](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1354-L1357)); always `true` for `core` ([`core/controller.go` L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L59)) | **Server (inferred):** do not assign dispatched work to this agent. **Client:** if a ping or stream nevertheless names a job in acquire-job mode, the agent logs an error, ignores the job and disconnects ([`agent/agent_worker_action.go` L145-L153](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L145-L153)). |
| `priority` (string, `omitempty`) | `--priority`; with `--spawn`, `--spawn-with-priority` replaces it by `static` (the `--priority` value), `ascending` (`"1"`, `"2"`, …) or `descending` (`"-1"`, `"-2"`, …) ([L1394-L1412](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1394-L1412)) | **Server (inferred):** "higher priorities are assigned work first" ([L398-L403](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L398-L403)). The client never validates `--priority`, so the string can be anything (Q-015-07). |
| `meta_data` (string array) | Tags from `--tags`, the `--tags-from-*` sources, Kubernetes `BUILDKITE_K8S_*` variables when the executor is `kubernetes`, and `queue=<--queue>` ([L1302-L1332](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1302-L1332)) | Targeting attributes for dispatch. The agent fails to start if `queue=` is supplied both ways ([L1323-L1330](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1323-L1330)). |
| `version`, `build` | `version.Version()` and `version.BuildNumber()`, set by `core.Client.Register` on every register request ([`core/client.go` L256-L263](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L256-L263)) | See [Versioning](#versioning). |

## Server-to-agent capability signals

These register-response and ping-response fields change client behaviour. Their schemas are owned elsewhere; here they are listed as capability levers.

| Field | Where | Effect on the client | Owner |
|---|---|---|---|
| `endpoint` | register response | If non-empty, the agent uses it as the base URL for all later calls ([`api/client.go` L176-L195](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L176-L195)) | [BK-AGENT-002](002-authentication-and-credentials.md) |
| `endpoint` | ping response | If non-empty and different, the agent switches after a successful ping to the new endpoint ([`agent/agent_worker_ping.go` L252-L263](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L252-L263)) | [BK-AGENT-004](004-dispatch-polling.md) |
| `endpoint` (field 1) | `StreamPingsResponse` | Reserved, never decoded ([`api/proto/agentedge.proto` L12-L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L12-L14)) | See [Reserved stream field](#reserved-stream-field-endpoint) |
| `request_headers` | register, ping, stream | `Buildkite-*` headers added to later requests ([`api/client.go` L191-L192](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L191-L192), [`api/pings.go` L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L11), [`api/pings_streaming.go` L111-L129](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L111-L129)) | [BK-AGENT-002](002-authentication-and-credentials.md) |
| `ping_interval`, `heartbeat_interval`, `job_status_interval` | register response | Loop periods. `ping_interval` and `heartbeat_interval` feed `time.NewTicker` directly ([`agent/agent_worker_ping.go` L26-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L26-L32), [`agent/agent_worker_heartbeat.go` L15-L16](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_heartbeat.go#L15-L16)), which panics on a non-positive duration; `job_status_interval` of 0 defaults to 1 s ([`agent/job_runner.go` L220-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L220-L222)) | [BK-AGENT-003](003-agent-lifecycle.md) |
| `tracing`, `otel` | register response | `otel`, when present, supersedes `tracing` even when `otel.enabled` is false; local operator configuration wins over both ([`agent/control_plane_job_logs.go` L18-L35](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_job_logs.go#L18-L35), [`agent/control_plane_tracing.go` L46-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing.go#L46-L86)) | [BK-AGENT-008](008-job-logs.md) |
| `warnings` | register response, job accept/acquire payload | Registration warnings are logged once each across all spawned workers ([`clicommand/agent_start.go` L1441-L1445](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1441-L1445)); job warnings are written at the top of the job log ([`agent/run_job.go` L143-L148](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L143-L148)) | [BK-AGENT-003](003-agent-lifecycle.md), [BK-AGENT-006](006-job-acquisition.md) |
| `image` | job payload | Consumed only by the `docker` executor ([`agent/job_runner.go` L340](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L340), [`agent/run_job.go` L216-L224](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L216-L224)) | [BK-AGENT-006](006-job-acquisition.md) |

**Server (required):** a server MUST return positive `heartbeat_interval` to every `agent start` registrant, and positive `ping_interval` to every registrant whose ping mode includes polling (`auto`, `poll-only`), because the client constructs tickers from them without validation. The integration test server returns `ping_interval: 1`, `heartbeat_interval: 60`, `job_status_interval: 60` ([`agent/integration/job_environment_integration_test.go` L101-L103](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/integration/job_environment_integration_test.go#L101-L103)).

**Client:** the registration warnings mechanism is the client-visible channel for version support policy. The commit that added it says Buildkite returns warnings "when the agent's version is deprecated or unsupported" ([`44aad8d`](https://github.com/buildkite/agent/commit/44aad8da151c4674075177ecc9e7e2a41df46970), v4.2.1).

**Client:** `tracing.propagate_traceparent` is decoded ([`api/tracing.go` L9](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/tracing.go#L9)) but `ApplyControlPlaneTracing` never reads it ([`agent/control_plane_tracing.go` L53-L86](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_tracing.go#L53-L86)); a search of the tree finds no other consumer (Q-015-06).

### Stream keepalive gating

**Client:** every `StreamPings` request carries `agent_version`, set to `version.Version()`, the release version without the build number ([`api/pings_streaming.go` L76-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L76-L79); test [`api/pings_streaming_test.go` L66-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming_test.go#L66-L100)). The proto comment says: "Older agents omit this field and won't receive stream keepalives" ([`api/proto/agentedge.proto` L5-L10](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L5-L10)).

**Client:** at the baseline a `keepalive` action, and any action the client does not recognise, is a no-op that marks the stream healthy ([`agent/agent_worker_streaming.go` L276-L284](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L276-L284); test `TestAgentWorker_Streaming_NonActionsPreservePause`, [`agent/agent_worker_test.go` L1396](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1396)). Before [`fbdcda3`](https://github.com/buildkite/agent/commit/fbdcda3d2384e12e69070d3363db75770e408a02), an unset or unknown `oneof` fell through the type switch and was treated like `resume`, the idle message. That would resume a paused agent and reset its idle timer, according to the commit message.

**Client:** `agent_version` and keepalive handling are present in v4.10.0 and later on the v4 line, and in v3.138.3 on the v3 maintenance line ([`071df33`](https://github.com/buildkite/agent/commit/071df333106db6f89449d0edea3dbff0378fdac4)). They are absent from v4.9.0 and v3.138.2. Checked with `git show <tag>:api/proto/agentedge.proto`.

The server-side rule for keepalives and `agent_version`, with its basis, is stated once in [BK-AGENT-005, Request message](005-dispatch-streaming.md#request-message).

**Server (inferred):** gating on the presence of `agent_version` matches the client evidence. Gating only on its value does not: a rule such as "version ≥ 4.10.0" would wrongly exclude v3.138.3, which reports `3.138.3` and handles keepalives (Q-015-04).

### Reserved stream field `endpoint`

`StreamPingsResponse` reserves field number 1 and name `endpoint` ([`api/proto/agentedge.proto` L12-L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/proto/agentedge.proto#L12-L14)). The reservation was added in [`c3ea8aa`](https://github.com/buildkite/agent/commit/c3ea8aa53d4a6590f4a54b54f97deb71de14882e) (v4.0.0; cherry-picked to v3.137.2 as [`38b0796`](https://github.com/buildkite/agent/commit/38b0796366c1692e7d22fb62383fb2cd11abdfc8)). No version of the proto in this repository ever defined field 1; the first proto, [`056a17d`](https://github.com/buildkite/agent/commit/056a17d70dd40b13518b96318d61b38f3ee29bb0) (v3.119.0), starts the `oneof` at 2.

**Client:** a value sent in field 1 would be decoded as an unknown field and ignored, so the reservation records schema history rather than a client constraint.

**Server (inferred):** the reservation implies field 1 should not be reused with a new meaning, because agents from before the reservation may have decoded it (Q-015-03). The stream offers no endpoint rotation; endpoint changes reach the agent only through register and polling-ping responses.

**Open:** what field 1 carried on the server side, and whether any released agent decoded it (Q-015-03).

## Versioning

### Path prefix

**Client:** `/v3` is part of the endpoint string; the client never adds or checks a version segment. The default is `https://agent-edge.buildkite.com/v3` ([`clicommand/global.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L29), [`api/client.go` L27-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L27-L29), [`core/controller.go` L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L28)). Request paths are joined onto it ([`api/client.go` L547-L549](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L547-L549)), so an operator may set any base path with `--endpoint` and the client will use it unchanged. The streaming RPC alone discards the endpoint's path and dials the host root ([`api/pings_streaming.go` L33-L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L33-L44)); see [BK-AGENT-005](005-dispatch-streaming.md).

**Server (required):** a server MUST serve the REST operations under whatever base URL it gives agents (through `--endpoint` or the `endpoint` response fields), and, if it implements streaming, MUST serve `/agentedge.v1.AgentEdgeService/StreamPings` at the root of the same scheme and authority.

### Self-reported version

| Signal | Format | Source |
|---|---|---|
| `version` (register body) | Contents of `version/VERSION`, trimmed: `4.15.0` at the baseline. Pre-releases match `\A(?:\d+\.){1,2}\d+(?:-[a-zA-Z]+(?:\.\d+)?)?\z`, so two-component forms like `4.16-beta.1` are possible | [`version/version.go` L12-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L12-L25), [`version/version_test.go` L8-L13](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version_test.go#L8-L13) |
| `build` (register body) | CI build number injected at link time; `x` for any other build | [`version/version.go` L18-L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L18-L39) |
| `User-Agent` (every REST request and the stream) | `buildkite-agent/<version>.<build> (<GOOS>; <GOARCH>)`, for example `buildkite-agent/4.15.0.x (linux; amd64)`. A bare `api.Client` with no `UserAgent` sends `buildkite-agent/api`; `core` callers may override with `WithUserAgent` | [`version/version.go` L74-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/version/version.go#L74-L84), [`clicommand/global.go` L599-L602](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L602), [`api/client.go` L92-L94](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L92-L94), [`api/pings_streaming.go` L18-L27](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L18-L27), [`core/options.go` L49-L55](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/options.go#L49-L55) |
| `agent_version` (stream request) | `version.Version()` with no build suffix | [`api/pings_streaming.go` L76-L79](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L76-L79) |

**Client:** the `User-Agent` concatenates version and build with a dot, so `4.15.0.x` is not valid SemVer. A parser that wants the release version should use the register `version` field or the stream's `agent_version`.

**Client:** the job subprocesses (bootstrap and CLI subcommands) build their clients through the same `loadAPIClientConfig`, so they send the same `User-Agent` ([`clicommand/global.go` L599-L630](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L599-L630)). The bootstrap's secrets client sets only `Endpoint` and `Token`, so it sends `User-Agent: buildkite-agent/api` and ignores `BUILDKITE_NO_HTTP2` ([`internal/job/executor.go` L1209-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1209-L1212)). The bootstrap's captured-error and promise-failure reporters set `UserAgent: version.UserAgent()` explicitly ([`internal/job/api.go` L115-L120](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L115-L120), [L139-L144](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L139-L144)).

### No protocol version negotiation

**Client:** the agent does not send a protocol-version header or field and does not read one. The only response headers the control-plane clients read are `Retry-After` and `Content-Type` (search of `Header.Get(` across `api/`, `agent/`, `core/`, `clicommand/`: [`core/client.go` L148](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L148), [L288](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L288), [`api/client.go` L505](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L505), and the per-operation retry sites listed in [BK-AGENT-014](014-error-handling-and-reliability.md)). No feature or version check in the client gates which operations it calls. The `features` array, `version` and `agent_version` flow one way, to the server, which may vary its responses; the warnings field is the only documented channel back.

### Unknown-field tolerance

**Client:** REST responses are decoded with `json.NewDecoder(...).Decode(v)` without `DisallowUnknownFields` ([`api/client.go` L380](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L380)), so additional fields are ignored. Proto3 decoding likewise keeps unknown fields without acting on them; the keepalive test builds such a message with an unknown field 99 ([`agent/agent_worker_test.go` L1396](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_test.go#L1396)).

**Server (inferred):** additive response fields are the protocol's evolution mechanism. Every response field added in recent releases (`tracing` in v3.136.1; `warnings`, `otel`, `image`, stream `request_headers` from v4.0.0 and v3.137.2; stream `keepalive` from v4.10.0 and v3.138.3) is optional, and its absence leaves the client on its prior behaviour.

### Backwards-compatibility hints in the client

- **Deprecated aliases.** `GithubCodeAccessTokenRequest`, `GithubCodeAccessTokenResponse` and `GenerateGithubCodeAccessToken` are kept "for compatibility" as aliases of the repository-access-token API, and call the same `jobs/{id}/repository_access_token` path ([`api/repository_access_token.go` L21-L25](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L21-L25), [L80-L84](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/repository_access_token.go#L80-L84)). They are Go-API aliases with no non-test caller and no distinct wire form.
- **Legacy job-env flag.** `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS` and the newer `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS` both enable repository credentials; when both are set the legacy behaviour wins "so existing jobs retain their pre-setUp GitHub rewrite while the provider-neutral flag rolls out" ([`internal/job/executor.go` L408-L437](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L408-L437)). See [BK-AGENT-012](012-secrets-oidc-repository-credentials.md).
- **`omitzero` versus `omitempty`.** The only `omitzero` tag in `api/` is on the ping `request_headers` map, commented "omit nil, keep empty map" ([`api/pings.go` L11](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings.go#L11)). It matters only when the client re-encodes a ping; on decode, an explicit empty object means "clear the headers" and an absent field means "keep them" ([`api/client.go` L197-L202](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L197-L202)). The register response's `request_headers` has no tag option, which makes no difference to decoding. See [BK-AGENT-002](002-authentication-and-credentials.md).
- **Pointer-valued optional field.** `ignore_agent_in_dispatches` in the finish request is `*bool` with `omitempty`: older-behaviour finishes omit it entirely, and only `disconnect-after-job` (or a `core` caller) sends `true` ([`api/jobs.go` L56-L63](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/jobs.go#L56-L63)).
- **Server messages matched by text.** Registration with a job acquisition token treats `422` with the exact message `Job is not eligible for job acquisition registration` as a distinct, non-retryable rejection ([`core/client.go` L301-L307](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L301-L307)). **Server (required):** a server that rejects acquisition-token registrations for ineligible jobs MUST use exactly this message for the agent to exit with code 27. See [BK-AGENT-006](006-job-acquisition.md).
- **Cache diagnostics.** `cache restore` help text: "Older registries may not provide search diagnostics" ([`clicommand/cache_restore.go` L95-L102](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cache_restore.go#L95-L102)). See [BK-AGENT-013](013-cache.md).
- **Kubernetes legacy variable.** `BUILDKITE_KUBERNETES_EXEC=true` is still set in bootstrap containers "because some users depend on it as a k8s environment detection mechanism" ([`clicommand/kubernetes_bootstrap.go` L175-L179](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/kubernetes_bootstrap.go#L175-L179)). It is local and has no wire effect.
- **Stream keepalives.** See [Stream keepalive gating](#stream-keepalive-gating).

### Evolution across releases

`CHANGELOG.md` is absent at the baseline; it was deleted in [`9905fc9`](https://github.com/buildkite/agent/commit/9905fc9092fd6c5d2d3904818d476355e827b6cf). The v4 rows below come from `git log v4.0.0..HEAD -- api/ proto/` (26 commits; `proto/` does not exist at the top level, so the proto changes come from `api/proto/`). The earlier rows were found with `git log -S` on the relevant identifiers. Each commit is mapped to its first release with `git tag --contains`. Test-only and refactoring commits are omitted. The v3 maintenance line (v3.137.x, v3.138.x) is not an ancestor of v4.0.0 and receives selected backports.

| First release | Commit | Wire-visible change | Spec |
|---|---|---|---|
| v3.119.0 | [`056a17d`](https://github.com/buildkite/agent/commit/056a17d70dd40b13518b96318d61b38f3ee29bb0), [`ba82ed7`](https://github.com/buildkite/agent/commit/ba82ed73af7a91e8ca4b26f56ae09d328c14be16) | `agentedge.v1` proto and `--ping-mode` introduced (`ping-only` renamed `poll-only` in v3.119.1, [`ed231f8`](https://github.com/buildkite/agent/commit/ed231f8756a17dc85a14b6a94a788606306cfc02)) | [BK-AGENT-005](005-dispatch-streaming.md) |
| v3.120.0 | [`5c3f300`](https://github.com/buildkite/agent/commit/5c3f300fe472f96ecd2382f8932c94b6f31453d3) | `streaming-pings` feature string, gated on endpoint host | this spec |
| v3.122.0 | [`cc9717d`](https://github.com/buildkite/agent/commit/cc9717d2fc9933af3cbb2c9709432cc319e6babf) | Default endpoint changed from `https://agent.buildkite.com/v3` to `https://agent-edge.buildkite.com/v3` | [BK-AGENT-001](001-transport-and-conventions.md) |
| v3.136.1 | [`500b553`](https://github.com/buildkite/agent/commit/500b553bd37a0a7cee4556aa98cabf2d3f2fab61) | `tracing` registration policy; `control-plane-otlp-tracing` feature | [BK-AGENT-008](008-job-logs.md) |
| v4.0.0 | [`2c220e8`](https://github.com/buildkite/agent/commit/2c220e8c457572f03ca5e2346fa81a5e8265b23a) | `POST jobs/{id}/header_times` removed; v4 agents never call it | [BK-AGENT-007](007-job-execution-lifecycle.md) |
| v4.0.0 | [`c3ea8aa`](https://github.com/buildkite/agent/commit/c3ea8aa53d4a6590f4a54b54f97deb71de14882e) | Stream `request_headers` (field 6) applied; field 1 `endpoint` reserved | [BK-AGENT-005](005-dispatch-streaming.md) |
| v4.0.0 | [`f16002e`](https://github.com/buildkite/agent/commit/f16002e76ad75f4707bade27c94a3a61e40566fd) | Undecodable 2xx bodies become retryable errors | [BK-AGENT-014](014-error-handling-and-reliability.md) |
| v4.0.2 | [`87bd2d3`](https://github.com/buildkite/agent/commit/87bd2d3cb8bc6cfdc4b3c3dee27a9f40e321ee34), [`845f0ce`](https://github.com/buildkite/agent/commit/845f0cec7f077fce833601bb7e81e18c0e600d15), [`b43b2c7`](https://github.com/buildkite/agent/commit/b43b2c7c9a5c7e31185a0e1a9a8534f98998a503) | Cache restore confirmation; server-configured retention, as days | [BK-AGENT-013](013-cache.md) |
| v4.0.6 | [`72292a0`](https://github.com/buildkite/agent/commit/72292a08143e906e0f2de4787fa357004eece5de) | Captured job errors (`job capture-error`) | [BK-AGENT-007](007-job-execution-lifecycle.md) |
| v4.0.7 | [`fe8ffe2`](https://github.com/buildkite/agent/commit/fe8ffe2bfe98234a77b79b113186809278e206c3) | Repository credentials response gains `username` | [BK-AGENT-012](012-secrets-oidc-repository-credentials.md) |
| v4.0.7 | [`23be5db`](https://github.com/buildkite/agent/commit/23be5db133ac448c305daceb1bc93018f810cf33), [`a62bbf0`](https://github.com/buildkite/agent/commit/a62bbf03fc222c8414d64789da9e15236f9a3a08) | Cache restore search diagnostics | [BK-AGENT-013](013-cache.md) |
| v4.1.0 | [`8ff5751`](https://github.com/buildkite/agent/commit/8ff575189ad88271ad4c2603a4f41e9103c9a82f) | Cache stats on commit and confirm | [BK-AGENT-013](013-cache.md) |
| v4.2.1 | [`44aad8d`](https://github.com/buildkite/agent/commit/44aad8da151c4674075177ecc9e7e2a41df46970) | `warnings` on register response and job payload | [BK-AGENT-003](003-agent-lifecycle.md), [BK-AGENT-006](006-job-acquisition.md) |
| v4.3.0 | [`63e72b7`](https://github.com/buildkite/agent/commit/63e72b771d3135ae04cbe21a4d37e484c6613d57) | Conditional cache expiry | [BK-AGENT-013](013-cache.md) |
| v4.5.0 | [`f68bd0a`](https://github.com/buildkite/agent/commit/f68bd0a0c479b73ae3a43c0fdb76e9ddf3a8db74) | `context` removed from captured job errors | [BK-AGENT-007](007-job-execution-lifecycle.md) |
| v4.7.0 | [`4bad904`](https://github.com/buildkite/agent/commit/4bad9043f16fdac889efbec5a9f3d30ad035f41c) | HTTP/2 transport configuration (health-check PINGs) | [BK-AGENT-001](001-transport-and-conventions.md) |
| v4.9.0 | [`1974697`](https://github.com/buildkite/agent/commit/1974697a9352cfb3f557baad851d992947f178c6) | `Accept: application/json` on REST requests | [BK-AGENT-001](001-transport-and-conventions.md) |
| v4.10.0 | [`0f212c5`](https://github.com/buildkite/agent/commit/0f212c5e5176bdef8b653d7721a346629781b5ac), [`d356914`](https://github.com/buildkite/agent/commit/d35691433c708fa0ebe61d9b5e97cf2198456f02) | Stream has no whole-response timeout; setup bounded by the API timeout | [BK-AGENT-005](005-dispatch-streaming.md) |
| v4.10.0 | [`fbdcda3`](https://github.com/buildkite/agent/commit/fbdcda3d2384e12e69070d3363db75770e408a02) | `agent_version` in stream request; `keepalive` action; unknown actions are no-ops | this spec, [BK-AGENT-005](005-dispatch-streaming.md) |
| v4.13.0 | [`59230f8`](https://github.com/buildkite/agent/commit/59230f8b409c74863a8486bfb8b89f3ee4925dfb) | Job `image` consumed by the experimental `docker` executor | [BK-AGENT-006](006-job-acquisition.md) |
| v4.14.0 | [`4766977`](https://github.com/buildkite/agent/commit/4766977acecb2d470ab296d843b75ec82fb7726e), [`e8ba3f9`](https://github.com/buildkite/agent/commit/e8ba3f946fc2a0baeefe3fb66482da048b76fb1a) | `otel` registration policy and control-plane OTLP job logs; `control-plane-otlp-job-logs` feature | [BK-AGENT-008](008-job-logs.md) |

**Server (inferred):** a server that must also serve v3 agents cannot rely on this baseline alone. For example, v3 agents call the removed `header_times` operation, and v3 agents before 3.138.3 cannot accept keepalives. v3 compatibility is outside the baseline (Q-015-10).

## Experiments

**Client:** experiments are enabled per process from `--experiment` / `BUILDKITE_AGENT_EXPERIMENT` ([`clicommand/global.go` L140-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L140-L145), [L527-L535](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L527-L535)). Unknown names produce a warning, not an error ([`internal/experiments/experiments.go` L103-L116](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L103-L116); [`EXPERIMENTS.md`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/EXPERIMENTS.md)). `agent start` passes the enabled list to every job as `BUILDKITE_AGENT_EXPERIMENT` ([`agent/job_runner.go` L746](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L746)), so the same experiments apply to the bootstrap and to CLI subcommands run by the job.

Available experiments are listed at [`internal/experiments/experiments.go` L24-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/experiments/experiments.go#L24-L69). Every `IsEnabled` call site outside the package was traced (`grep experiments.IsEnabled`):

| Experiment | Gate site | Wire effect |
|---|---|---|
| `post-bootstrap-hook` | [`agent/run_job.go` L319-L321](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L319-L321) | **Timing.** The hook runs in cleanup before the finish call ([`agent/run_job.go` L586-L592](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L586-L592), finish at [L627](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L627)), delaying finish by up to the hook timeout (default 1 s per `EXPERIMENTS.md`). No new operation; the hook's own environment includes the job token and endpoint ([`agent/job_runner.go` L1043-L1064](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1043-L1064)), so it may call job-scoped operations. |
| `pre-bootstrap-hook-timeout` | [`agent/job_runner.go` L970-L978](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L970-L978) | **Outcome.** A timed-out `pre-bootstrap` hook rejects the job: a captured error `buildkite.job_rejected` (if opted in) and finish with `exit_status: -1`, `signal_reason: agent_refused` ([`agent/run_job.go` L290-L312](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L290-L312)). The timeout is `--pre-bootstrap-timeout` / `BUILDKITE_PRE_BOOTSTRAP_TIMEOUT` ([`clicommand/agent_start.go` L433-L438](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L433-L438)), defaulting to 10 s ([`agent/agent_configuration.go` L14](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_configuration.go#L14)). Without the experiment the hook has no dedicated timeout. |
| `docker-executor` | [`clicommand/agent_start.go` L929-L931](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L929-L931) | **Payload consumption.** Prerequisite for `--executor docker`, which consumes the job `image` field (see [Executors](#executors)). |
| `program-status` | [`agent/job_runner.go` L751](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L751), [`internal/job/executor.go` L180-L190](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L180-L190) | **Log content.** Adds `# Program status:` description lines to the job log and OSC 7501 sequences; span events when tracing. No new operation ([BK-AGENT-008](008-job-logs.md)). |
| `pty-raw` | [`internal/process/process.go` L250](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/process/process.go#L250) | **Log content.** Output bytes lose LF→CRLF translation. |
| `interpolation-prefers-runtime-env` | [`clicommand/pipeline_upload.go` L786](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/pipeline_upload.go#L786) | **Payload content.** Changes the interpolated pipeline sent by pipeline upload ([BK-AGENT-010](010-pipeline-uploads.md)). |
| `origin-clonekit` | [`internal/job/checkout_origin_clonekit.go` L43](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L43) | **Indirect.** Runs `git credential fill` for `origin.cursor.com` ([L58-L88](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_origin_clonekit.go#L58-L88)), which reaches the repository-credentials operation only if the job enabled the agent's credential helper ([BK-AGENT-012](012-secrets-oidc-repository-credentials.md)). Pack downloads go to Origin, not the control plane. |
| `zip-plugins` | [`internal/job/plugin.go` L461-L462](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/plugin.go#L461-L462) | None on the control plane: plugin archives are fetched from their own URLs. |
| `legacy-post-hook-order` | [`internal/job/executor.go` L1289](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1289), [L1339](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1339), [`internal/job/checkout.go` L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout.go#L110) | None beyond log ordering. |
| `agent-api` | [`clicommand/agent_start.go` L1029-L1035](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1029-L1035) | None: a local Unix-socket API between agent processes. |

Every enabled experiment, known or not, also appears as `experiment-<name>` in `features`.

## Configuration and gates

### `--ping-mode`

`auto` (default), `poll-only`, `ping-only` (an alias canonicalised to `poll-only`) and `stream-only` ([`clicommand/agent_start.go` L72-L82](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L72-L82), [L797-L802](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L797-L802), [L911-L918](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L911-L918)).

- `auto` runs the polling loop, the streaming loop and a debouncer. The stream is preferred while healthy, and the agent falls back to polling permanently after `Unauthenticated`, `PermissionDenied` or `Unimplemented` ([`agent/agent_worker.go` L182-L193](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L182-L193), [L335-L356](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L335-L356)).
- `poll-only` never calls `StreamPings`.
- `stream-only` never calls ping; an unrecoverable stream error terminates the worker.

**Client:** the agent stops retrying `StreamPings` only on `Unimplemented`, `Unauthenticated` or `PermissionDenied`. Other codes mark the stream unhealthy, which hands dispatch to polling ([`agent/agent_worker_streaming.go` L240-L245](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L240-L245)), and keep the streaming loop retrying in the background with up to 64 s of backoff ([`agent/agent_worker_streaming.go` L66-L69](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_streaming.go#L66-L69)). The exact HTTP-to-code mapping is in [BK-AGENT-005](005-dispatch-streaming.md). **Server (inferred):** a server without `StreamPings` therefore works with `auto` agents whatever it answers. Answering `Unimplemented` avoids the background retries. No answer helps `stream-only` agents.

### `--acquire-job`

Sets the `acquire-job` feature and `ignore_in_dispatches: true`, forbids `--spawn` > 1 ([`clicommand/agent_start.go` L1368-L1377](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1368-L1377)), and replaces accept with acquire. The ping/stream loop still runs after the job, so the agent can learn whether it is paused ([`agent/agent_worker.go` L295-L317](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L317)). The process exits 27 when acquisition is rejected and 28 when the job stays locked ([`clicommand/agent_start.go` L1515-L1527](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1515-L1527)). Owned by [BK-AGENT-006](006-job-acquisition.md).

### `--disconnect-after-*`

- `--disconnect-after-job` adds `ignore_agent_in_dispatches: true` to every finish ([`agent/agent_worker_action.go` L229-L238](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L229-L238)), and the worker exits at the next non-pause action after the job ([L155-L163](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L155-L163)).
- `--disconnect-after-idle-timeout` and `--disconnect-after-uptime` are client-side timers that end in the normal disconnect. A pause defers both ([L84-L99](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_action.go#L84-L99)). The idle timeout is pool-wide: it fires only when all spawned workers are idle ([`agent/agent_pool.go` L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L91)).

**Client:** none of these adds an operation; they change when disconnect is called.

**Server (inferred):** the server learns of them only through the feature strings and the finish flag.

### `--spawn`, `--spawn-per-cpu`, `--spawn-with-priority`

**Client:** with N workers (`--spawn N`, or CPUs × `--spawn-per-cpu`), the agent sends N register requests concurrently. They are identical except for `name` (where `%spawn` is replaced by the 1-based index) and `priority` ([`clicommand/agent_start.go` L1361-L1414](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1361-L1414), [L1433-L1475](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1433-L1475)). Each worker then connects, heartbeats, pings or streams, and disconnects with its own access token ([`agent/agent_pool.go` L112-L130](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_pool.go#L112-L130)). `hostname`, `machine_id`, `pid`, `version`, `features` and `meta_data` are identical across the N requests.

**Server (required):** a server MUST accept concurrent registrations from one host and process that differ only in `name` and `priority`, and MUST issue each its own agent identity and access token.

**Client:** placeholders other than `%spawn` in `--name` are not expanded by the client (no other interpolation exists in the tree), and the default name is empty ([`clicommand/agent_start.go` L392-L397](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L392-L397)). Naming semantics belong to [BK-AGENT-003](003-agent-lifecycle.md).

### `--no-http2`

**Client:** disables HTTP/2 on the shared transport and forces ALPN to `http/1.1` ([`internal/agenthttp/client.go` L77-L98](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/agenthttp/client.go#L77-L98)), and passes `BUILDKITE_NO_HTTP2` to jobs ([`agent/job_runner.go` L640](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L640)). The streaming client shares this transport ([`api/client.go` L115-L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L115-L121), [`api/pings_streaming.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/pings_streaming.go#L41-L46)) and uses the gRPC protocol (`connect.WithGRPC()`), and nothing disables streaming when HTTP/2 is off. The stream therefore runs over HTTP/1.1. The upstream worker tests already exercise the stream over HTTP/1.1, against a plain `httptest.NewServer` ([`agent/fake_api_server_test.go` L110](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/fake_api_server_test.go#L110)). The local experiment in [BK-AGENT-005, HTTP version](005-dispatch-streaming.md#http-version) found the same results with plain HTTP/1.1, HTTP/2 over TLS, and HTTP/1.1 over TLS with `DisableHTTP2: true`. A server must serve gRPC over HTTP/1.1 for the stream to work for such agents, and always must for `stream-only` agents. In `auto` mode it may instead answer 404 or `UNIMPLEMENTED`, and the agent polls ([BK-AGENT-005](005-dispatch-streaming.md#http-version)). What remains open is whether production endpoints do so for `--no-http2` agents over TLS (Q-015-05).

### `--endpoint`

**Client:** sets the base URL for registration and every later call until a response supplies a replacement. Non-default values are logged ([`clicommand/agent_start.go` L1231-L1233](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1231-L1233)). The host determines whether `streaming-pings` is advertised. Jobs receive the effective endpoint as `BUILDKITE_AGENT_ENDPOINT` ([`agent/job_runner.go` L636-L650](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L636-L650)).

### `--tags*`, `--queue`, `--priority`

See [Other register fields](#other-register-fields-that-act-as-capability-or-policy-signals). Tag sources are evaluated once at startup. The register response's `meta_data` is only logged ([`core/client.go` L317-L318](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L317-L318)).

### `BUILDKITE_REQUEST_HEADER_*`

**Client:** every `api.Client` seeds its `Buildkite-*` request headers from `BUILDKITE_REQUEST_HEADER_<NAME>` environment variables ([`api/client.go` L121](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L121), [L131-L155](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L131-L155)). This includes the `agent start` process, so an operator can add headers to `register`. The agent re-exports the server-specified headers to jobs under the same prefix ([`agent/job_runner.go` L642-L651](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L642-L651)), so CLI subcommands send them too. Header sources and precedence are owned by [BK-AGENT-002](002-authentication-and-credentials.md).

### Signature verification and signing

**Client:** `--verification-jwks-file` (or a KMS verification key) together with `--verification-failure-behavior` (`block` or `warn`) decides whether the agent refuses unsigned or mis-signed jobs. A refusal happens after start, and finishes with `exit_status: -1` and `signal_reason: signature_rejected` ([`agent/run_job.go` L162-L224](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L162-L224)). The `--signing-*` flags add no operation; they are passed to jobs as `BUILDKITE_AGENT_JWKS_FILE`, `BUILDKITE_AGENT_AWS_KMS_KEY` and so on ([`agent/job_runner.go` L784-L795](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L784-L795)), and only change the signatures that `pipeline upload` sends ([BK-AGENT-010](010-pipeline-uploads.md)).

### `--job-logs-otlp`

**Client:** `--job-logs-otlp` / `BUILDKITE_JOB_LOGS_OTLP` ([`clicommand/agent_start.go` L461-L465](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L461-L465)) enables OTLP job-log export from local configuration. Explicitly setting it to false overrides a server `otel.job_logs: true` policy ([`agent/control_plane_job_logs.go` L50-L56](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/control_plane_job_logs.go#L50-L56), [`clicommand/agent_start.go` L887](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L887)). See [BK-AGENT-008](008-job-logs.md).

### Environment-variable aliases

Every `agent start` flag that changes what reaches the wire, with its environment-variable alias. The table was generated from the `Sources: cli.EnvVars(...)` declarations in `clicommand/agent_start.go`, `clicommand/global.go` and `clicommand/cancel_signal.go`, and each row cites its declaration. Values from the config file use the flag name. `--tracing-propagate-traceparent` has no flag declaration at the baseline: only the environment variable and the config-file key are checked.

| Flag | Environment variable(s) | Wire effect | Declared at |
|---|---|---|---|
| `--token` | `BUILDKITE_AGENT_TOKEN` | `registration-token` sent on register | [`clicommand/global.go` L41-L46](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L41-L46) |
| `--endpoint` | `BUILDKITE_AGENT_ENDPOINT` | Base URL for every call; host decides `streaming-pings` | [`clicommand/global.go` L48-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L48-L53) |
| `--no-http2` | `BUILDKITE_NO_HTTP2` | HTTP/1.1 only, including the stream; `no-http2` feature | [`clicommand/global.go` L55-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L55-L59) |
| `--name` | `BUILDKITE_AGENT_NAME` | Register `name` (`%spawn` expanded) | [`clicommand/agent_start.go` L392-L397](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L392-L397) |
| `--priority` | `BUILDKITE_AGENT_PRIORITY` | Register `priority` | [`clicommand/agent_start.go` L398-L403](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L398-L403) |
| `--spawn` | `BUILDKITE_AGENT_SPAWN` | Number of concurrent registrations and sessions | [`clicommand/agent_start.go` L721-L726](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L721-L726) |
| `--spawn-per-cpu` | `BUILDKITE_AGENT_SPAWN_PER_CPU` | As `--spawn`, multiplied by CPU count | [`clicommand/agent_start.go` L727-L732](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L727-L732) |
| `--spawn-with-priority` | `BUILDKITE_AGENT_SPAWN_WITH_PRIORITY` | Per-worker register `priority` | [`clicommand/agent_start.go` L733-L738](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L733-L738) |
| `--queue` | `BUILDKITE_AGENT_QUEUE` | Adds `queue=` to register `meta_data` | [`clicommand/agent_start.go` L476-L480](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L476-L480) |
| `--tags` | `BUILDKITE_AGENT_TAGS` | Register `meta_data` | [`clicommand/agent_start.go` L481-L486](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L481-L486) |
| `--tags-from-host` | `BUILDKITE_AGENT_TAGS_FROM_HOST` | Register `meta_data` | [`clicommand/agent_start.go` L487-L491](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L487-L491) |
| `--tags-from-ec2-meta-data` | `BUILDKITE_AGENT_TAGS_FROM_EC2_META_DATA` | Register `meta_data` | [`clicommand/agent_start.go` L492-L496](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L492-L496) |
| `--tags-from-ec2-meta-data-paths` | `BUILDKITE_AGENT_TAGS_FROM_EC2_META_DATA_PATHS` | Register `meta_data` | [`clicommand/agent_start.go` L497-L502](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L497-L502) |
| `--tags-from-ec2-tags` | `BUILDKITE_AGENT_TAGS_FROM_EC2_TAGS` | Register `meta_data` | [`clicommand/agent_start.go` L503-L507](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L503-L507) |
| `--tags-from-ecs-meta-data` | `BUILDKITE_AGENT_TAGS_FROM_ECS_META_DATA` | Register `meta_data` | [`clicommand/agent_start.go` L508-L512](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L508-L512) |
| `--tags-from-gcp-meta-data` | `BUILDKITE_AGENT_TAGS_FROM_GCP_META_DATA` | Register `meta_data` | [`clicommand/agent_start.go` L513-L517](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L513-L517) |
| `--tags-from-gcp-meta-data-paths` | `BUILDKITE_AGENT_TAGS_FROM_GCP_META_DATA_PATHS` | Register `meta_data` | [`clicommand/agent_start.go` L518-L523](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L518-L523) |
| `--tags-from-gcp-labels` | `BUILDKITE_AGENT_TAGS_FROM_GCP_LABELS` | Register `meta_data` | [`clicommand/agent_start.go` L524-L528](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L524-L528) |
| `--wait-for-ec2-tags-timeout` | `BUILDKITE_AGENT_WAIT_FOR_EC2_TAGS_TIMEOUT` | Delay before register while tags are fetched | [`clicommand/agent_start.go` L529-L534](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L529-L534) |
| `--wait-for-ec2-meta-data-timeout` | `BUILDKITE_AGENT_WAIT_FOR_EC2_META_DATA_TIMEOUT` | Delay before register while tags are fetched | [`clicommand/agent_start.go` L535-L540](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L535-L540) |
| `--wait-for-ecs-meta-data-timeout` | `BUILDKITE_AGENT_WAIT_FOR_ECS_META_DATA_TIMEOUT` | Delay before register while tags are fetched | [`clicommand/agent_start.go` L541-L546](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L541-L546) |
| `--wait-for-gcp-labels-timeout` | `BUILDKITE_AGENT_WAIT_FOR_GCP_LABELS_TIMEOUT` | Delay before register while tags are fetched | [`clicommand/agent_start.go` L547-L552](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L547-L552) |
| `--fail-on-missing-tags` | `BUILDKITE_AGENT_FAIL_ON_MISSING_TAGS` | Agent exits before register if a tag source fails | [`clicommand/agent_start.go` L553-L557](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L553-L557) |
| `--ping-mode` | `BUILDKITE_AGENT_PING_MODE` | Selects ping, stream or both; `streaming-pings` feature | [`clicommand/agent_start.go` L797-L802](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L797-L802) |
| `--acquire-job` | `BUILDKITE_AGENT_ACQUIRE_JOB` | Acquire instead of accept; `ignore_in_dispatches`; `acquire-job` feature | [`clicommand/agent_start.go` L404-L409](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L404-L409) |
| `--disconnect-after-job` | `BUILDKITE_AGENT_DISCONNECT_AFTER_JOB` | Finish `ignore_agent_in_dispatches: true`; feature | [`clicommand/agent_start.go` L415-L419](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L415-L419) |
| `--disconnect-after-idle-timeout` | `BUILDKITE_AGENT_DISCONNECT_AFTER_IDLE_TIMEOUT` | Timing of disconnect; feature | [`clicommand/agent_start.go` L420-L425](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L420-L425) |
| `--disconnect-after-uptime` | `BUILDKITE_AGENT_DISCONNECT_AFTER_UPTIME` | Timing of disconnect; feature | [`clicommand/agent_start.go` L426-L431](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L426-L431) |
| `--no-feature-reporting` | `BUILDKITE_AGENT_NO_FEATURE_REPORTING` | Register `features: []` | [`clicommand/agent_start.go` L680-L684](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L680-L684) |
| `--experiment` | `BUILDKITE_AGENT_EXPERIMENT` | `experiment-*` features; see [Experiments](#experiments) | [`clicommand/global.go` L140-L145](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L140-L145) |
| `--git-mirrors-path` | `BUILDKITE_GIT_MIRRORS_PATH` | `git-mirrors` feature | [`clicommand/global.go` L326-L331](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L326-L331) |
| `--no-command-eval` | `BUILDKITE_NO_COMMAND_EVAL` | Register `script_eval_enabled: false`; `no-script-eval` feature; refusals | [`clicommand/agent_start.go` L649-L653](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L649-L653) |
| `--no-plugins` | `BUILDKITE_NO_PLUGINS` | `no-plugins` feature | [`clicommand/agent_start.go` L654-L658](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L654-L658) |
| `--allowed-repositories` | `BUILDKITE_ALLOWED_REPOSITORIES` | `allowed-repositories` feature; refusals finish `agent_refused` | [`clicommand/agent_start.go` L685-L690](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L685-L690) |
| `--allowed-plugins` | `BUILDKITE_ALLOWED_PLUGINS` | `allowed-plugins` feature; refusals finish `agent_refused` | [`clicommand/agent_start.go` L704-L709](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L704-L709) |
| `--allowed-environment-variables` | `BUILDKITE_ALLOWED_ENVIRONMENT_VARIABLES` | Refusals finish `agent_refused` | [`clicommand/agent_start.go` L698-L703](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L698-L703) |
| `--verification-jwks-file` | `BUILDKITE_AGENT_VERIFICATION_JWKS_FILE` | Refusals finish `signature_rejected` | [`clicommand/agent_start.go` L752-L757](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L752-L757) |
| `--verification-failure-behavior` | `BUILDKITE_AGENT_JOB_VERIFICATION_NO_SIGNATURE_BEHAVIOR` | `block` refuses, `warn` runs unverified jobs | [`clicommand/agent_start.go` L784-L789](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L784-L789) |
| `--signing-jwks-file` | `BUILDKITE_AGENT_SIGNING_JWKS_FILE` | Signatures sent by `pipeline upload` | [`clicommand/agent_start.go` L758-L763](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L758-L763) |
| `--signing-jwks-key-id` | `BUILDKITE_AGENT_SIGNING_JWKS_KEY_ID` | Signatures sent by `pipeline upload` | [`clicommand/agent_start.go` L764-L768](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L764-L768) |
| `--signing-aws-kms-key` | `BUILDKITE_AGENT_SIGNING_AWS_KMS_KEY` | Signatures sent by `pipeline upload` | [`clicommand/agent_start.go` L769-L773](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L769-L773) |
| `--signing-gcp-kms-key` | `BUILDKITE_AGENT_SIGNING_GCP_KMS_KEY` | Signatures sent by `pipeline upload` | [`clicommand/agent_start.go` L774-L778](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L774-L778) |
| `--executor` | `BUILDKITE_EXECUTOR` | `docker` consumes job `image`; `kubernetes` via `--kubernetes-exec` | [`clicommand/agent_start.go` L581-L589](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L581-L589) |
| `--executor-docker-image` | `BUILDKITE_EXECUTOR_DOCKER_IMAGE` | Fallback when job `image` is empty | [`clicommand/agent_start.go` L590-L594](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L590-L594) |
| `--executor-docker-mount-socket` | `BUILDKITE_EXECUTOR_DOCKER_MOUNT_SOCKET` | None on the wire (job container setup) | [`clicommand/agent_start.go` L595-L600](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L595-L600) |
| `--executor-docker-mount` | `BUILDKITE_EXECUTOR_DOCKER_MOUNT` | None on the wire (job container setup) | [`clicommand/agent_start.go` L601-L607](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L601-L607) |
| `--executor-docker-env` | `BUILDKITE_EXECUTOR_DOCKER_ENV` | None on the wire (job container setup) | [`clicommand/agent_start.go` L608-L614](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L608-L614) |
| `--executor-docker-network` | `BUILDKITE_EXECUTOR_DOCKER_NETWORK` | Network from which job-scoped CLI calls originate | [`clicommand/agent_start.go` L615-L619](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L615-L619) |
| `--kubernetes-exec` | `BUILDKITE_KUBERNETES_EXEC` | Selects the `kubernetes` executor; `k8s:` tags; captured-error codes | [`clicommand/agent_start.go` L812-L818](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L812-L818) |
| `--cancel-signal` | `BUILDKITE_CANCEL_SIGNAL` | Signal sent on cancellation; delays finish | [`clicommand/cancel_signal.go` L21-L26](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L21-L26) |
| `--cancel-signal-timeout` | `BUILDKITE_CANCEL_SIGNAL_TIMEOUT` | Delay between cancellation and finish | [`clicommand/cancel_signal.go` L15-L20](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L15-L20) |
| `--cancel-cleanup-timeout` | `BUILDKITE_CANCEL_CLEANUP_TIMEOUT` | Log upload window after a forced stop | [`clicommand/cancel_signal.go` L27-L32](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/cancel_signal.go#L27-L32) |
| `--pre-bootstrap-timeout` | `BUILDKITE_PRE_BOOTSTRAP_TIMEOUT` | Timeout rejection finishes `-1` / `agent_refused` (with the experiment) | [`clicommand/agent_start.go` L433-L438](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L433-L438) |
| `--post-bootstrap-timeout` | `BUILDKITE_POST_BOOTSTRAP_TIMEOUT` | Upper bound on the delay before finish (with the experiment) | [`clicommand/agent_start.go` L439-L444](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L439-L444) |
| `--opentelemetry-tracing` | `BUILDKITE_OPENTELEMETRY_TRACING` | `opentelemetry-tracing` feature; local tracing wins over server policy | [`clicommand/agent_start.go` L741-L745](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L741-L745) |
| `--opentelemetry-metrics` | `BUILDKITE_OPENTELEMETRY_METRICS` | `opentelemetry-metrics` feature | [`clicommand/agent_start.go` L710-L714](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L710-L714) |
| `--job-logs-otlp` | `BUILDKITE_JOB_LOGS_OTLP` | Explicit false overrides server `otel.job_logs` | [`clicommand/agent_start.go` L460-L464](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L460-L464) |
| `--tracing-propagate-traceparent` (no flag declared on `agent start`) | `BUILDKITE_TRACING_PROPAGATE_TRACEPARENT` | Presence counts as an explicit local choice over server `tracing` policy | [`clicommand/agent_start.go` L863-L874](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L863-L874) |

### Executors

`--executor` takes `exec` (default) or `docker`; `--kubernetes-exec` selects `kubernetes` and cannot be combined with an explicit executor ([`clicommand/agent_start_executor.go` L14-L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start_executor.go#L14-L29)).

- **`exec`.** Baseline behaviour.
- **`docker`.** Requires the `docker-executor` experiment ([`clicommand/agent_start.go` L929-L931](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L929-L931)). The job `image` field, when non-empty, chooses the bootstrap container image and takes precedence over `--executor-docker-image`. If neither is set, the job fails ([`EXPERIMENTS.md`](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/EXPERIMENTS.md)). Under this executor only, an agent with a verification key and `--verification-failure-behavior block` refuses a job with a non-empty `image`, because the step signature does not cover the image: finish with `signal_reason: signature_rejected` and a captured error ([`agent/run_job.go` L216-L224](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L216-L224)). Job-scoped CLI calls originate inside the container.
- **`kubernetes`.** The control-plane protocol is unchanged. The agent container registers, dispatches, accepts, starts, streams logs and finishes exactly as with `exec`. The executor coordinates the checkout and command containers over a Unix socket in the pod using Go `net/rpc` ([`kubernetes/doc.go` L1-L59](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/kubernetes/doc.go#L1-L59), [`kubernetes/client.go` L43-L44](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/kubernetes/client.go#L43-L44)). `kubernetes-bootstrap` connects only to that socket ([`clicommand/kubernetes_bootstrap.go` L73-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/kubernetes_bootstrap.go#L73-L91)). The socket protocol is therefore **out of scope**. The differences visible from the agent are listed below; the list covers what was traced, and is not exhaustive:
  - Tags gain `k8s:*` entries from `BUILDKITE_K8S_*` variables.
  - Job-scoped CLI calls come from other containers, using the job token passed through the socket.
  - Container failures are reported as captured errors with codes `buildkite.kubernetes_container_not_connected` or `buildkite.kubernetes_container_lost` ([`agent/run_job.go` L467-L518](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L467-L518)).
  - The `kubernetes` plugin entry is removed from `BUILDKITE_PLUGINS` in the job env ([`agent/job_runner.go` L485-L490](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L485-L490)). This is not wire-visible.
  - On SIGTERM the agent stops without the graceful phase ([`clicommand/agent_start.go` L1500](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/agent_start.go#L1500)), so a running job is cancelled rather than drained.
  - The `stack_error` signal reason is documented as set by the external Kubernetes stack, not by the agent ([`agent/run_job.go` L62-L65](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L62-L65)).

### The `core` library client

`core` is documented as importable but unstable: "the API should NOT yet be considered stable. Use at own risk!" ([`core/doc.go` L1-L4](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/doc.go#L1-L4)). Its client needs only seven operations ([`core/api_client.go` L10-L18](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/api_client.go#L10-L18)):

- register
- connect
- acquire
- start
- log chunk upload
- finish
- disconnect

**Client:** `core.NewController` registers with `ignore_in_dispatches: true` and `features: ["agent-core"]`, then connects ([`core/controller.go` L22-L75](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L22-L75)). It supports only acquire: "Currently, only Acquire Job is supported". Compared with `agent start`, a `core` registrant:

- never heartbeats, pings or streams;
- never polls job state, so it never observes cancellation;
- applies the register response's `access_token`, `endpoint` and `request_headers` as `agent start` does ([L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L68)), but, having no ping or stream, never receives later endpoint or header updates;
- uploads each `WriteLog` call as one chunk, without regard to `chunks_max_size_bytes`, with `sequence` starting at **0** ([`core/job_controller.go` L36-L53](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L36-L53)), whereas `agent start` starts at **1** ([`agent/log_streamer.go` L139-L146](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L139-L146));
- always reports `chunks_failed_count: 0` ([`core/job_controller.go` L62-L64](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/job_controller.go#L62-L64));
- lets the caller choose `ignore_agent_in_dispatches` on finish.

**Server (required):** a server that supports `core` clients MUST accept a first log chunk with `sequence: 0`, and MUST NOT require heartbeats or pings from an agent before allowing it to acquire, start and finish a job.

**Open:** which external stacks import `core` at this baseline and in what configuration. No importer is present under `~/src` (Q-015-08).

## Capability matrix

Legend:

- **R** (required): the agent aborts, or cannot run jobs at all, unless the server implements the group. Failures in this class are fatal or block progress. Register and connect have bounded retries. Heartbeat and ping stop the worker on a non-retryable status ([`agent/agent_worker.go` L485-L495](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L485-L495), [`agent/agent_worker_ping.go` L224-L230](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L224-L230)). A failed start abandons the job ([`agent/run_job.go` L99-L101](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L99-L101)). Disconnect, part of Life, is the exception: it is tolerated ([`core/client.go` L181-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L181-L208)).
- **T** (tolerated): invoked in every job, but the client logs the failure and carries on, so jobs run with degraded behaviour.
  - Job state: a 401 cancels the job, and any other error is logged and retried on the next tick ([`agent/job_runner.go` L1116-L1127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1116-L1127)). Without it, cancellation does not work.
  - Log chunks: after retries a chunk is dropped and counted in `chunks_failed_count` ([`agent/log_streamer.go` L204-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/log_streamer.go#L204-L209)), leaving a partial log.
  - Finish: after retries the failure is only logged ([`agent/run_job.go` L627-L629](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L627-L629)), so the server never learns the result.
  - Meta: see the trigger list below.
- **O** (optional): invoked only when job content, a CLI subcommand, an opt-in environment variable or a server-supplied policy calls for it. When invoked, it must work or the dependent feature fails, as noted.
- **N** (not used).

Columns are operation groups; each is specified by the linked document. Credentials use the vocabulary of [BK-AGENT-002](002-authentication-and-credentials.md). The job runner switches to the job's token when the job payload carries one ([`agent/job_runner.go` L193-L197](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L193-L197)), which is why start, state, finish and chunks use `job-access-token`. `core` is the exception: its `JobController` uses the controller's `agent-access-token` for every call ([`core/controller.go` L68](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L68), [L88-L91](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/controller.go#L88-L91)).

| Column | Operation group | Credential | Spec |
|---|---|---|---|
| Life | register, connect, heartbeat, disconnect (and CLI `agent stop`/`pause`/`resume`) | `registration-token` (register); `agent-access-token` (connect, heartbeat, disconnect); `job-access-token` (CLI stop/pause/resume run from a job) | [003](003-agent-lifecycle.md) |
| Ping | HTTP ping | `agent-access-token` | [004](004-dispatch-polling.md) |
| Strm | `StreamPings` | `agent-access-token` | [005](005-dispatch-streaming.md) |
| Acc | job accept | `agent-access-token` | [006](006-job-acquisition.md) |
| Acq | job acquire | `agent-access-token` | [006](006-job-acquisition.md) |
| Start | job start | `job-access-token` | [007](007-job-execution-lifecycle.md) |
| S/F | job state (cancellation polling) and job finish | `job-access-token` | [007](007-job-execution-lifecycle.md) |
| Chk | log chunks | `job-access-token` | [008](008-job-logs.md) |
| OTLP | control-plane-configured OTLP export (external endpoint) | `external` | [008](008-job-logs.md) |
| Art | artifacts | `job-access-token`; `external` for storage transfers | [009](009-artifacts.md) |
| Pipe | pipeline upload | `job-access-token` | [010](010-pipeline-uploads.md) |
| Meta | meta-data | `job-access-token` | [011](011-build-metadata-annotations-steps.md) |
| Ann | annotations | `job-access-token` | [011](011-build-metadata-annotations-steps.md) |
| Step | steps and build cancel | `job-access-token` | [011](011-build-metadata-annotations-steps.md) |
| Sec | secrets | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) |
| OIDC | OIDC tokens | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) |
| Repo | repository access token | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) |
| Cache | cache registry | `job-access-token`; `external` for blob transfers | [013](013-cache.md) |
| PF | promise failure | `job-access-token` | [007](007-job-execution-lifecycle.md) |
| CE | captured errors | `job-access-token` | [007](007-job-execution-lifecycle.md) |
| JU | job update | `job-access-token` | [007](007-job-execution-lifecycle.md) |

| Configuration | Life | Ping | Strm | Acc | Acq | Start | S/F | Chk | OTLP | Art | Pipe | Meta | Ann | Step | Sec | OIDC | Repo | Cache | PF | CE | JU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Default: `agent start`, `--ping-mode auto`, `exec` | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--ping-mode poll-only` | R | R | N | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--ping-mode stream-only` | R | N | R | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--acquire-job` (with the mode's Ping/Strm) | R | R¹ | O¹ | N | R | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--disconnect-after-job` | R | R | O | R | N | R | T² | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--disconnect-after-idle-timeout` / `--disconnect-after-uptime` | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--spawn N` | R³ | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--no-http2` | R | R | O⁴ | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--endpoint` not `agent-edge.buildkite.com` | R | R | O⁵ | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--executor docker` (+ `docker-executor` experiment) | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--kubernetes-exec` | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O⁶ | O |
| `--no-command-eval`, `--no-plugins`, `--allowed-*`, `--verification-jwks-file` / `--verification-failure-behavior` | R | R | O | R | N | R⁷ | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| Server returns `tracing` / `otel` | R | R | O | R | N | R | T | T | R⁸ | O | O | T | O | O | O | O | O | O | O | O | O |
| `post-bootstrap-hook` / `pre-bootstrap-hook-timeout` experiments | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `--no-feature-reporting` | R | R | O | R | N | R | T | T | O | O | O | T | O | O | O | O | O | O | O | O | O |
| `core.Controller` (`agent-core`) | R⁹ | N | N | N | R | R | T¹⁰ | O | N | N | N | N | N | N | N | N | N | N | N | N | N |

Notes:

1. After an acquire-job run, the worker still runs the dispatch loop of its ping mode until the first non-pause action ([`agent/agent_worker.go` L295-L317](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker.go#L295-L317)).
2. Finish carries `ignore_agent_in_dispatches: true`.
3. N concurrent registrations and N agent sessions.
4. The stream runs over HTTP/1.1. A server must serve gRPC over HTTP/1.1 for the stream to work, and always must for `stream-only` agents. In `auto` mode it may instead answer 404 or `UNIMPLEMENTED`, and the agent polls ([BK-AGENT-005](005-dispatch-streaming.md#http-version)). Production behaviour is open (Q-015-05).
5. Streaming is still attempted, but `streaming-pings` is not advertised.
6. Adds the Kubernetes container error codes.
7. Refusals happen after start and finish with `exit_status: -1` and `signal_reason: agent_refused` or `signature_rejected`.
8. The OTLP destination is the server-supplied external collector, not the control plane. The server is "required" here only to keep its promise: if it hands out an exporter, that exporter must accept OTLP/HTTP.
9. Register, connect and disconnect only; no heartbeat.
10. Finish only; `core` never polls job state.

The triggers for the "T" Meta cells and the "O" cells, in every bootstrap-running configuration, are:

- **Meta (`exists`, then `set`), T.** In the checkout phase, unless `BUILDKITE_SKIP_CHECKOUT` or `BUILDKITE_COMMIT_RESOLVED=true` is set, the bootstrap runs `buildkite-agent meta-data exists buildkite:git:commit` and, if the key is absent, `meta-data set`. Failure is a warning, not a job failure ([`internal/job/checkout_metadata.go` L18-L70](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout_metadata.go#L18-L70), [`internal/job/checkout.go` L98-L100](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/checkout.go#L98-L100)). This happens even when `BUILDKITE_REPO` is empty, because no check for an empty repository precedes it. The warning is optional, with the suppressible id `git-commit-resolution-failed`. `meta-data exists` retries 10 times at a constant 5 s ([`clicommand/meta_data_exists.go` L66-L74](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/meta_data_exists.go#L66-L74)), so a failing server delays every checkout by up to about 45 s before `set` is attempted.
- **Art.** Invoked automatically when the job sets `BUILDKITE_ARTIFACT_PATHS` (step `artifact_paths`) ([`internal/job/artifacts.go` L10-L13](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/artifacts.go#L10-L13)).
- **Sec.** Invoked automatically when the step declares `secrets`, and failure fails the job setup ([`agent/job_runner.go` L625-L633](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L625-L633), [`internal/job/executor.go` L1139-L1143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1139-L1143)).
- **Repo.** Invoked when the job environment sets `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS=true` or `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS=true` ([`internal/job/executor.go` L299-L305](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L299-L305), [L408-L411](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L408-L411)).
- **CE.** Invoked by the agent and bootstrap only when `BUILDKITE_CAPTURE_AGENT_ERRORS=true` is in the job env or the agent's own env ([`agent/job_errors.go` L35-L37](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L35-L37), [L59-L73](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_errors.go#L59-L73)). Delivery is best-effort.
- **Pipe, Ann, Step, OIDC, Cache, PF, JU, and Meta beyond the commit key.** Invoked only by `buildkite-agent` CLI subcommands that the job, its hooks or its plugins run, or through the local Job API for promise failure.

## Minimal compatible server

The minimal set for a plain command job (no plugins, no `artifact_paths`, no `secrets`, no credential opt-ins) on an agent in the default configuration.

### The agent aborts or cannot run jobs without

- **register**, which must return positive `heartbeat_interval` and `ping_interval` ([BK-AGENT-003](003-agent-lifecycle.md))
- **connect** ([BK-AGENT-003](003-agent-lifecycle.md))
- **heartbeat** ([BK-AGENT-003](003-agent-lifecycle.md))
- **HTTP ping** ([BK-AGENT-004](004-dispatch-polling.md)). `StreamPings` may answer `Unimplemented` to stop `auto` agents retrying it (see [`--ping-mode`](#--ping-mode)).
- **job accept** ([BK-AGENT-006](006-job-acquisition.md))
- **job start** ([BK-AGENT-007](007-job-execution-lifecycle.md))

### Needed for correct behaviour, but failure tolerated

- **job state**, polled every `job_status_interval`; without it, cancellation does not work ([`agent/job_runner.go` L1070-L1127](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1070-L1127)) ([BK-AGENT-007](007-job-execution-lifecycle.md))
- **log chunk upload**; failed chunks are dropped and counted ([BK-AGENT-008](008-job-logs.md))
- **job finish**; on failure the job's result is lost and only logged ([BK-AGENT-007](007-job-execution-lifecycle.md))
- **disconnect**: invoked on every exit with four short retries; a failure is logged ([`core/client.go` L181-L208](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L181-L208)) ([BK-AGENT-003](003-agent-lifecycle.md))
- **meta-data exists / set** for `buildkite:git:commit` during checkout ([BK-AGENT-011](011-build-metadata-annotations-steps.md)). A server that omits it gets an optional warning in every job log and up to about 45 s of retries per checkout.

### Invoked only when the job or its CLI subcommands call for it

artifacts, pipeline upload, other meta-data, annotations, steps and build cancel, secrets, OIDC, repository token, cache, promise failure, captured errors, job update, and `agent stop`/`pause`/`resume` ([BK-AGENT-009](009-artifacts.md) to [BK-AGENT-013](013-cache.md), [BK-AGENT-007](007-job-execution-lifecycle.md)).

### Never invoked

`GetTokenIdentity` (`api/token.go`) has no non-test caller at the baseline. The deprecated `GenerateGithubCodeAccessToken` alias has none either.

## Open questions

- **Q-015-01.** Does the server use `features` for anything beyond usage measurement? In particular, does it gate `tracing` and `otel` on `control-plane-otlp-*`, as the `api/tracing.go` comments suggest, and does it treat `ignore_in_dispatches` and `acquire-job` differently?
- **Q-015-02.** How should a server treat an agent that opens `StreamPings` without having advertised `streaming-pings`? This is the normal case for any endpoint host other than `agent-edge.buildkite.com`.
- **Q-015-03.** What did `StreamPingsResponse` field 1 (`endpoint`) carry, and did any released agent decode it? No proto in this repository defines it.
- **Q-015-04.** What exact rule does the server use to gate keepalives: presence of `agent_version`, or a version threshold? How does that rule handle v3.138.3 and pre-release strings such as `4.16-beta.1`?
- **Q-015-05.** Do production endpoints serve gRPC `StreamPings` over HTTP/1.1 to `--no-http2` agents over TLS, and if not, what do they return? If the answer is not `Unimplemented`, `Unauthenticated` or `PermissionDenied`, `auto`-mode agents keep retrying in the background. Client behaviour over HTTP/1.1 is established in [BK-AGENT-005](005-dispatch-streaming.md#http-version); see also Q-005-07.
- **Q-015-06.** `tracing.propagate_traceparent` is decoded but never applied. Is it vestigial, or is client support missing?
- **Q-015-07.** How does the server parse `priority`, a free-form string? `--spawn-with-priority` generates signed integers.
- **Q-015-08.** Which external stacks use `core` at this baseline, and do they send heartbeats, chunks starting at sequence 0, or the `stack_error` signal reason? None is available locally.
- **Q-015-09.** `env-http-proxy` checks only `HTTP_PROXY`/`http_proxy`, but the default endpoint is `https` and therefore governed by `HTTPS_PROXY`. Is the signal meant to say that a proxy is in use for the control plane?
- **Q-015-10.** Must a compatible server also serve v3 agents? If so, the removed `POST jobs/{id}/header_times` and the pre-keepalive stream semantics are in scope, and they need a v3 baseline of their own.
