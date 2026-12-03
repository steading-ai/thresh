---
id: BK-AGENT-000
title: Buildkite Agent Control-Plane Protocol, Index and Overview
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/client.go
    - clicommand/global.go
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
  - BK-AGENT-015
  - BK-AGENT-016
status: reviewed
---

# BK-AGENT-000: Buildkite Agent Control-Plane Protocol, Index and Overview

These specifications describe the API that the Buildkite agent uses to talk to its control plane, as implemented by the agent at commit `1b991151` (version 4.15.0). They are written for anyone who needs to understand or reproduce the server side of that conversation without re-reading the agent's source. Every client claim is traced to the agent's source or tests at that commit, and each document separates verified client behaviour from what a server is required to do, what is only inferred, and what remains open. The rules for evidence, citations, frontmatter and normative language are in [CONVENTIONS.md](CONVENTIONS.md).

The specifications describe the protocol only. They do not propose a backend design.

## How to read this set

Start with this overview, then read [BK-AGENT-001](001-transport-and-conventions.md) (transport) and [BK-AGENT-002](002-authentication-and-credentials.md) (credentials), which every other document relies on. After that, each document stands on its own and owns a coherent part of the protocol. A concept is defined once, in the document that owns it, and linked from elsewhere.

- To find a single endpoint, use the [operation reference](#operation-reference) below. Each row links to the operation's own section.
- To find what a given agent configuration needs from a server, use the capability matrix in [BK-AGENT-015](015-compatibility-and-capabilities.md).
- To find how a call is retried and what happens when it fails, use the retry matrix in [BK-AGENT-014](014-error-handling-and-reliability.md).
- Unresolved questions from every document, and the results of the final audit, are collected in [BK-AGENT-016](016-open-questions.md).
- [`coverage-manifest.yaml`](coverage-manifest.yaml) maps every operation to its specification, upstream source, call sites, tests and verification status. It is assembled from the per-specification fragments in [`coverage/`](coverage/).

## Specifications

| ID | Document | Scope |
|----|----------|-------|
| BK-AGENT-001 | [Transport and conventions](001-transport-and-conventions.md) | Endpoint, URL construction, headers, encoding, error bodies, timeouts, HTTP/2, TLS |
| BK-AGENT-002 | [Authentication and credentials](002-authentication-and-credentials.md) | Registration, agent and job tokens, credential lifecycle, endpoint and header rotation |
| BK-AGENT-003 | [Agent lifecycle](003-agent-lifecycle.md) | Register, connect, heartbeat, disconnect, stop, pause, resume, run modes, shutdown |
| BK-AGENT-004 | [Dispatch: polling](004-dispatch-polling.md) | The `GET /ping` loop and the action semantics shared with streaming |
| BK-AGENT-005 | [Dispatch: streaming](005-dispatch-streaming.md) | The `StreamPings` RPC, keepalives, fallback and arbitration with polling |
| BK-AGENT-006 | [Job acquisition](006-job-acquisition.md) | Accept after dispatch, direct acquisition, the job payload and signed-step verification |
| BK-AGENT-007 | [Job execution lifecycle](007-job-execution-lifecycle.md) | Start, cancellation polling, finish, exit status and signal reasons, promised failure, captured errors, job update |
| BK-AGENT-008 | [Job logs](008-job-logs.md) | Log chunk upload and optional OTLP telemetry export |
| BK-AGENT-009 | [Artifacts](009-artifacts.md) | Artifact batches, upload instructions, storage transfers, search and download |
| BK-AGENT-010 | [Pipeline uploads](010-pipeline-uploads.md) | Dynamic pipeline upload, signing, and status polling |
| BK-AGENT-011 | [Meta-data, annotations and steps](011-build-metadata-annotations-steps.md) | Build meta-data, annotations, step export, update and cancel, build cancel |
| BK-AGENT-012 | [Secrets, OIDC and repository credentials](012-secrets-oidc-repository-credentials.md) | Job secrets, OIDC tokens, repository access tokens, clone manifests |
| BK-AGENT-013 | [Cache](013-cache.md) | Cache registry API and blob-store transfers |
| BK-AGENT-014 | [Error handling and reliability](014-error-handling-and-reliability.md) | Cross-cutting retry, backoff, timeout, idempotency and partial-failure semantics |
| BK-AGENT-015 | [Compatibility and capabilities](015-compatibility-and-capabilities.md) | Feature advertisement, versioning, modes, experiments, executors, capability matrix |
| BK-AGENT-016 | [Open questions and audit](016-open-questions.md) | Every unresolved question, evidence gaps, and the final audit |

## Protocol overview

### Surfaces

The agent talks to three kinds of endpoint.

- **The REST API.** Almost every operation is an HTTP request to a path under one base URL, `https://agent-edge.buildkite.com/v3` by default ([`api/client.go` L28](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L28), [`clicommand/global.go` L29](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/global.go#L29)). Requests and responses are JSON, apart from log chunks. [BK-AGENT-001](001-transport-and-conventions.md) owns URL construction, headers, encoding and error bodies.
- **The streaming RPC.** `agentedge.v1.AgentEdgeService/StreamPings` is a server-streaming gRPC call on the same host, which pushes dispatch actions to the agent instead of waiting to be polled. It is used in the default `auto` ping mode alongside polling, and in `stream-only` mode on its own. See [BK-AGENT-005](005-dispatch-streaming.md).
- **External endpoints.** Some operations move bytes to or from a URL that the control plane hands out rather than to the control plane itself: artifact and cache storage, OTLP collectors, and the clone-manifest service. These are listed with kind `external-http` in the [operation reference](#operation-reference). The specifications cover what the control plane must supply for them, not the storage services themselves.

The protocol has no explicit version negotiation. The agent reports its version and a list of features in the registration request, and its version in every `User-Agent` header. No client code checks a feature or version before making a call. What the server does with these values is open. See [BK-AGENT-015](015-compatibility-and-capabilities.md) and its question Q-015-01.

### Credentials

Every request to the control plane carries one bearer credential in `Authorization: Token …`. External transfers carry none, or a credential issued outside the Agent API. An agent registers with a **registration token** and receives an **agent access token**, which it uses for its own lifecycle and dispatch calls. When a job's payload carries a job token, the agent hands that token to the job's processes in place of the agent access token. Every subcommand run inside a job (artifact, meta-data, pipeline upload, cache and the rest) authenticates with that **job access token**. When the payload carries no job token, the job access token is the agent access token. The coverage manifest names the credential for each operation using the vocabulary defined in [BK-AGENT-002](002-authentication-and-credentials.md).

### The life of an agent and a job

The diagram shows the default path for one agent worker. Failure paths, alternatives and the exact retry behaviour are in the linked specifications.

```mermaid
sequenceDiagram
    autonumber
    participant A as Agent worker
    participant S as Control plane
    participant J as Job processes
    A->>S: POST /register (registration token)
    S-->>A: agent access token, ping, heartbeat and job-status intervals
    A->>S: POST /connect
    Note over A,S: POST /heartbeat every heartbeat_interval from here until the worker stops
    opt Dispatch
        alt streaming (auto or stream-only)
            A->>S: StreamPings
            S-->>A: job_assigned
        else polling (auto fallback or poll-only)
            loop every ping_interval, while idle
                A->>S: GET /ping
            end
            S-->>A: job id in ping response
        end
    end
    A->>S: PUT /jobs/{id}/accept
    S-->>A: job payload (env, step, job token, chunk size)
    A->>S: PUT /jobs/{id}/start
    par Job runs
        A->>J: run bootstrap with job token
        J->>S: artifacts, meta-data, pipeline upload, cache and other job calls
    and Log streaming
        loop as output arrives
            A->>S: POST /jobs/{id}/chunks
        end
    and Cancellation polling
        loop every job_status_interval
            A->>S: GET /jobs/{id}
        end
    end
    A->>S: PUT /jobs/{id}/finish (exit status, signal reason, failed chunk count)
    Note over A,S: back to dispatch, until stop, idle timeout or disconnect action
    A->>S: POST /disconnect
```

- Registration, connection, heartbeat and disconnection are in [BK-AGENT-003](003-agent-lifecycle.md).
- The two dispatch transports and the hand-off between them are in [BK-AGENT-004](004-dispatch-polling.md) and [BK-AGENT-005](005-dispatch-streaming.md).
- Accept, direct acquisition and the job payload are in [BK-AGENT-006](006-job-acquisition.md).
- Start, cancellation polling and finish are in [BK-AGENT-007](007-job-execution-lifecycle.md), and log chunks are in [BK-AGENT-008](008-job-logs.md).
- The calls a job makes for itself are in [BK-AGENT-009](009-artifacts.md) to [BK-AGENT-013](013-cache.md).

### Required and optional parts

An agent started with `buildkite-agent start` in its default configuration uses registration, connection, heartbeat, dispatch (polling, streaming or both), accept, start, log chunks, cancellation polling, finish and disconnection. Some modes change that set. With `--acquire-job`, direct acquisition replaces dispatch and accept for the named job. The dispatch loop still runs afterwards, to learn whether the agent is paused. `stream-only` never polls. The `core` library package sends no heartbeat, dispatch or cancellation polls.

Failures of these operations are not equally serious, and [BK-AGENT-015](015-compatibility-and-capabilities.md) and [BK-AGENT-014](014-error-handling-and-reliability.md) give the exact conditions.

- **Stops the worker:** a failed registration, a failed connection, or a heartbeat failure that is not retryable. An unrecoverable dispatch error also stops it in `poll-only` and `stream-only` modes. In `auto` mode an unrecoverable ping error ends only the ping loop.
- **Abandons the job:** a failed accept or start. The worker carries on dispatching.
- **Logged, and the agent carries on:** a failed cancellation poll, log chunk upload, finish or disconnection. The exception is a 401 on the cancellation poll, which cancels the job.

Everything a job does for itself is optional at the protocol level, because it is reached only when the job runs the corresponding subcommand. The exception is checkout, which calls the meta-data endpoints by default. The capability matrix and the minimal set of operations for a plain command job are in [BK-AGENT-015](015-compatibility-and-capabilities.md).

## Operation reference

Each operation has a stable dotted identifier, which is also the anchor of its section in the owning specification. The table is built from the coverage fragments in [`coverage/`](coverage/), one row per entry. Paths are relative to the REST base URL unless the kind is `external-http`. `from-instructions` and `from-search-url` mean the method or URL comes from a server response.

| Operation | Kind | Method | Path | Credential | Spec | Status |
|-----------|------|--------|------|------------|------|--------|
| [`token.identity`](002-authentication-and-credentials.md#tokenidentity) | http | GET | `/token` | `registration-token` | [002](002-authentication-and-credentials.md) | verified |
| [`agent.register`](003-agent-lifecycle.md#agentregister) | http | POST | `/register` | `registration-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.connect`](003-agent-lifecycle.md#agentconnect) | http | POST | `/connect` | `agent-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.heartbeat`](003-agent-lifecycle.md#agentheartbeat) | http | POST | `/heartbeat` | `agent-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.disconnect`](003-agent-lifecycle.md#agentdisconnect) | http | POST | `/disconnect` | `agent-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.stop`](003-agent-lifecycle.md#agentstop) | http | POST | `/stop` | `agent-access-token`, `job-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.pause`](003-agent-lifecycle.md#agentpause) | http | POST | `/pause` | `job-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`agent.resume`](003-agent-lifecycle.md#agentresume) | http | POST | `/resume` | `job-access-token` | [003](003-agent-lifecycle.md) | verified |
| [`dispatch.ping`](004-dispatch-polling.md#dispatchping) | http | GET | `/ping` | `agent-access-token` | [004](004-dispatch-polling.md) | verified |
| [`dispatch.stream_pings`](005-dispatch-streaming.md#dispatchstream_pings) | grpc | POST | `/agentedge.v1.AgentEdgeService/StreamPings` | `agent-access-token` | [005](005-dispatch-streaming.md) | verified |
| [`job.accept`](006-job-acquisition.md#jobaccept) | http | PUT | `/jobs/{job_id}/accept` | `agent-access-token` | [006](006-job-acquisition.md) | verified |
| [`job.acquire`](006-job-acquisition.md#jobacquire) | http | PUT | `/jobs/{job_id}/acquire` | `agent-access-token` | [006](006-job-acquisition.md) | verified |
| [`job.start`](007-job-execution-lifecycle.md#jobstart) | http | PUT | `/jobs/{job_id}/start` | `job-access-token`, `agent-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`job.state`](007-job-execution-lifecycle.md#jobstate) | http | GET | `/jobs/{job_id}` | `job-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`job.finish`](007-job-execution-lifecycle.md#jobfinish) | http | PUT | `/jobs/{job_id}/finish` | `job-access-token`, `agent-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`job.promise_failure`](007-job-execution-lifecycle.md#jobpromise_failure) | http | PUT | `/jobs/{job_id}/promise_failure` | `job-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`job.errors.capture`](007-job-execution-lifecycle.md#joberrorscapture) | http | POST | `/jobs/{job_id}/errors` | `job-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`job.update`](007-job-execution-lifecycle.md#jobupdate) | http | PUT | `/jobs/{job_id}` | `job-access-token` | [007](007-job-execution-lifecycle.md) | verified |
| [`logs.chunk.upload`](008-job-logs.md#logschunkupload) | http | POST | `/jobs/{job_id}/chunks` | `job-access-token` | [008](008-job-logs.md) | verified |
| [`telemetry.otlp.logs.export`](008-job-logs.md#telemetryotlplogsexport) | external-http | POST | `{otel.exporter.endpoint}/v1/logs` | `external` | [008](008-job-logs.md) | partial |
| [`telemetry.otlp.traces.export`](008-job-logs.md#telemetryotlptracesexport) | external-http | POST | `{otel.exporter.endpoint}/v1/traces or {tracing.exporter.endpoint}` | `external` | [008](008-job-logs.md) | partial |
| [`artifacts.batch.create`](009-artifacts.md#artifactsbatchcreate) | http | POST | `/jobs/{job_id}/artifacts` | `job-access-token` | [009](009-artifacts.md) | verified |
| [`artifacts.batch.update`](009-artifacts.md#artifactsbatchupdate) | http | PUT | `/jobs/{job_id}/artifacts` | `job-access-token` | [009](009-artifacts.md) | verified |
| [`artifacts.search`](009-artifacts.md#artifactssearch) | http | GET | `/builds/{build_id}/artifacts/search` | `job-access-token` | [009](009-artifacts.md) | verified |
| [`artifacts.storage.upload`](009-artifacts.md#artifactsstorageupload) | external-http | from-instructions | `from-instructions` | `none` | [009](009-artifacts.md) | verified |
| [`artifacts.storage.download`](009-artifacts.md#artifactsstoragedownload) | external-http | GET | `from-search-url` | `none` | [009](009-artifacts.md) | verified |
| [`pipeline.upload`](010-pipeline-uploads.md#pipelineupload) | http | POST | `/jobs/{job_id}/pipelines?async=true` | `job-access-token` | [010](010-pipeline-uploads.md) | verified |
| [`pipeline.upload_status`](010-pipeline-uploads.md#pipelineupload_status) | http | GET | `/jobs/{job_id}/pipelines/{uuid}` | `job-access-token` | [010](010-pipeline-uploads.md) | verified |
| [`metadata.set`](011-build-metadata-annotations-steps.md#metadataset) | http | POST | `/jobs/{job_id}/data/set` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`metadata.set_batch`](011-build-metadata-annotations-steps.md#metadataset_batch) | http | POST | `/jobs/{job_id}/data/set-batch` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`metadata.get`](011-build-metadata-annotations-steps.md#metadataget) | http | POST | `/{jobs\|builds}/{id}/data/get` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`metadata.exists`](011-build-metadata-annotations-steps.md#metadataexists) | http | POST | `/{jobs\|builds}/{id}/data/exists` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`metadata.keys`](011-build-metadata-annotations-steps.md#metadatakeys) | http | POST | `/{jobs\|builds}/{id}/data/keys` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`annotations.create`](011-build-metadata-annotations-steps.md#annotationscreate) | http | POST | `/jobs/{job_id}/annotations` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`annotations.remove`](011-build-metadata-annotations-steps.md#annotationsremove) | http | DELETE | `/jobs/{job_id}/annotations/{context}?scope={scope}` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`step.export`](011-build-metadata-annotations-steps.md#stepexport) | http | POST | `/steps/{step_id_or_key}/export` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`step.update`](011-build-metadata-annotations-steps.md#stepupdate) | http | PUT | `/steps/{step_id_or_key}` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`step.cancel`](011-build-metadata-annotations-steps.md#stepcancel) | http | POST | `/steps/{step_id_or_key}/cancel` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`build.cancel`](011-build-metadata-annotations-steps.md#buildcancel) | http | POST | `/builds/{build_id}/cancel` | `job-access-token` | [011](011-build-metadata-annotations-steps.md) | verified |
| [`secrets.get`](012-secrets-oidc-repository-credentials.md#secretsget) | http | GET | `/jobs/{job_id}/secrets?key={key}` | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) | verified |
| [`oidc.token`](012-secrets-oidc-repository-credentials.md#oidctoken) | http | POST | `/jobs/{job_id}/oidc/tokens` | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) | verified |
| [`repository.access_token`](012-secrets-oidc-repository-credentials.md#repositoryaccess_token) | http | POST | `/jobs/{job_id}/repository_access_token` | `job-access-token` | [012](012-secrets-oidc-repository-credentials.md) | verified |
| [`checkout.clonekit.manifest`](012-secrets-oidc-repository-credentials.md#checkoutclonekitmanifest) | external-http | GET | `https://origin.cursor.com/[git/]{owner}/{repo}.git/clone-kit` | `external` | [012](012-secrets-oidc-repository-credentials.md) | verified |
| [`checkout.clonekit.file`](012-secrets-oidc-repository-credentials.md#checkoutclonekitfile) | external-http | GET | `{manifest files[].url}` | `none` | [012](012-secrets-oidc-repository-credentials.md) | verified |
| [`cache.registry.get`](013-cache.md#cacheregistryget) | http | GET | `/cache_registries/{registry}` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.peek`](013-cache.md#cacheentrypeek) | http | POST | `/cache_registries/{registry}/peek` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.create`](013-cache.md#cacheentrycreate) | http | PUT | `/cache_registries/{registry}/store` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.commit`](013-cache.md#cacheentrycommit) | http | PUT | `/cache_registries/{registry}/commit` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.retrieve`](013-cache.md#cacheentryretrieve) | http | POST | `/cache_registries/{registry}/retrieve` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.expire`](013-cache.md#cacheentryexpire) | http | POST | `/cache_registries/{registry}/expire` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.entry.confirm`](013-cache.md#cacheentryconfirm) | http | POST | `/cache_registries/{registry}/confirm` | `job-access-token` | [013](013-cache.md) | verified |
| [`cache.blob.upload`](013-cache.md#cacheblobupload) | external-http | PUT | `{cache-store-url}/{sha256}` | `external` | [013](013-cache.md) | partial |
| [`cache.blob.download`](013-cache.md#cacheblobdownload) | external-http | GET | `{cache-store-url}/{sha256}` | `external` | [013](013-cache.md) | partial |
| [`cache.blob.stat`](013-cache.md#cacheblobstat) | external-http | HEAD | `{cache-store-url}/{sha256}` | `external` | [013](013-cache.md) | partial |
| [`cache.blob.refresh`](013-cache.md#cacheblobrefresh) | external-http | PUT | `{cache-store-url}/{sha256}` | `external` | [013](013-cache.md) | partial |

## Revalidating against a later upstream revision

Each specification's frontmatter lists every upstream file it cites, and each coverage entry names the client symbol, source range, call sites and tests for its operation. To bring the set forward to a new upstream commit:

1. Diff each specification's `sources` against the new commit. Entries without a prefix are paths in the agent repository: `git diff 1b991151..<new> -- <paths>`. For `<module>@<version>/<path>` entries, compare the module's version in the new commit's `go.mod`, and diff the module between the two versions if it changed. For `docs:<path>` entries, diff `buildkite/docs` from its pin in [CONVENTIONS.md](CONVENTIONS.md). A specification whose sources are unchanged needs no review.
2. For each operation whose source, call sites or tests changed, re-check the operation's section and its fragment in [`coverage/`](coverage/), then update the line anchors. The fragments are the source of record. `coverage-manifest.yaml` is their concatenation in specification order, and the operation table above lists one row per entry, so rebuild both after changing a fragment.
3. List the exported methods of `api.Client` at the new commit and compare them with the manifest's `client.symbol` values to find new or removed operations. [BK-AGENT-016](016-open-questions.md) records how this check came out at the baseline.
4. Update the baseline in [CONVENTIONS.md](CONVENTIONS.md), including the documentation pin if it moved, the `baseline` block of `coverage-manifest.yaml`, and the frontmatter of every specification you re-verified, this index and [BK-AGENT-016](016-open-questions.md) included.
