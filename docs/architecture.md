# Architecture

Thresh is an independent, serverless CI control plane on AWS that the unmodified Buildkite agent talks to. Every runnable job gets its own disposable execution environment, which runs the pinned agent for exactly that job and is then destroyed. This page is the map: each decision in one paragraph, with the specification it rests on. The ADRs indexed in `docs/adr/README.md` are planned to carry the rationale and the rejected alternatives; a decision below names the ADR that will record it, and `docs/requirements.md` holds the numbered requirements (R1–R37) that tests trace to.

The agent's wire protocol is specified in `docs/specs/` at agent v4.15.0 (commit `1b991151`). Its index is `docs/specs/README.md`, its 55 operations are listed in `docs/specs/coverage-manifest.yaml`, and its open questions are in `docs/specs/016-open-questions.md`.

## Decisions

### 1. Execution model

A runnable job causes exactly one execution environment to be provisioned for it. The environment runs the pinned, unmodified `buildkite-agent` v4.15.0 with `start --acquire-job <job-id> --ping-mode poll-only`, using a per-environment job acquisition token as its registration token (`docs/specs/006-job-acquisition.md`, `docs/specs/003-agent-lifecycle.md`). It is destroyed when the job completes, is cancelled or fails unrecoverably. The control plane drives teardown from the job's server-side outcome, never from the agent exiting. Job and environment lifecycles are separate state machines (R1, R2). `job.accept` and `StreamPings` are excluded, because nothing is dispatched (`docs/specs/004-dispatch-polling.md`, `docs/specs/005-dispatch-streaming.md`). `agent.pause` and `agent.resume` are inapplicable, because in acquire-job mode pause affects only the dispatch loop that runs after the job. [ADR 0002](adr/0002-execution-model.md) records the design, and [state-machines.md](state-machines.md) shows the build, job and environment transition tables that implement it.

### 2. Backend-neutral execution contract

`internal/exec` defines `Backend` — `Provision`, idempotent by environment ID, and `Terminate`, idempotent — and the environment lifecycle events. The backends are `local` (containers through the Docker or Podman API), `synthetic` (load-test agents that speak the real HTTP protocol) and `ec2`, which launches one Spot instance per environment through an instant EC2 fleet, with no On-Demand fallback ([ADR 0002](adr/0002-execution-model.md), "EC2 Fleet backend"). No domain package imports a backend (R4, R5).

### 3. Persistence

DynamoDB is the system of record. This is a Thresh-only deviation from the Steading wiki's PostgreSQL commitment, approved explicitly by Ivy, because Thresh exists to use AWS serverless and cost-effective managed services. Every state change is a conditional write, and a capacity reservation is one `TransactWriteItems` (R12). [ADR 0001](adr/0001-dynamodb-system-of-record.md) records the decision, and [`docs/data-model.md`](data-model.md) the table design.

### 4. Events

DynamoDB Streams drive a reactor through Lambda event-source mappings, with at-least-once delivery and handlers made idempotent by (entity, version) (R20). Scheduling passes are serialized per queue through an SQS FIFO queue whose message group is the queue ID. That serialization exists for fairness only: correctness comes from the conditional writes. [ADR 0003](adr/0003-events-and-deadlines.md) records the design.

### 5. Deadlines

A `Timers` port uses EventBridge Scheduler one-time schedules for deadlines more than 15 minutes away or ones that must be cancellable, and SQS `DelaySeconds` with an epoch check for shorter ones. Deadlines are attributes on the items they guard, armed by the reactor from stream records. A bounded reconciler, the backstop for missed events and timers, runs on an EventBridge Scheduler rate schedule that exists only while builds or environments are active (R17, R23). DynamoDB TTL is used only for garbage collection, never for deadlines. [ADR 0003](adr/0003-events-and-deadlines.md) records the design.

### 6. Ingress

One Regional custom domain (TLS 1.2) carries two APIs, the HTTP API at the domain root and the REST API under `/stream`:

- an API Gateway HTTP API for the agent edge `/v3/*` (`docs/specs/001-transport-and-conventions.md`) and the unary Connect routes;
- an API Gateway REST API in STREAM response-transfer mode for the streaming Connect routes.

Both invoke Go Lambda functions built on `provided.al2023`. Authentication happens in the application, identically behind both (`docs/specs/002-authentication-and-credentials.md`). [ADR 0006](adr/0006-ingress-and-native-api.md) records the design. [ADR 0004](adr/0004-credentials-and-isolation.md) and [`docs/security.md`](security.md) fix the credentials, what a job may reach, the keys, the secrets and workload identity.

### 7. Native API

Protobuf Connect services in `proto/thresh/v1` are the authoritative contract (R29). The `thresh` CLI and MCP server are generated by Workshop's `protoc-gen-surface`. Access is split into three token scopes, `read`, `submit` and `operate` (R31). There is no RBAC. [ADR 0006](adr/0006-ingress-and-native-api.md) records the design.

### 8. Logs

Log chunks are deduplicated on (job, `sequence`) and ordered by `offset` (R10, `docs/specs/008-job-logs.md`). A chunk is a DynamoDB item, which holds the gzip body when it is at most 7 KiB and otherwise points to an S3 object. Once the job ends, a compactor writes the whole log to one S3 object with an offset table, and TTL later removes the items. [ADR 0008](adr/0008-log-storage.md) records the design, its cost model and the defaults for `chunks_max_size_bytes` and `chunks_interval_seconds`.

### 9. Tenancy

The deployment is the tenant. The organization slug and ID are fixed configuration. Pipelines, clusters and queues are domain entities.

### 10. Local system

Docker Compose runs the same handlers and AWS SDK clients against DynamoDB Local or ExtendDB, ElasticMQ, an S3-compatible store, Moto (STS) and a local git server. Thresh-owned shims model the Streams and SQS event-source mappings, EventBridge Scheduler and the API Gateway front. No AWS credentials or connectivity are used (R34). LocalStack is not used, because it requires an auth token. [ADR 0007](adr/0007-local-emulation.md) records the design, and `docs/local-limitations.md` what local emulation cannot validate (R35).

### 11. Workshop

Shared capabilities come from `github.com/steading-ai/workshop`, a local-only repository at `~/src/github.com/steading-ai/workshop`. Thresh consumes it at tagged versions through a file-system `GOPROXY` with `GONOSUMDB=github.com/steading-ai/*`, never through `replace` or `go.work`. A gap found in Workshop is fixed in Workshop and released, never copied into Thresh.

### 12. Packaging and deployment

Each function deploys as a .zip archive holding one statically linked `bootstrap` for `provided.al2023` on arm64, built reproducibly, and the Compose stack's binaries are to be built with the same flags. OpenTofu deploys them from the module in `contrib/terraform`, whose resource settings are generated from `internal/infra/defs` and checked for freshness, and which is validated and linted offline. Each function has its own least-privilege role, and EC2 Image Builder builds the EC2 backend's image. [ADR 0009](adr/0009-packaging-and-deployment.md) records the design.

## Components

```mermaid
flowchart LR
  agent["buildkite-agent<br/>(environment)"]
  user["thresh CLI / MCP"]
  subgraph ingress["Regional custom domain"]
    http["HTTP API<br/>/v3 + unary Connect"]
    rest["REST API STREAM<br/>streaming Connect"]
  end
  edge["edge Lambda<br/>internal/edge"]
  api["API Lambda<br/>internal/api"]
  domain["domain<br/>internal/domain"]
  store["store<br/>internal/store"]
  adapters["adapters<br/>internal/adapters"]
  ddb[("DynamoDB")]
  streams["DynamoDB Streams"]
  reactor["reactor<br/>internal/reactor"]
  fifo["scheduler FIFO<br/>(SQS, group = queue)"]
  sched["scheduler<br/>internal/scheduler"]
  prov["provisioner"]
  backend["backend<br/>internal/exec"]
  env["execution environment"]
  timers["timers<br/>Scheduler + SQS delay"]
  s3[("S3<br/>logs, artifacts, cache")]

  agent --> http --> edge --> domain
  user --> http --> api --> domain
  user --> rest --> api
  domain -- ports --> store --> ddb --> streams --> reactor
  reactor --> fifo --> sched -- reservation --> domain
  sched -. reservation event .-> prov
  prov --> backend --> env
  env --> agent
  reactor --> timers --> reactor
  domain -- ports --> adapters --> s3
  agent -. presigned .-> s3
```

## Layering

The domain declares the ports it needs as interfaces, such as `job.Store` or `step.Store`, and imports neither the store nor the AWS SDK. `internal/store` is the only DynamoDB caller, and `internal/adapters` holds the clients of the other AWS services. Each command in `cmd/` wires the store and the adapters into the domain's ports. depguard enforces this (`docs/development.md` "Adding a package"): its `store-only-from-cmd` rule refuses `internal/store` outside `cmd/`, the store itself and the store-backed integration specs, and `mise run lint:probe` shows it fires.

## Life of a job

```mermaid
sequenceDiagram
  participant U as thresh CLI
  participant D as domain, through the store
  participant R as reactor
  participant S as scheduler
  participant P as provisioner
  participant E as environment
  participant A as buildkite-agent
  U->>D: submit build
  D-->>R: stream: job runnable
  R->>S: scheduling pass (queue FIFO)
  S->>D: reserve capacity (one transaction)
  D-->>R: stream: environment reserved
  R->>P: provision
  P->>E: Provision(EnvSpec: env ID, credential reference)
  E->>A: start --acquire-job --ping-mode poll-only
  A->>D: register (acquisition token)
  A->>D: job.acquire, start
  loop while running
    A->>D: log chunks, heartbeat, job.state
  end
  A->>D: finish
  D-->>R: stream: job finished
  R->>P: terminate
  P->>E: Terminate(env ID)
  D-->>R: stream: environment terminated
  R->>D: release capacity
```
