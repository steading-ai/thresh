# Open protocol questions

[`docs/specs/016-open-questions.md`](../specs/016-open-questions.md) indexes 154 open questions about the agent protocol, almost all about server behaviour the agent's source can't reveal. Thresh doesn't reproduce Buildkite's server: where the client doesn't constrain an answer, Thresh decides its own semantics. This table classifies every question, in the index's order, so each node knows which are its own. The `unit` specs in `internal/compat` fail when an ID is missing, repeated, or out of order, or when a row breaks the rules below.

## Classes

- `decided`: Thresh defines the semantics. The owner is the node that implements and tests them, or the document that already decides them. A node that writes a decision down gives it a heading in [`decisions.md`](decisions.md).
- `experiment`: the answer depends on client behaviour no specification records, so the owner characterizes the pinned agent against a local synthetic server, never Buildkite's hosted services.
- `not-applicable`: the question concerns an operation [`matrix.yaml`](matrix.yaml) excludes, finds inapplicable, or sends to another host, or a mode Thresh never uses, such as streaming or endpoint rotation.
- `safeguard`: an upstream defect Thresh tolerates. The row names the agent versions it affects and when to remove the safeguard.

Owners are node aliases (`t-…`) or repository paths. The decision column is one line; the owner writes the full semantics, with a test.

| id | class | owner | decision or reason |
|---|---|---|---|
| Q-001-01 | decided | t-edge-skeleton | The owner confirms that the edge gates nothing on `User-Agent`, since Thresh runs only the agent it pins. |
| Q-001-02 | decided | t-edge-skeleton | The edge ignores `Buildkite-Timeout-Milliseconds`; its own Lambda timeout bounds each request. |
| Q-001-03 | decided | t-edge-lifecycle | Thresh never issues `request_headers`. |
| Q-001-04 | decided | t-edge-skeleton | The owner fixes the error body; the proposal is a JSON object with `message` on every error status. |
| Q-001-05 | decided | t-edge-skeleton | The owner confirms the edge never answers with a `3xx`. |
| Q-001-06 | decided | t-edge-lifecycle | Thresh never sends `endpoint` in a register or ping response, so the agent stays on its configured `/v3` endpoint. |
| Q-001-07 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`); agents run with `--ping-mode poll-only`. |
| Q-002-01 | decided | t-edge-lifecycle | `token.identity` answers for the agent access token and the job token, and `401` for anything else. |
| Q-002-02 | decided | t-edge-lifecycle | A successful register always carries a non-empty `access_token`. |
| Q-002-03 | decided | `docs/security.md` | The agent access token lives from registration until the environment is `terminated` or `failed`. |
| Q-002-04 | decided | `docs/security.md` | The job token lives from acquire until the job's outcome, with the `finish` exception. |
| Q-002-05 | decided | `docs/security.md` | The job token reaches only its own job's operations, as the Isolation section lists. |
| Q-002-06 | decided | `docs/security.md` | Thresh issues a job token on every acquire. |
| Q-002-07 | decided | t-edge-job-run | Thresh never sends `Job.endpoint`. |
| Q-002-08 | decided | t-edge-lifecycle | Register requires no `Buildkite-*` headers and ignores them. |
| Q-002-09 | not-applicable | t-edge-lifecycle | Endpoint rotation: Thresh never sends a ping `endpoint`. |
| Q-002-10 | not-applicable | t-edge-skeleton | Concerns `StreamPings`, which is excluded. |
| Q-003-01 | decided | t-edge-lifecycle | The owner confirms that `name` is stored as sent, with nothing substituted. |
| Q-003-02 | decided | t-job-misc | `agent.stop` records a graceful stop of the environment's agent (`docs/compatibility/matrix.yaml`). |
| Q-003-03 | decided | t-edge-lifecycle | `connect` marks the registered agent connected and is idempotent. |
| Q-003-04 | decided | t-recovery | A registration that never acquires is ended by the acquire-window deadline, which drains its environment (ADR 0002). |
| Q-003-05 | not-applicable | t-job-misc | `agent.pause` is `inapplicable`; Thresh never answers a ping with `pause`. |
| Q-003-06 | decided | t-edge-lifecycle | The edge echoes `meta_data` as sent; the queue comes from the environment, not from tags. |
| Q-003-07 | decided | t-edge-lifecycle | A repeated `disconnect`, `stop`, `pause` or `resume` answers `2xx` and changes nothing. |
| Q-003-08 | decided | t-recovery | An agent is lost when its environment's heartbeat-loss deadline fires (ADR 0002). |
| Q-003-09 | decided | t-edge-lifecycle | The owner confirms that Thresh never populates `warnings`. |
| Q-003-10 | not-applicable | t-edge-lifecycle | Endpoint rotation: Thresh never sends a ping `endpoint`. |
| Q-004-01 | decided | t-edge-lifecycle | A ping answers `disconnect` once the environment is `draining`, and no action (`""`) otherwise. |
| Q-004-02 | decided | t-edge-lifecycle | `disconnect` is only ever sent in a `2xx`. |
| Q-004-03 | not-applicable | t-edge-lifecycle | Thresh dispatches no job through ping; the agent acquires its one job. |
| Q-004-04 | not-applicable | t-edge-lifecycle | Endpoint rotation: Thresh never sends a ping `endpoint`. |
| Q-004-05 | decided | t-recovery | Liveness comes from heartbeats, never from ping recency. |
| Q-004-06 | decided | `docs/adr/0002-execution-model.md` | Tolerated: Thresh tears environments down itself, so an agent that exits early after a failed ping changes nothing. |
| Q-004-07 | not-applicable | t-edge-lifecycle | Agents run with `--ping-mode poll-only`, never `auto`. |
| Q-005-01 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-02 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-03 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-04 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-05 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-06 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-07 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-08 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-09 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-10 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-005-11 | not-applicable | t-edge-skeleton | Streaming is excluded, and so is `job.accept`. |
| Q-005-12 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-006-01 | decided | t-edge-job-run | The edge ignores `X-Buildkite-Lock-Acquire-Job`; acquire answers as ADR 0002 "Acquire semantics" says either way. |
| Q-006-02 | decided | t-edge-job-run | The owner confirms that `X-Buildkite-Backoff-Sequence` is informational and `Retry-After` doesn't depend on it. |
| Q-006-03 | not-applicable | t-edge-job-run | `job.accept` is excluded. |
| Q-006-04 | decided | t-edge-job-run | A repeated acquire by the owning environment returns the job (ADR 0002, `docs/specs/014-error-handling-and-reliability.md` "What a retry can replay"); accept is excluded. |
| Q-006-05 | decided | t-recovery | A job acquired but never started becomes `lost` when its agent exits or the heartbeat-loss deadline fires (ADR 0002 "The lost rule"). |
| Q-006-06 | safeguard | `docs/adr/0002-execution-model.md` | Agent v4.15.0 exits 0, not 28, for a job still locked; Thresh never relies on exit 28. Remove when the pinned agent returns `ErrJobLocked` from `AgentWorker.Start`. |
| Q-006-07 | decided | t-edge-job-run | The payload never carries `endpoint`; `state` is the job's state when acquired. |
| Q-006-08 | safeguard | t-pipeline-upload | Agent v4.15.0 can't verify a signed step with a non-empty `checkout`; Thresh tolerates it by storing `checkout` as uploaded, so such a step fails verification on the agent. Remove when the pinned agent compares `checkout` when verifying. |
| Q-006-09 | not-applicable | t-edge-job-run | Concerns `job.accept`, which is excluded. |
| Q-006-10 | decided | t-edge-job-run | The owner fixes the acquire payload's `env`; the proposal is the build, the step and its targeting, with nothing merged from the agent's registration. |
| Q-006-11 | decided | `docs/adr/0005-capacity-and-scheduling.md` | The payload's `priority` is the step's integer priority, as a JSON number ("Payload priority"). |
| Q-006-12 | decided | `docs/adr/0002-execution-model.md` | `423` for a job not yet provisioned for the environment, `422` for one canceled, terminal or owned elsewhere ("Acquire semantics"). |
| Q-006-13 | not-applicable | t-edge-job-run | Concerns `job.accept`, which is excluded; each environment acquires one job once. |
| Q-007-01 | decided | t-recovery | `start` for a canceled job answers `422`; a job acquired but never started becomes `lost` (ADR 0002 "The lost rule"). |
| Q-007-02 | decided | t-recovery | A job started and never finished becomes `lost` when its agent exits or the heartbeat-loss deadline fires (ADR 0002 "The lost rule"). |
| Q-007-03 | decided | t-edge-job-run | `job.state` returns Thresh's job states as ADR 0002 "Job states" maps them to the agent's names, and only `state`. |
| Q-007-04 | decided | t-edge-job-run | An identical `finish` replay answers `200`, a different one `422` (`docs/security.md` "Job token"). |
| Q-007-05 | not-applicable | t-edge-job-run | `stack_error` comes from `core`-based stacks; Thresh runs only `buildkite-agent start`. |
| Q-007-06 | decided | t-job-misc | Captured errors are stored keyed by `idempotency_key`, so a repeat is a no-op. |
| Q-007-07 | decided | t-job-misc | `job.update` accepts `timeout` only; the owner states its grammar and statuses. |
| Q-007-08 | not-applicable | t-edge-job-run | Thresh dispatches nothing to a standing agent; each environment runs one job, so the `finish` field changes nothing. |
| Q-007-09 | decided | t-edge-job-run | Thresh stores the client's `started_at` and `finished_at` for display, and uses its own receive times for deadlines. |
| Q-007-10 | decided | t-job-misc | The owner fixes `promise_failure`'s statuses; the feature is always on. |
| Q-007-11 | experiment | t-edge-job-run | Run a command exiting 125 under the pinned agent against a local synthetic server, and record the `finish` it sends. |
| Q-008-01 | decided | t-logs-ingest | A chunk is kept once per `sequence` and ordered by `offset`; nothing assumes `sequence` starts at 1 (ADR 0008). |
| Q-008-02 | decided | t-logs-ingest | A repeated `sequence` answers `2xx` and the first copy wins (ADR 0008). |
| Q-008-03 | decided | t-logs-ingest | The owner decides how `log_max_size_bytes` is enforced. |
| Q-008-04 | decided | t-logs-ingest | The owner confirms whether a chunk is ever answered with `429`; the proposal is never. |
| Q-008-05 | decided | t-logs-ingest | The owner fixes the job states that accept chunks. |
| Q-008-06 | decided | t-edge-job-run | The owner confirms that Thresh never sets `tracing.propagate_traceparent`, which v4.15.0 decodes and never applies. |
| Q-008-07 | decided | t-edge-lifecycle | The OTLP collector is the operator's; Thresh issues no expiring exporter credentials. |
| Q-008-08 | decided | t-edge-lifecycle | Whenever Thresh sends an OTLP endpoint it also sends `protocol`. |
| Q-008-09 | decided | `docs/adr/0008-log-storage.md` | `chunks_max_size_bytes` is 1 MiB, inside the HTTP API and Lambda payload limits. |
| Q-009-01 | decided | t-artifacts | The owner defines artifact states and expiry. |
| Q-009-02 | decided | t-artifacts | The owner defines `query` matching. |
| Q-009-03 | decided | t-artifacts | The owner defines ambiguity and "most recent". |
| Q-009-04 | decided | t-artifacts | A repeated batch `id` returns the original `artifact_ids` and instructions (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay"). |
| Q-009-05 | decided | t-artifacts | The owner sets the single and multipart thresholds. |
| Q-009-06 | decided | t-artifacts | Search returns presigned S3 URLs. |
| Q-009-07 | decided | t-artifacts | The owner defines expiry of records never finished and the abort of their multipart uploads. |
| Q-009-08 | decided | t-artifacts | The owner fixes create's failure statuses. |
| Q-009-09 | decided | t-artifacts | Custom destinations and their URLs are stored as given, without rewriting. |
| Q-010-01 | decided | t-pipeline-upload | A repeated `uuid` answers `202` with the same `Location` (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay"). |
| Q-010-02 | decided | t-pipeline-upload | `rejected` is a validation failure, `failed` an internal one. |
| Q-010-03 | decided | t-pipeline-upload | The status route never answers `404` for an accepted change. |
| Q-010-04 | decided | t-pipeline-upload | The upload route never answers a `2xx` other than `202`. |
| Q-010-05 | decided | t-pipeline-upload | The owner fixes where uploaded steps are inserted. |
| Q-010-06 | decided | t-pipeline-upload | The owner splits validation between `422` and `rejected`. |
| Q-010-07 | decided | t-pipeline-upload | Signatures are stored for the agent to verify; upload doesn't check them. |
| Q-010-08 | decided | t-pipeline-upload | An upload from a job with an outcome answers `401` (`docs/security.md` "Job token"). |
| Q-010-09 | decided | t-pipeline-upload | The owner fixes the order of overlapping uploads from one job. |
| Q-010-10 | decided | t-pipeline-upload | The owner confirms the edge never redirects an upload. |
| Q-010-11 | decided | t-pipeline-upload | The owner decides whether `message` carries anything for non-failed states. |
| Q-011-01 | decided | t-metadata | The owner fixes key format, size limits and their status. |
| Q-011-02 | decided | t-metadata | The owner fixes the batch limit, duplicate keys and the failure status. |
| Q-011-03 | decided | t-metadata | The owner fixes the statuses for an unknown or inaccessible job or build. |
| Q-011-04 | decided | `docs/security.md` | A job token reaches only its own job's operations ("Isolation"). |
| Q-011-05 | decided | t-metadata | The owner states where `BUILDKITE_METADATA_BUILD_ID` comes from. |
| Q-011-06 | decided | t-annotations | The owner fixes the default context for create and remove. |
| Q-011-07 | decided | t-annotations | The owner decides how create retries are deduplicated. |
| Q-011-08 | decided | t-annotations | The owner fixes remove's answer when nothing matches. |
| Q-011-09 | decided | t-steps-api | The owner fixes how a step is resolved without a build ID. |
| Q-011-10 | decided | t-steps-api | The owner fixes `step.export`'s attributes, formats and statuses. |
| Q-011-11 | decided | t-steps-api | The owner fixes `step.update`'s attributes and value formats. |
| Q-011-12 | decided | t-steps-api | The owner fixes how long `idempotency_uuid` is remembered and what a replay returns. |
| Q-011-13 | decided | t-steps-api | The owner fixes cancel's answer for a finished or canceled step or build. |
| Q-011-14 | decided | t-edge-job-run | The payload builder states where `BUILDKITE_COMMIT_RESOLVED` comes from. |
| Q-012-01 | decided | t-secrets | The owner fixes how secret keys are matched. |
| Q-012-02 | decided | t-secrets | The owner fixes the answer for an unavailable secret. |
| Q-012-03 | decided | t-secrets | The owner fixes `uuid` and the echoed `key`. |
| Q-012-04 | decided | t-oidc | The keys and discovery documents follow `docs/security.md` "Keys"; the owner fixes the claims, audience and lifetime. |
| Q-012-05 | decided | t-oidc | The owner fixes the statuses for invalid token requests. |
| Q-012-06 | decided | t-secrets | A request that reaches Thresh is refused; t-secrets fixes the refusal's status and message (`matrix.yaml` `repository.access_token`). |
| Q-012-07 | not-applicable | t-secrets | `repository.access_token` is `third-party`. |
| Q-012-08 | decided | t-secrets | Thresh never sets either variable, so the bootstrap never calls `repository.access_token`. |
| Q-012-09 | not-applicable | t-secrets | The clonekit operations are `third-party` and go to another host. |
| Q-012-10 | not-applicable | t-question-triage | closed upstream |
| Q-012-11 | decided | `docs/security.md` | A job may read a key of its own pipeline or of its queue's cluster, a pipeline key shadowing a cluster key (`docs/security.md` "Secrets"). |
| Q-013-01 | experiment | t-cache | Run the pinned agent's cache save and restore against a local synthetic server, and record how it uses the instruction strings and `multipart`. |
| Q-013-02 | decided | t-cache | The owner fixes when commit requires `e_tags`. |
| Q-013-03 | decided | t-cache | The owner fixes how `~` resolves and the missing-registry answers. |
| Q-013-04 | decided | t-cache | The owner decides what `platform` does. |
| Q-013-05 | decided | t-cache | Every entry's scope derives from the job's pipeline (`docs/security.md` "Isolation"); the owner decides narrower scopes and policy rules. |
| Q-013-06 | decided | t-cache | The owner fixes the search order and budget within the pipeline scope `docs/security.md` sets. |
| Q-013-07 | decided | t-cache | The owner decides whether retrieve touches retention. |
| Q-013-08 | decided | t-cache | The owner decides whether peek honours `mandatory`. |
| Q-013-09 | decided | t-cache | The owner decides whether the job environment carries the cache variables. |
| Q-013-10 | decided | t-cache | The owner fixes whether a repeated commit is idempotent. |
| Q-013-11 | decided | t-cache | The owner fixes how expire and confirm compare the echoed `cache_key`. |
| Q-014-01 | safeguard | `docs/adr/0002-execution-model.md` | Agent v4.15.0 can't exit 28 from `--acquire-job`; Thresh never relies on exit 28. Remove when the pinned agent returns `ErrJobLocked` from `AgentWorker.Start`. |
| Q-014-02 | decided | t-logs-ingest | Replayed chunks are deduplicated by `sequence`; t-annotations and t-edge-job-run decide `annotate` and `start` replays. |
| Q-014-03 | decided | t-logs-ingest | The owner confirms whether a chunk is ever answered with `429`; the proposal is never. |
| Q-014-04 | decided | t-edge-skeleton | The edge ignores `Buildkite-Timeout-Milliseconds`. |
| Q-014-05 | decided | `docs/security.md` | A register replay before acquire returns the same agent with a new access token ("Acquisition token"). |
| Q-014-06 | decided | t-job-misc | Captured errors are stored keyed by `idempotency_key`. |
| Q-014-07 | decided | t-edge-lifecycle | A non-`2xx` ping carries only `message`, never `action`. |
| Q-014-08 | decided | t-recovery | A job whose `start` or `finish` failed becomes `lost` by ADR 0002 "The lost rule". |
| Q-014-09 | decided | t-edge-job-run | A repeated acquire by the owning environment returns the job (ADR 0002). |
| Q-015-01 | decided | t-edge-lifecycle | The owner confirms that Thresh records `features` and acts on none. |
| Q-015-02 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-015-03 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-015-04 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-015-05 | not-applicable | t-edge-skeleton | Streaming is excluded (`dispatch.stream_pings`). |
| Q-015-06 | decided | t-edge-job-run | The owner confirms that Thresh never sets `tracing.propagate_traceparent`. |
| Q-015-07 | decided | `docs/adr/0005-capacity-and-scheduling.md` | The registration `priority` matters only to dispatch, which Thresh doesn't do; it is ignored ("Payload priority"). |
| Q-015-08 | not-applicable | t-edge-job-run | External stacks built on `core`; Thresh runs only `buildkite-agent start`. |
| Q-015-09 | decided | t-edge-lifecycle | `features` are informational, so the proxy signal changes nothing. |
| Q-015-10 | decided | t-agent-image | Thresh serves only the agent version it pins. |
