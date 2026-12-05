# Requirements

Thresh's requirements, numbered for traceability. Specs cite them with the Ginkgo label `req:R<n>` (see `AGENTS.md`), and the numbering never changes: a retired requirement keeps its number and is marked retired.

## Execution model

- **R1** An execution environment is bound to exactly one job attempt. It is destroyed after completion, cancellation or unrecoverable failure, and the control plane, not the agent's exit, drives that teardown.
- **R2** Job and environment lifecycles are separate state machines. A job finishes only on an accepted `finish`, or on a server-decided outcome: timed out, canceled, lost or expired, or, for a trigger step's job, which runs no agent, its child build's creation or end.
- **R3** Environments run the pinned, unmodified `buildkite-agent` v4.15.0 in acquire-job mode, with a per-environment job acquisition token.
- **R4** Scheduling, persistence and the work-request model depend only on the backend-neutral execution contract. No domain package imports a backend.
- **R5** Every backend passes the same contract suite.

## Protocol compatibility

- **R6** Every operation in `docs/specs/coverage-manifest.yaml` has a disposition in `docs/compatibility/matrix.yaml` (`supported`, `excluded`, `external`, `experimental`, `third-party` or `inapplicable`), and a check fails if one is missing.
- **R7** Every `supported` operation has an edge conformance test and at least one end-to-end test with the real pinned agent.
- **R8** Every replayable request in `docs/specs/014-error-handling-and-reliability.md` "What a retry can replay" is idempotent in the way that table requires.
- **R9** At most one agent acquires a job. A repeated acquire by the owner returns the job.
- **R10** Log chunks are deduplicated on (job, `sequence`) and ordered by `offset`. Retrieval returns bytes in offset order and reports gaps.

## Capacity and scheduling

- **R11** An environment counts against capacity from reservation through teardown. Executing jobs are counted separately, and queued jobs count as neither.
- **R12** A global limit is required, and per-queue and per-pipeline limits are optional. A reservation checks every applicable limit in the same atomic write, so concurrent scheduling cannot oversubscribe.
- **R13** Operator limits take precedence. Pipeline configuration can only constrain further.
- **R14** Work over a limit is queued, never rejected.
- **R15** Buildkite step `priority`, job expiry and `concurrency` / `concurrency_group` / `concurrency_method` semantics are preserved, independently of capacity limits.
- **R16** No pipeline starves. Given capacity, a runnable job is scheduled within a bounded number of scheduling rounds.
- **R17** Scheduling is driven by events. An idle deployment runs no compute, and its remaining storage and request costs are documented.
- **R18** Estimated spending covers reservations plus the expected remaining cost of running environments. Reaching the limit stops new provisioning and never terminates running jobs. The documentation says this is an estimate, not a billing guarantee.
- **R19** Provisioning respects backend rate limits and quotas through a limiter and backoff that the execution contract exposes.

## Correctness and recovery

- **R20** Every event handler is idempotent under at-least-once delivery.
- **R21** Abandoned jobs (accepted and never started, started and never finished, or whose environment was lost) are detected by deadlines and resolved through the retry rules as exit −1.
- **R22** Cancelling a build, step or job reaches the agent through `job.state` as `canceling`. The environment is terminated after a grace period.
- **R23** Deadlines use timers, not polling. The reconciler is bounded and armed only while environments exist.

## Security

- **R24** Each credential has the narrowest scope and lifetime the protocol allows: an acquisition token covers one environment and one job, is short-lived and is usable once for registration; an agent token covers one environment; a job token covers one job while it is active; a native API token carries `read`, `submit` or `operate`. A state change revokes the credentials it invalidates.
- **R25** One job's credentials cannot read or affect another job's state, logs, artifacts, meta-data or secrets beyond what `docs/security.md` explicitly permits. Negative tests prove this for every job-scoped operation.
- **R26** Signing keys for acquisition tokens and OIDC are held behind one key port: KMS in AWS, a local key provider in Compose. JWKS is published.
- **R27** Secrets and tokens never appear in logs. Tokens are stored only as hashes.
- **R28** Environments obtain AWS workload identity through STS, with a session policy scoped to their job.

## Native API and agent-first interfaces

- **R29** The protobuf Connect API is the authoritative contract, and the CLI and MCP are generated from it.
- **R30** The native and compatibility interfaces call the same domain layer and enforce the same invariants.
- **R31** Read, submit and operate access are distinct and enforced.
- **R32** List and query operations paginate, filter and bound their output, and the MCP surface stays within a footprint budget.
- **R33** Logs and events stream with resume cursors.

## Local verification

- **R34** The Compose system runs with no AWS credentials or connectivity, using the same handlers and AWS SDK clients against emulators.
- **R35** `docs/local-limitations.md` lists every behaviour that local emulation cannot faithfully validate.
- **R36** Synthetic agents speak the real HTTP protocol through the same edge. Load tests validate accounting, scheduling, backpressure and recovery.
- **R37** Every requirement ID and every supported operation is referenced by at least one test, and a check enforces this.
