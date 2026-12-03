Study the Buildkite agent source code from <https://github.com/buildkite/agent> and produce a comprehensive, implementation-independent specification of the control plane API that the agent interacts with, following the latest published source code.

The objective is to establish trustworthy reference material for implementing a compatible backend without repeatedly having to investigate the agent's internals.

## Scope

Investigate the complete agent-facing API surface, including:

- Agent registration, authentication, connection, and disconnection.
- Job discovery, reservation, acquisition, and acceptance.
- Job execution lifecycle and state transitions.
- Heartbeats, cancellation, and termination.
- Log ingestion, ordering, compression, and acknowledgement.
- Artifact publication and retrieval.
- Dynamic pipeline uploads.
- Build and job metadata.
- Secrets, OIDC, and workload identity.
- HTTP polling and streaming dispatch protocols.
- Error handling, retries, timeouts, and backoff.
- Protocol versioning and capability negotiation.

Distinguish unconditional protocol requirements from optional capabilities and requirements specific to particular agent configurations or execution modes.

## Specification requirements

For each endpoint or RPC, document:

- HTTP method, path, or RPC identifier.
- Authentication and authorization requirements.
- Request headers, parameters, and body schemas.
- Response schemas and expected status codes.
- Preconditions and postconditions.
- Required server-side semantics.
- State transitions and side effects.
- Ordering and concurrency requirements.
- Retry, deduplication, and idempotency behavior.
- Error conditions and corresponding agent behavior.
- Configuration flags or feature gates affecting its use.
- References to the relevant source files, symbols, and tests.

Document complete interaction sequences and state machines in addition to individual endpoints. An endpoint inventory alone is insufficient to describe a compatible implementation.

Pay particular attention to behavior that is implicit in the agent's implementation rather than explicitly documented.

## Specification conventions and evidence

Treat the checked-out agent source code and its tests as primary evidence. Use upstream documentation as supplementary evidence.

Each specification must include consistent YAML frontmatter identifying:

- Specification identifier and title.
- Upstream repository, exact commit SHA, and agent version.
- Relevant upstream source files.
- Related specifications.
- Verification status.

Example:

```yaml
id: BK-AGENT-004
title: Direct Job Acquisition
upstream:
  repository: https://github.com/buildkite/agent
  commit: <full-commit-sha>
  version: <agent-version>
  sources:
    - <source-path>
    - <test-path>
related:
  - BK-AGENT-001
  - BK-AGENT-003
status: reviewed
```

Cite sources using inline Markdown links to commit-pinned upstream source files, including line ranges where appropriate. Cite relevant tests when they establish or clarify protocol behavior. Place citations near the claims they substantiate.

Use RFC 2119 terminology (MUST, MUST NOT, SHOULD, SHOULD NOT, MAY) for normative requirements. Reserve normative language for requirements supported by evidence.

Explicitly distinguish:

- Verified client behavior.
- Server-side requirements established by available evidence.
- Inferred server-side semantics.
- Unresolved questions.

Do not present inferred behavior as an established protocol guarantee. Do not invent server-side requirements where multiple implementations could satisfy the observed client behavior.

Use Mermaid diagrams for state machines, interaction sequences, and workflows. Include failure paths and alternative transitions where relevant.

Document wire-format contracts separately from interaction semantics. Pay particular attention to optional fields, omitted values, defaults, ordering, concurrency, retries, duplicate requests, partial failures, and backward compatibility.

Keep specifications independently consumable and focused on coherent protocol capabilities. Use stable specification identifiers and cross-references rather than duplicating definitions. Optimize the document structure for selective retrieval by both humans and agents.

Maintain a machine-readable coverage manifest mapping every discovered endpoint and RPC to its corresponding specification, upstream source locations, known call sites, and verification status.

The specifications and coverage manifest should support incremental revalidation against future upstream revisions without requiring the entire protocol investigation to be repeated.

Conclude by auditing the specifications against the API client, generated protocol definitions, call sites, configuration flags, and relevant tests. Record omissions and unresolved discrepancies explicitly.

## Deliverables

Produce a well-organized set of Markdown specifications under `docs/specs/` in this repository.

Include:

- A specification index and protocol overview.
- API endpoint and RPC reference.
- Authentication and credential lifecycle.
- Agent lifecycle and state machine.
- Job lifecycle and state machine.
- Work dispatch and direct job acquisition.
- Logs and artifacts.
- Pipeline uploads and metadata.
- Error handling and reliability semantics.
- Compatibility and capability matrix.
- Unresolved questions and evidence gaps.

Organize the material according to the protocol's natural boundaries rather than adhering rigidly to this suggested document structure.

Include sequence diagrams, state diagrams, and representative wire-format examples where they materially improve understanding.

Finally, audit the specifications against the agent's API client, call sites, and relevant tests to identify omissions, contradictions, or unsupported assertions.

## Constraints

This is strictly a protocol research and specification exercise.

Do not propose a backend architecture, select infrastructure, write an implementation, create an implementation backlog, or modify the upstream agent.

The specifications must remain neutral with respect to implementation language, persistence mechanisms, infrastructure providers, deployment models, and prospective consumers.

Prioritize correctness, completeness, traceability, and clarity over brevity.
