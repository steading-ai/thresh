# Specification conventions

These conventions govern every specification under `docs/specs/`. They exist so that each document can be consumed on its own, so that claims can be traced to evidence, and so that the set can be revalidated against a later upstream revision without repeating the whole investigation.

## Upstream baseline

| Field | Value |
|-------|-------|
| Repository | <https://github.com/buildkite/agent> |
| Commit | `1b991151183e6b644b1cb8a1710281e62d161e31` |
| Version | `4.15.0` (`git describe`: `v4.15.0-10-g1b9911511`) |

Every citation pins this commit. A citation is an inline Markdown link to the file at the commit, with a line range where the claim rests on specific lines:

```markdown
[`api/client.go` L259-L303](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/api/client.go#L259-L303)
```

Place the citation next to the claim it supports, not in a bibliography. Cite tests wherever they establish or clarify protocol behaviour.

Dependencies outside the agent repository (for example `github.com/buildkite/go-pipeline` and `github.com/buildkite/roko`) are cited at the exact module version the baseline's `go.mod` requires. Link to the upstream repository at that version's tag, and list them in `sources` as `<module>@<version>/<path>`, for example `github.com/buildkite/roko@v1.4.0/retrier.go`.

Upstream documentation is supplementary evidence. It is cited at a pinned commit of <https://github.com/buildkite/docs>, here `b116c8fd9f9beabcaf21ae151302f5654a9910df`, and listed in `sources` as `docs:<path>`, for example `docs:pages/platform/limits.md`. A claim that rests only on documentation is Server (inferred) at most.

## Frontmatter

Every specification begins with YAML frontmatter of this shape:

```yaml
---
id: BK-AGENT-008
title: Job Log Streaming
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - api/chunks.go
    - agent/log_streamer.go
    - agent/log_streamer_test.go
related:
  - BK-AGENT-001
  - BK-AGENT-007
status: draft        # draft | reviewed
---
```

`sources` lists every upstream file the document cites, repository-relative. `status` is `draft` until an independent review has been applied, then `reviewed`.

## Evidence classes

Every substantive statement belongs to one of four classes. Mark the class wherever it is not obvious from context, using these labels at the start of a sentence or list item:

- **Client:** verified behaviour of the agent, established by its source or tests.
- **Server (required):** a server-side requirement that the evidence establishes — the client cannot work correctly unless the server behaves this way (for example, the client decodes a field and fails without it).
- **Server (inferred):** server-side semantics suggested by the client, its comments, or upstream documentation, but which other server behaviours could also satisfy. Say what the inference rests on.
- **Open:** an unresolved question. Give it a stable identifier `Q-<spec number>-<nn>`, for example `Q-008-03`, and list it again in the document's _Open questions_ section.

A claim confirmed by running agent code against a local test server or probe program is Client evidence. Write it as "Client (observed in a local experiment): …", and describe the experiment well enough to reproduce it. Experiments supplement source citations; they do not replace them.

Do not present inference as a guarantee. Do not invent server requirements where several server behaviours would satisfy the observed client.

## Normative language

Use RFC 2119 keywords (MUST, MUST NOT, SHOULD, SHOULD NOT, MAY) in capitals only for requirements on a compatible server that the evidence supports. Describe the client's behaviour in the indicative ("the agent retries …"), not normatively.

## Document structure

The document's only H1 is `# BK-AGENT-nnn: Title`, with the frontmatter title. Organise each document around the capability it describes. The following sections are expected where they apply, in roughly this order:

1. **Summary** — what the capability is, who initiates it, and when it is used. State whether it is unconditional or optional, and which configurations or modes require it.
2. **Interaction sequences** — Mermaid `sequenceDiagram`s, including failure and alternative paths.
3. **State machines** — Mermaid `stateDiagram-v2` where the capability carries state.
4. **Operations** — one subsection per endpoint or RPC, headed by its operation identifier (see below), each covering: method and path or RPC name; authentication and credential; request headers, query parameters and body schema; response schema and status codes; preconditions and postconditions; required server semantics; state transitions and side effects; ordering and concurrency; retry, deduplication and idempotency; error conditions and the agent's reaction; configuration flags and feature gates; source, call-site and test references.
5. **Wire format** — schemas kept separate from interaction semantics: field tables with JSON name, type, presence (always / omitted when empty / optional), default, and notes; representative examples in fenced `json` blocks. Call out `omitempty`, pointer-versus-value fields, zero values and unknown-field tolerance.
6. **Configuration and gates** — flags, environment variables, experiments and modes that change the protocol.
7. **Open questions** — every `Q-nnn-nn` raised in the document.

## Operation identifiers

Each endpoint or RPC has a stable dotted identifier used by the coverage manifest and in cross-references, for example `agent.register`, `dispatch.ping`, `job.accept`, `logs.chunk.upload`, `artifacts.batch.create`. The identifier is the heading anchor for the operation's subsection.

## Coverage manifest

`coverage-manifest.yaml` maps every operation to its specification, upstream locations, call sites, tests and verification status. Each specification contributes the entries for the operations it owns:

```yaml
- id: logs.chunk.upload
  spec: BK-AGENT-008
  kind: http                 # http | grpc | external-http
  method: POST
  path: /jobs/{job_id}/chunks
  credential: job-access-token
  client:
    symbol: api.(*Client).UploadChunk
    source: api/chunks.go#L22-L46
  call_sites:
    - core/client.go#L364-L394
    - agent/job_runner.go#L231
  tests:
    - agent/log_streamer_test.go
  gates: []
  status: verified           # verified | partial | unverified
```

`credential` is a single value, or a list when different callers of the same operation present different credentials (the document explains which caller uses which). Each value is one of those defined in [BK-AGENT-002](002-authentication-and-credentials.md): `registration-token`, `agent-access-token`, `job-access-token` (the `BUILDKITE_AGENT_ACCESS_TOKEN` given to a job, which is the job's own token when the job payload carries one and the agent access token otherwise), `none`, or `external` (a credential not issued through the Agent API, such as blob-store or collector credentials). For `external-http` operations whose method or URL comes from a server response, `method` and `path` may be `from-instructions` or `from-response`.

`call_sites` lists the production code that calls the client symbol directly. Code that reaches the operation only through a helper, a subprocess such as `buildkite-agent meta-data` or `git-credentials-helper`, or the local Job API carries a trailing `# via <helper>` comment.

Locations are repository-relative with `#Lstart-Lend` anchors at the baseline commit. `status` is `verified` when the client side is fully traced from definition to every call site, `partial` when some aspect is documented but not fully traced, `unverified` when it is only listed.

## Cross-references

Refer to another specification by identifier and relative link, such as [BK-AGENT-001](001-transport-and-conventions.md). Define a concept once, in the specification that owns it, and link to it elsewhere rather than restating it.

| ID | File | Scope |
|----|------|-------|
| BK-AGENT-000 | [README.md](README.md) | Index and protocol overview |
| BK-AGENT-001 | [001-transport-and-conventions.md](001-transport-and-conventions.md) | Endpoint, URL construction, headers, encoding, error bodies, timeouts, HTTP/2 |
| BK-AGENT-002 | [002-authentication-and-credentials.md](002-authentication-and-credentials.md) | Registration, access and job tokens; credential lifecycle; endpoint and header rotation; token identity |
| BK-AGENT-003 | [003-agent-lifecycle.md](003-agent-lifecycle.md) | Register, connect, heartbeat, disconnect, stop, pause, resume; agent state machine; run modes |
| BK-AGENT-004 | [004-dispatch-polling.md](004-dispatch-polling.md) | HTTP polling ping protocol |
| BK-AGENT-005 | [005-dispatch-streaming.md](005-dispatch-streaming.md) | Streaming ping RPC, keepalives, fallback and arbitration with polling |
| BK-AGENT-006 | [006-job-acquisition.md](006-job-acquisition.md) | Job acceptance after dispatch, direct acquisition, the job payload |
| BK-AGENT-007 | [007-job-execution-lifecycle.md](007-job-execution-lifecycle.md) | Start, cancellation polling, finish, exit reporting, promised failure, captured errors, job update |
| BK-AGENT-008 | [008-job-logs.md](008-job-logs.md) | Log chunk streaming and control-plane OTLP job logs |
| BK-AGENT-009 | [009-artifacts.md](009-artifacts.md) | Artifact batches, upload instructions, Buildkite-hosted storage, search and download |
| BK-AGENT-010 | [010-pipeline-uploads.md](010-pipeline-uploads.md) | Dynamic pipeline upload and status polling |
| BK-AGENT-011 | [011-build-metadata-annotations-steps.md](011-build-metadata-annotations-steps.md) | Meta-data, annotations, step export/update/cancel, build cancel |
| BK-AGENT-012 | [012-secrets-oidc-repository-credentials.md](012-secrets-oidc-repository-credentials.md) | Secrets, OIDC tokens, repository credentials, clone manifests |
| BK-AGENT-013 | [013-cache.md](013-cache.md) | Cache registry API |
| BK-AGENT-014 | [014-error-handling-and-reliability.md](014-error-handling-and-reliability.md) | Cross-cutting retry, backoff, timeout and failure semantics |
| BK-AGENT-015 | [015-compatibility-and-capabilities.md](015-compatibility-and-capabilities.md) | Feature advertisement, modes, experiments, versioning, capability matrix |
| BK-AGENT-016 | [016-open-questions.md](016-open-questions.md) | Unresolved questions, evidence gaps and audit results |

## Neutrality

The specifications describe the protocol only. They do not propose a backend architecture, choose infrastructure, prescribe persistence, or plan an implementation, and they stay neutral about implementation language and deployment model.

## Markdown

One paragraph is one line; do not hard-wrap prose. Fenced code names its language. Use tables only for tabular data. Use Mermaid for sequence and state diagrams.
