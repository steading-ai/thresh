---
id: BK-AGENT-016
title: Open Questions, Evidence Gaps and Audit
upstream:
  repository: https://github.com/buildkite/agent
  commit: 1b991151183e6b644b1cb8a1710281e62d161e31
  version: 4.15.0
  sources:
    - agent/agent_worker_ping.go
    - core/client.go
    - clicommand/tool_sign.go
    - internal/bkgql/client.go
    - agent/job_runner.go
    - agent/verify_job.go
    - agent/run_job.go
    - internal/job/executor.go
    - internal/job/api.go
    - github.com/buildkite/roko@v1.4.0/retrier.go
    - docs:pages/platform/limits.md
related:
  - BK-AGENT-000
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
status: reviewed
---

# BK-AGENT-016: Open Questions, Evidence Gaps and Audit

## Summary

This document collects what the specifications could not settle and how the set was checked. It owns no operations and makes no new protocol claims. Each question is defined, with its context, in the specification that raises it. This document indexes those questions, groups the ones that recur across specifications, and records:

- the conflicts settled while the set was written;
- the places where upstream source comments disagree with the code;
- the limits of the evidence;
- the final audit against the agent's API client, call sites, flags and tests.

Almost every open question is about server behaviour that the agent's source cannot reveal: what the production control plane does with a value, how it resolves a conflict, or what it returns in a state the agent never provokes. The client side of every operation in the [coverage manifest](coverage-manifest.yaml) is traced. 49 of the 55 operations are `verified`. The 6 `partial` ones are the two OTLP exports and the four cache blob transfers, whose requests are made by third-party SDKs or storage clients that the specifications describe only as far as the control plane is involved.

## Recurring questions

Several questions are raised independently by more than one specification. Each item lists the identifiers that ask the same thing. Answering one answers the others.

- Does the server send `action` or `message` in non-2xx ping responses? The agent never reads them. [Q-004-02](004-dispatch-polling.md#open-questions), [Q-014-07](014-error-handling-and-reliability.md#open-questions).
- Is exit 28 (job locked) reachable from `--acquire-job`? [Q-006-06](006-job-acquisition.md#open-questions), [Q-014-01](014-error-handling-and-reliability.md#open-questions).
- How does the server recover a job that was accepted but never started, or started but never finished? [Q-006-05](006-job-acquisition.md#open-questions), [Q-007-01](007-job-execution-lifecycle.md#open-questions), [Q-007-02](007-job-execution-lifecycle.md#open-questions), [Q-014-08](014-error-handling-and-reliability.md#open-questions).
- Does the server deduplicate replayed log chunks? [Q-008-01](008-job-logs.md#open-questions), [Q-008-02](008-job-logs.md#open-questions), [Q-014-02](014-error-handling-and-reliability.md#open-questions).
- Does the server rate-limit chunk uploads with 429? The agent drops a chunk on any 4xx. [Q-008-04](008-job-logs.md#open-questions), [Q-014-03](014-error-handling-and-reliability.md#open-questions).
- What does the server do with the captured-error `idempotency_key`? [Q-007-06](007-job-execution-lifecycle.md#open-questions), [Q-014-06](014-error-handling-and-reliability.md#open-questions).
- Does the server read `Buildkite-Timeout-Milliseconds`? [Q-001-02](001-transport-and-conventions.md#open-questions), [Q-014-04](014-error-handling-and-reliability.md#open-questions).
- How are registrations that never connect, or whose response was lost, cleaned up? [Q-003-04](003-agent-lifecycle.md#open-questions), [Q-014-05](014-error-handling-and-reliability.md#open-questions).
- After a ping-driven endpoint switch, must the old endpoint stay valid for disconnect? [Q-002-09](002-authentication-and-credentials.md#open-questions), [Q-003-10](003-agent-lifecycle.md#open-questions).
- Does the server check the stream's `agent_id` against the access token? [Q-002-10](002-authentication-and-credentials.md#open-questions), [Q-005-06](005-dispatch-streaming.md#open-questions).
- Does the server serve the stream over HTTP/1.1, as `--no-http2` requires? [Q-001-07](001-transport-and-conventions.md#open-questions), [Q-005-07](005-dispatch-streaming.md#open-questions), [Q-015-05](015-compatibility-and-capabilities.md#open-questions).
- How does the server use the `streaming-pings` feature, given that agents stream whether or not they advertise it? [Q-005-05](005-dispatch-streaming.md#open-questions), [Q-015-02](015-compatibility-and-capabilities.md#open-questions).
- What did reserved stream field 1 (`endpoint`) carry? [Q-005-12](005-dispatch-streaming.md#open-questions), [Q-015-03](015-compatibility-and-capabilities.md#open-questions).
- What are the job payload's `endpoint` and `state` for? [Q-002-07](002-authentication-and-credentials.md#open-questions), [Q-006-07](006-job-acquisition.md#open-questions).
- What is `tracing.propagate_traceparent` for? It is decoded and never used. [Q-008-06](008-job-logs.md#open-questions), [Q-015-06](015-compatibility-and-capabilities.md#open-questions).
- Is a repeated accept or acquire by the agent that already owns the job answered with the job or with 422? [Q-005-04](005-dispatch-streaming.md#open-questions), [Q-006-04](006-job-acquisition.md#open-questions), [Q-006-13](006-job-acquisition.md#open-questions), [Q-014-09](014-error-handling-and-reliability.md#open-questions).
- What may a job access token reach beyond its own job: other jobs, steps, builds? [Q-002-05](002-authentication-and-credentials.md#open-questions), [Q-011-04](011-build-metadata-annotations-steps.md#open-questions).
- What does the server do with the free-form job `priority`? [Q-006-11](006-job-acquisition.md#open-questions), [Q-015-07](015-compatibility-and-capabilities.md#open-questions).
- Are replayed job-side writes deduplicated: annotations appended twice, a repeated finish? [Q-007-04](007-job-execution-lifecycle.md#open-questions), [Q-011-07](011-build-metadata-annotations-steps.md#open-questions), [Q-014-02](014-error-handling-and-reliability.md#open-questions).
- How does the server decide an agent is lost, given that `core` agents and some modes do not ping? [Q-003-08](003-agent-lifecycle.md#open-questions), [Q-004-05](004-dispatch-polling.md#open-questions).
- Do external stacks such as agent-stack-k8s send `stack_error` through `core`, and what does the server do with it? [Q-007-05](007-job-execution-lifecycle.md#open-questions), [Q-015-08](015-compatibility-and-capabilities.md#open-questions).

## Conflicts settled during authoring

Specifications drafted in parallel disagreed on the following points. Each was settled from the source at the baseline. The owning specification now states the settled behaviour.

- **Error bodies on ping.** The agent does not act on a `disconnect` in a non-2xx ping response. `doRequest` returns as soon as `checkResponse` reports the status, so the body is never decoded into a `Ping`. Any non-2xx status other than 429 and 5xx is unrecoverable whatever its body. Only a 2xx response with an undecodable body is retried. Owned by [BK-AGENT-004](004-dispatch-polling.md), with the credential consequences in [BK-AGENT-002](002-authentication-and-credentials.md).
- **`job_status_interval` of zero.** It is not defaulted to 1 s. `NewJobRunner` stores the configuration before writing the default into a local copy, so zero reaches `time.NewTicker` and the agent panics ([`agent/job_runner.go` L220-L222](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L220-L222), [L1083](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/job_runner.go#L1083)). The same holds for `ping_interval` and `heartbeat_interval`. See [BK-AGENT-003](003-agent-lifecycle.md) for the per-field conditions and [BK-AGENT-007](007-job-execution-lifecycle.md) for the poller.
- **Endpoint switch.** A ping-driven endpoint switch replaces only `AgentWorker.apiClient`, which ping, heartbeat, accept, the graceful-stop report and the job runner use. The `core.Client` that makes connect, acquire and disconnect keeps the registration-time endpoint. See [BK-AGENT-002](002-authentication-and-credentials.md), [BK-AGENT-003](003-agent-lifecycle.md) and [BK-AGENT-004](004-dispatch-polling.md).
- **Signed-step secrets.** The agent's by-index comparison of `step.secrets` compares the job with itself and always passes ([`agent/verify_job.go` L39](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L39), [L201-L214](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/verify_job.go#L201-L214)). Only the signature constrains `step.secrets`. See [BK-AGENT-006](006-job-acquisition.md).
- **`User-Agent` of job-side reporters.** Only the bootstrap's secrets client sends the unversioned `buildkite-agent/api`, because it sets no `UserAgent` ([`internal/job/executor.go` L1209-L1212](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/executor.go#L1209-L1212)). The captured-error and promise-failure reporters send the versioned string ([`internal/job/api.go` L119](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L119), [L143](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/job/api.go#L143)). See [BK-AGENT-001](001-transport-and-conventions.md) and [BK-AGENT-012](012-secrets-oidc-repository-credentials.md).
- **Streaming over HTTP/1.1.** It is exercised by the upstream worker tests and by a local experiment. Only `--no-http2` against production endpoints over TLS remains open. See [BK-AGENT-005](005-dispatch-streaming.md) and [BK-AGENT-015](015-compatibility-and-capabilities.md).
- **`image` on signed-only agents.** The agent refuses a job with a non-empty `image` only under the docker executor, with a verification key, in `block` mode ([`agent/run_job.go` L218](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/run_job.go#L218)). See [BK-AGENT-006](006-job-acquisition.md).
- **Where `otel` and `tracing` come from.** Both arrive in the registration response, not the job payload. See [BK-AGENT-008](008-job-logs.md).
- **Ownership of retry rules.** [BK-AGENT-014](014-error-handling-and-reliability.md)'s retry matrix is authoritative. Each operation's section summarises its row and links to it.

## Upstream comments that disagree with the code

The specifications follow the code. These comments in the agent describe behaviour the code at the baseline does not have.

- [`agent/agent_worker_ping.go` L207-L209](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L207-L209) and [L224-L226](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/agent/agent_worker_ping.go#L224-L226) say that a non-2xx ping response still carries information the agent acts on, including `disconnect`. The ping value is nil whenever the status is not 2xx, so that branch cannot run. Raised as [Q-004-02](004-dispatch-polling.md#open-questions).
- [`core/client.go` L59-L66](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/core/client.go#L59-L66) says the acquire loop makes "7 attempts taking at least 255s". With no `Retry-After` from the server, the six sleeps between those attempts are 1, 2, 4, 8, 16 and 32 s, 63 s in all, because roko v1.4.0's `Exponential` computes `base^attemptCount` before each retry ([`retrier.go` L55-L67](https://github.com/buildkite/roko/blob/v1.4.0/retrier.go#L55-L67)). With the agent's jitter of −1 s to 5 s per sleep, the total is 57–93 s. A 423, 429 or 5xx response with `Retry-After` replaces the interval. See [BK-AGENT-006](006-job-acquisition.md) and [BK-AGENT-014](014-error-handling-and-reliability.md).

## Out of scope

These outbound requests are not part of the Agent API. The specifications describe them only where the control plane supplies their destination or credential.

- **`buildkite-agent tool sign` GraphQL.** With a user token, the command fetches and updates a pipeline through `--graphql-endpoint`, by default `https://graphql.buildkite.com/v1` ([`clicommand/tool_sign.go` L416](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L416), [L506](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/clicommand/tool_sign.go#L506), [`internal/bkgql/client.go` L13-L23](https://github.com/buildkite/agent/blob/1b991151183e6b644b1cb8a1710281e62d161e31/internal/bkgql/client.go#L13-L23)). A person runs it to sign a pipeline definition, not an agent or job. It is the only control-plane request the audit found outside the Agent API.
- **Storage and collectors.** Artifact storage, cache stores, OTLP collectors and the clone-manifest service appear in the coverage manifest as `external-http` operations, specified only as far as the control plane is involved.
- **Local and host-only traffic.** This covers cloud metadata lookups for tags, the local Job API and agent API sockets, the Kubernetes runner socket, the status and health servers, and plugin zip downloads.

## Evidence gaps

- **Server semantics.** The client evidence cannot establish how the production server behaves. Every statement about the server that is not strictly implied by the client is labelled Server (inferred) or raised as a question. Documentation from `buildkite/docs` at `b116c8fd` is used as supplementary evidence only.
- **History.** Release history before the baseline is reconstructed from commits and `git tag --contains`. Upstream removed `CHANGELOG.md` in commit [`9905fc9`](https://github.com/buildkite/agent/commit/9905fc9). The v3 maintenance line was examined only for the two backports cited in [BK-AGENT-015](015-compatibility-and-capabilities.md).
- **External consumers.** No consumer of the public `core` and `api` packages outside the agent repository was traced, for example agent-stack-k8s ([Q-015-08](015-compatibility-and-capabilities.md#open-questions)).
- **Diagrams.** Mermaid diagrams were checked with mermaid@11's parser, and some were also rendered. Not every diagram was rendered.
- **Citations.** Every citation was checked mechanically: each points at the baseline commit or a `go.mod` module version, names a file that exists, and gives a line range inside that file. Only a sample of citations was checked by hand to confirm the lines support the claim. The limits of that sample are under [Checks not completed](#checks-not-completed).

## Audit

### Method

A final auditor that had not written or reviewed any of the specifications checked the whole set against the agent at the baseline. The audit covered:

1. Every outbound request in the agent, compared against the manifest.
2. The generated protocol definitions, compared against the streaming wire tables.
3. Every client method's production call sites.
4. Every flag and environment variable that changes the wire.
5. The upstream tests.
6. Consistency of shared facts across specifications.
7. Every specification against the conventions.
8. A sample of the "Server (required)" statements, checked against the test "would another server behaviour also satisfy the client?"
9. Neutrality.

Findings were routed to the owning specification's author, who verified each one against the source before applying it.

### Verified

- **API surface.** Every outbound request in `core`, `agent`, `clicommand`, `internal`, `jobapi`, `kubernetes` and `status` falls into one of three groups:
  - one of the 55 manifest operations;
  - an external or local destination listed under [Out of scope](#out-of-scope);
  - the `tool sign` GraphQL client.
- **Client methods.** 45 of the 53 exported `*api.Client` methods map to a manifest operation. The other eight are helpers or wrappers that issue no request of their own: `Config`, `New`, `FromAgentRegisterResponse`, `FromPing`, `ServerSpecifiedRequestHeaders`, `PromiseFailureWithRetry`, `GenerateRepositoryAccessToken` and `GenerateGithubCodeAccessToken`.
- **Wire fields.** Every `json` tag in the non-test Go files of `api/` and `core/` (248 occurrences, outside the generated protocol code), every query parameter and every protocol header appears in a wire table or example. The streaming proto's service, RPC, messages, field numbers, `oneof` membership and reserved field match [BK-AGENT-005](005-dispatch-streaming.md).
- **Call sites.** All 45 `api.Client` symbols in the manifest, `StreamPings` among them, list every direct production caller. Every `call_sites`, `tests` and `client.source` location exists and lies within its file.
- **Manifest.** The merged manifest equals the 15 fragments. It has 55 operations and 55 README rows, and the credential vocabulary check passes. Method and path match the request construction for all 44 `http` operations.
- **Flags and features.** All 10 experiments match the source, and so do the `features` values: 17 fixed strings, one `experiment-<name>` per enabled experiment, and `agent-core` from the `core` package. Every `agent start` and global flag that changes the wire is named in a specification.
- **Retries.** Every attempts and strategy cell in the [BK-AGENT-014](014-error-handling-and-reliability.md) retry matrix matches its `roko` call site (49 retriers). So do the explicit break predicates, the artifact timeout windows, the 330 s acquire deadline and the cancellation-poll state strings.
- **Citations.** The citations into the agent (2,178 when audited) and 106 into modules point at the baseline commit or `go.mod` versions and name existing files. A mechanical check found that all line ranges lie within their files and each link's label matches its anchor, after the corrections below.
- **Conventions.**
  - 71 of 71 Mermaid blocks and 67 of 67 JSON blocks parse.
  - No JSON escape sequence was corrupted.
  - All 154 question identifiers are listed in their specification and raised in its body.
  - Every intra-set link resolves (857 when audited, 951 after this document and the corrections were added) under GitHub's anchor rules, after the corrections below.
  - No prose is hard-wrapped, and every fenced block names its language.
- **Neutrality.** No sentence proposes a backend architecture, infrastructure, persistence or an implementation plan.

### Findings

Each finding was checked against the source by the author of the specification it concerns before it was applied. Where the author found the finding wrong, the outcome says so.

| ID | Specification | Finding | Outcome |
|----|---------------|---------|---------|
| A-01 | 002 | A citation link contained an unexpanded template token. | Fixed. |
| A-02 | 009 | `artifacts.storage.upload` and `.download` carry `credential: none`, while custom destinations use the agent's cloud credentials. | Rejected. Both operations cover only Buildkite-hosted presigned storage. Custom-destination transfers are described in the body and deliberately not modelled as operations, which 009 now says. |
| A-03 | 005, 015 | gRPC over HTTP/1.1 was required unconditionally. | Fixed. Now conditional on delivering stream dispatch to HTTP/1.1 agents, and always for `stream-only`. |
| A-04 | 011 | A required 200 `{exists:false}` for absent keys was not strictly necessary. | Fixed. Relabelled Server (inferred), based on the CLI's documented exit code 100. |
| M-01 | 016 | `tool sign` makes GraphQL requests outside the manifest. | Recorded under [Out of scope](#out-of-scope). |
| M-02 | 015 | `--pre-bootstrap-timeout` was not named. | Fixed. |
| M-03 | 008 | `--telemetry-service-name` was not named. | Fixed, together with `--opentelemetry-metrics` and `--opentelemetry-tracing`. |
| M-04 | 015, 003 | Environment-variable aliases of wire-affecting flags were not named. | Fixed. 015 has a table of 57 rows, built from the flag declarations, one of which is an environment variable with no flag, and 003 links to it. |
| M-05 | 002, 003, 007, 011 | Some manifest `tests` entries were empty although upstream tests exist. | Fixed for `agent.connect`, `agent.stop`, `agent.pause`, `agent.resume` and `job.update`. The audit wrongly reported pause and resume as untested. `job.state` stays empty, because the stub servers that answer it assert nothing. `token.identity`, `metadata.keys`, `annotations.remove`, `step.export` and `step.update` are annotated as having no upstream test. |
| M-06 | 003, 007, 009 | Protocol-relevant upstream tests were uncited. | Fixed: tag assembly, captured-error limits and opt-in, and the custom-destination backends. Three of the test files the audit named do not exist at the baseline. |
| M-07 | 014 | The exit-code table lacked 125. | Fixed. 125 is the bootstrap's setup-failure status. The agent reports it as `exit_status: -1` with `process_run_error`, so a server never sees 125. |
| I-01 | README | The required-operations summary ignored per-mode differences. | Fixed. Now consistent with the 015 capability matrix. |
| I-02 | 012 | The effect of a negative `Retry-After` was left unestablished, although 014 establishes it. | Fixed. For repository credentials the next attempt starts immediately. The OIDC token request filters negative values and keeps its strategy, which 012 states separately. Q-012-10 is closed. |
| I-03 | 006, 010, 012 | Signed-step secrets and env carried different evidence classes. | Fixed. Client facts in each specification. The requirement is stated once in 006 and limited to steps signed by the agent's own signers. |
| I-04 | 014 | Positive intervals were required unconditionally. | Fixed. Per-field conditions as in 003. |
| I-05 | 002 | The credential matrix attributed job-state and captured-error calls to `core`. | Fixed. |
| I-06 | 003 | Disconnect at the old endpoint was required although disconnect failure is tolerated. | Fixed. Required only for the agent to be recorded as disconnected. |
| I-07 | 005, 015 | The keepalive rule was required in two places but rests on history. | Fixed. Stated once in 005 as Server (inferred), plus one required baseline fact. |
| I-08 | CONVENTIONS, manifest | `call_sites` mixed direct and indirect callers. | Fixed. CONVENTIONS defines the rule, and indirect callers carry `# via` comments. |
| I-09, C-08 | All | H1 formats varied. | Fixed. CONVENTIONS defines `# BK-AGENT-nnn: Title`. |
| C-01 | 013 | Two anchors did not resolve. | Fixed. |
| C-02 | 001, 008, 011, 012 | Cited module files were missing from `sources`, or listed files were never cited. | Fixed. |
| C-03 | 010 | One module citation ran past the end of its file. | Fixed. |
| C-04 | 002 | One link label disagreed with its anchor. | Fixed. |
| C-05 | 010, 012 | RFC 2119 keywords sat inside required lists without necessity. | Fixed. |
| C-06 | CONVENTIONS, 009, 012 | Documentation citations had no convention. | Fixed. Pinned at `b116c8fd` and listed as `docs:<path>`. |
| C-07 | 014 | An HTML anchor is invisible to heading-only resolvers. | Kept. It resolves on GitHub. |
| N-01 to N-04 | 001, 002, 008, 014 | Sentences characterised the backend or advised implementers. | Fixed. Restated as observable constraints or client facts. |
| — | 002, 004, 011 | Client facts had been labelled Server (required). The requirement on build and step IDs named the wrong commands. | Fixed. 011 now names `step` and `build cancel`, which read those variables, rather than `meta-data`. |

### Checks not completed

- **Citation content.** Every citation was checked mechanically for its target file and line range. Whether the cited lines support each claim was checked by hand for about 40 claims in the audit, and for each specification's sample in its own review.
- **Server (required) statements.** About 120 of the roughly 130 were read, and about 35 were traced to source. The rest were judged on their stated rationale.
- **Local experiments.** The experiments in 001, 004, 010 and 012 were not re-run by the auditor. Those in 001 were re-run by their reviewer.
- **External links.** The links to the Go 1.27.3 standard library and to `otlploghttp` v0.23.0 were not fetched.
- **Documentation.** Of the `buildkite/docs` pages, only the pin and `pages/platform/limits.md` were checked line by line.
- **Generic retry rows.** The 014 matrix rows that use the generic classifier were taken from the family definitions, not re-derived for each call site.

## Open question index

Every open question raised in 001–015, with its opening question or, where the entry is a statement, a summary of it. The full question and its context are in the owning specification's _Open questions_ section, which each heading links to. 153 are open. Q-012-10 is closed in its specification and listed here so that identifiers stay stable.

### 001 — [Transport and Conventions](001-transport-and-conventions.md#open-questions)

- **Q-001-01:** Does the production server use `User-Agent` for anything (version gating, analytics, feature decisions)?
- **Q-001-02:** Does the production server read `Buildkite-Timeout-Milliseconds`, and how?
- **Q-001-03:** Does the production server ever issue `request_headers` whose names contain `_`, or two names that differ only in case?
- **Q-001-04:** What does the production error body contain beyond `message`, for example an `errors` array, and do any statuses come without a body?
- **Q-001-05:** Does the production API ever answer agent requests with `3xx` redirects, for example during endpoint migration?
- **Q-001-06:** May an `endpoint` assigned in a register or ping response be on a different host, or carry a path other than `/v3`?
- **Q-001-07:** How does the streaming ping RPC behave when `--no-http2` restricts ALPN to `http/1.1`?

### 002 — [Authentication and Credential Lifecycle](002-authentication-and-credentials.md#open-questions)

- **Q-002-01:** Which credential types does `GET /token` accept (registration, cluster, job acquisition, access, job tokens)?
- **Q-002-02:** Can a successful register response carry an empty `access_token`?
- **Q-002-03:** What is the agent access token's lifetime?
- **Q-002-04:** What is the job token's lifetime?
- **Q-002-05:** What is the job token's authorisation scope beyond its own job?
- **Q-002-06:** Does the server always issue `token` on accept and acquire?
- **Q-002-07:** Is `Job.endpoint` ever sent, and with what intended meaning?
- **Q-002-08:** Does the server expect the agent's own environment-derived `Buildkite-*` headers on `/register`?
- **Q-002-09:** After a ping-driven endpoint rotation, `Disconnect` and `AcquireJob` still go to the pre-rotation endpoint, with the pre-rotation header set. Is that relied on, or tolerated as a client quirk?
- **Q-002-10:** Does the server check `StreamPingsRequest.agent_id` against the agent the presented `agent-access-token` belongs to, and how does it reject a mismatch?

### 003 — [Agent Registration and Lifecycle](003-agent-lifecycle.md#open-questions)

- **Q-003-01:** Does the server substitute `%hostname`, or other placeholders, in `name`?
- **Q-003-02:** What are the server semantics of `POST /stop`?
- **Q-003-03:** What does `POST /connect` change server-side?
- **Q-003-04:** How and when does the server reap registrations that never connect?
- **Q-003-05:** Semantics of `timeout_in_minutes` and `note` on pause. Does a timed pause end with the server simply ceasing to return `pause`?
- **Q-003-06:** Does the server normalise or default `meta_data` (for example `queue=default` when it is `null` or lacks `queue`), and is the response `meta_data` that normalised set?
- **Q-003-07:** Which status codes and bodies does the server return for `disconnect`, `stop`, `pause` and `resume` on an agent that is already disconnected, stopped or paused?
- **Q-003-08:** How does the server decide an agent is lost?
- **Q-003-09:** When does the server populate `warnings`, and is `message` the only field?
- **Q-003-10:** After a ping-driven endpoint switch, is the endpoint the agent switched away from expected to stay valid for the agent's token?

### 004 — [Work Dispatch: HTTP Polling](004-dispatch-polling.md#open-questions)

- **Q-004-01:** Which action strings does the production backend send for "no work" and "resume": `""`, `idle`, `resume`, or several?
- **Q-004-02:** Does the production backend send `action: "disconnect"` in non-2xx ping responses, as the comment in `agent/agent_worker_ping.go` claims?
- **Q-004-03:** Does putting a job in a ping response reserve it for that agent before `job.accept`?
- **Q-004-04:** When a backend sends `endpoint` and `job` in the same response, does it expect the job to be dispatched again from the new endpoint?
- **Q-004-05:** Does the backend use ping recency as a liveness or "lost agent" signal, and how does that combine with heartbeats, given that polling agents do not ping during jobs and streaming agents in `auto` mode do not ping at all?
- **Q-004-06:** Is it intended that a recoverable ping failure (429, 5xx, transport error, undecodable body) is forwarded as action `""`?
- **Q-004-07:** Is it intended that, in `auto` mode, an unrecoverable ping error ends only the ping loop and leaves the worker running on streaming alone, whereas an unrecoverable heartbeat error stops the worker?

### 005 — [Work Dispatch: Streaming Pings](005-dispatch-streaming.md#open-questions)

- **Q-005-01:** What keepalive interval does the production server use, and which intermediary idle timeout does it target?
- **Q-005-02:** What maximum stream lifetime does the production server enforce, and does it end streams with `DEADLINE_EXCEEDED`, `OK`, or both?
- **Q-005-03:** What does the production server send as the first message on a new stream: the agent's current state (`resume`, `pause`, or a pending `job_assigned`), or sometimes a keepalive?
- **Q-005-04:** Does the production server re-send an unaccepted `job_assigned` on every new stream (at-least-once), and how does it handle the duplicate accept that the debouncer's lack of deduplication can then cause?
- **Q-005-05:** How does the production server use the `streaming-pings` feature, given that agents stream regardless of it and only advertise it for `agent-edge.buildkite.com`?
- **Q-005-06:** Does the server check that `agent_id` matches the agent identified by the access token, and with what code does it reject a mismatch?
- **Q-005-07:** Does the production endpoint serve gRPC over HTTP/1.1, as `--no-http2` agents require, and what does it return when it does not?
- **Q-005-08:** Does the production server ever send `pause` after `job_assigned` for a job the agent has not yet accepted?
- **Q-005-09:** While an agent has an open, healthy stream, can `/ping` (used when the debouncer reports unhealthy) return the same job the stream assigned?
- **Q-005-10:** Does the production server compress response messages (`Grpc-Encoding: gzip`)?
- **Q-005-11:** After a streaming agent's accept fails or is rejected, how and when does the production server dispatch work to it again?
- **Q-005-12:** Why does the agent's proto reserve field 1 `endpoint` in `StreamPingsResponse`?

### 006 — [Job Acquisition, Acceptance and the Job Payload](006-job-acquisition.md#open-questions)

- **Q-006-01:** What does the server do with `X-Buildkite-Lock-Acquire-Job: 1`, and how does it answer an acquire without that header?
- **Q-006-02:** Is `X-Buildkite-Backoff-Sequence` only informational, or does the server use it to compute `Retry-After` or to limit waiting?
- **Q-006-03:** Which status does the server return to accept for a job that was cancelled, already accepted by another agent, or dispatched to a different agent?
- **Q-006-04:** Are accept and acquire idempotent for the agent that already owns the job?
- **Q-006-05:** How does the server recover a job that was accepted or acquired but never started, for example after a `NewJobRunner` failure or a failed start?
- **Q-006-06:** `agent start` maps `core.ErrJobLocked` to exit 28, but `AgentWorker.Start` never returns that error. A job still locked after the acquire loop leads to exit 0. Is the intended contract exit 28?
- **Q-006-07:** What do the payload's `endpoint` and `state` fields mean?
- **Q-006-08:** Signed steps with non-empty `checkout` cannot pass verification on a baseline agent, because the agent has no `checkout` comparison case. Is this an intended gap pending agent support?
- **Q-006-09:** Exactly which variables does accept merge into `env` from the agent's registration ("the agents environment is applied to the job")?
- **Q-006-10:** Does the acquire response's `env` carry the same agent-specific merge as accept?
- **Q-006-11:** What do the server's `priority` values mean, and what is their range?
- **Q-006-12:** Which job states produce 422 and which produce 423 on acquire?
- **Q-006-13:** The agent does not deduplicate job IDs dispatched more than once, so it can accept the same job a second time after the first run. What does the server return for that second accept, especially when the job is finished, or is accepted but stranded?

### 007 — [Job Execution Lifecycle](007-job-execution-lifecycle.md#open-questions)

- **Q-007-01:** What should a server answer to `job.start` for a job it no longer wants run (cancelled between accept and start), and how does it reclaim a job that was accepted but never started?
- **Q-007-02:** How does the server close out jobs that were started but never finished: retries exhausted, the process force-exiting after the cancel grace period, the zero `chunks_max_size_bytes` path, a third interrupt signal, or a crash?
- **Q-007-03:** What is the full set of `state` values `GET /jobs/{id}` can return, and are other fields expected in the response?
- **Q-007-04:** Is `job.finish` idempotent?
- **Q-007-05:** Does `stack_error` ever arrive at `PUT /jobs/{id}/finish` (from agent-stack-k8s through `core.JobController`), or is it generated by the server from the stacks API's finish endpoint, as the upstream stacks documentation implies?
- **Q-007-06:** What does the server do with `idempotency_key` on captured errors, given the agent never resends a report?
- **Q-007-07:** Which attributes besides `timeout` does `PUT /jobs/{id}` accept, what value grammar applies (the CLI sends stdin input with its trailing newline), and which statuses signal an unknown attribute or a finished job?
- **Q-007-08:** Must the server honour `ignore_agent_in_dispatches: true` by never dispatching to the agent again, and does it interact with the agent's subsequent disconnect ([BK-AGENT-003](003-agent-lifecycle.md))?
- **Q-007-09:** Does the server use the client-supplied `started_at` and `finished_at`, or its own receive times?
- **Q-007-10:** Which status does `PUT /jobs/{id}/promise_failure` return for a job that does not belong to the token (the client comment says 403), for an out-of-range exit status, and for organizations without the feature (the test models 404)?
- **Q-007-11:** Does a hook or command exit status of exactly 125 reach the agent unchanged, and so get reported as `exit_status: "-1"` with `signal_reason: process_run_error`?

### 008 — [Job Logs](008-job-logs.md#open-questions)

- **Q-008-01:** Is `sequence` or `offset` authoritative on the server, and does the server rely on `sequence` starting at 1?
- **Q-008-02:** What does the server answer for a duplicate or overlapping chunk, for example after a retry where the first attempt succeeded?
- **Q-008-03:** How does the server enforce `log_max_size_bytes`: by rejecting chunks (which status?), truncating, or cancelling the job as the client comment says?
- **Q-008-04:** Is 429 (or any 4xx) used for chunk rate limiting?
- **Q-008-05:** In which job states does the server accept chunks (running, canceling, after a timeout)?
- **Q-008-06:** What is `tracing.propagate_traceparent` meant to do?
- **Q-008-07:** The agent reads OTLP exporter credentials only at registration and has no way to rotate them. Does the control plane re-issue them, for example by forcing re-registration, and do they expire?
- **Q-008-08:** With `otel` policy and no `protocol`, the bootstrap uses gRPC against an endpoint ending in `/v1/traces` or `/v1/logs`. Must the server always send `protocol` when its collector speaks OTLP/HTTP, and how does the gRPC exporter treat the path?
- **Q-008-09:** Is there a server-side maximum for `chunks_max_size_bytes` or for the request body?

### 009 — [Artifacts](009-artifacts.md#open-questions)

- **Q-009-01:** The documentation names `new`, `error`, `finished`, `deleted` and `expired`. Which transitions into `deleted` and `expired` exist, and can `new` or `error` records expire?
- **Q-009-02:** What are the exact matching semantics of `query`: glob dialect, whether `*` crosses `/`, case sensitivity, and whether it matches `path` only?
- **Q-009-03:** When `include_duplicates` is absent, the documentation describes a `400` for an ambiguous exact-path query and "most recent" for a glob. What exactly makes a query ambiguous, which artifact is "most recent" for a path uploaded more than once, and how does `include_retried_jobs` interact with it?
- **Q-009-04:** How should a server treat a repeated batch `id`: return the stored response byte-for-byte, re-sign fresh URLs, or reject a repeat whose `artifacts` differ from the original?
- **Q-009-05:** How does the server decide between single and multipart instructions (size threshold, part count)?
- **Q-009-06:** What `url` does the server return in search results for Buildkite-hosted artifacts: a presigned storage URL or a control-plane redirect?
- **Q-009-07:** The documentation says expired artifacts cannot be downloaded. What happens to records that never receive an update, and to their incomplete multipart uploads (expiry, abort, visibility in other APIs)?
- **Q-009-08:** Which status codes and error bodies does the server use for create failures such as quota exhaustion (the comment cites `403`), an unknown or finished job, or a breached documented limit (per-job count, per-artifact size, cumulative size, rate)?
- **Q-009-09:** Does the server validate or rewrite `upload_destination` and the agent-computed `url` for custom destinations, and does it store SAS-bearing URLs as given?

### 010 — [Dynamic Pipeline Uploads](010-pipeline-uploads.md#open-questions)

- **Q-010-01:** What does the real server return for a repeated POST whose `uuid` it has already accepted, or already applied: 202 with the same `Location`, 200, or an error such as 409/422?
- **Q-010-02:** What distinguishes `rejected` from `failed` on the server (validation versus internal error)?
- **Q-010-03:** Does the real server ever answer 404 on the status route between accepting a change and recording it?
- **Q-010-04:** Does any server still answer the async route with a non-202 2xx (synchronous processing)?
- **Q-010-05:** Where exactly are uploaded steps inserted: directly after the uploading step, or after steps inserted by earlier uploads from the same job?
- **Q-010-06:** What validation happens synchronously (422 on POST) and what asynchronously (`rejected`)?
- **Q-010-07:** Does the server check signatures at upload time (for example, refusing unsigned steps for pipelines that require signing), or only store them for agent-side verification?
- **Q-010-08:** Which statuses does the server use for an upload from a job that has finished, been cancelled, or whose token has expired (401, 403, 404, 422)?
- **Q-010-09:** Does the server guarantee that changes from one job are applied in acceptance order when several uploads overlap (parallel `pipeline upload` invocations in one job)?
- **Q-010-10:** How should a server treat redirects?
- **Q-010-11:** Are any values of `message` meaningful for `pending`, `processing` or `applied`, for example warnings about the uploaded pipeline?

### 011 — [Build Meta-data, Annotations, Steps and Build Control](011-build-metadata-annotations-steps.md#open-questions)

- **Q-011-01:** What key format, key length and value size limits does the server enforce for meta-data, and with what status?
- **Q-011-02:** For `metadata.set_batch`: the maximum number of items, the resolution of duplicate keys within one batch, and the status used for a validation failure.
- **Q-011-03:** What status do `metadata.get`, `metadata.exists` and `metadata.keys` return for an unknown or inaccessible job or build ID, and for the empty-ID path `/jobs//data/...`?
- **Q-011-04:** What may a job token reach?
- **Q-011-05:** Where does `BUILDKITE_METADATA_BUILD_ID` come from?
- **Q-011-06:** What context does the server use when `annotations.create` omits `context`, and does `annotations.remove` with the CLI default `default` address the same annotation?
- **Q-011-07:** Does the server deduplicate `annotations.create` retries?
- **Q-011-08:** What does `annotations.remove` return when no annotation matches the context and scope?
- **Q-011-09:** How does the server resolve `{step_id_or_key}` when `build_id` is absent (`step.export`, `step.update`) or `""` (`step.cancel`)?
- **Q-011-10:** What attributes and `format` values does `step.export` accept, what is returned with no attribute, and what status results when a complex attribute is requested without `--format json`?
- **Q-011-11:** Which attributes does `step.update` accept (help shows `label`, `priority`, `parallelism`, `notify`; upstream documentation lists `label`, `notify`, `priority`), which support `append`, what value formats apply (for example JSON for `notify`), and what happens when `value` is omitted?
- **Q-011-12:** How long does the server remember an `idempotency_uuid` for `step.update`, is it scoped per step, and what does a replay return?
- **Q-011-13:** What do `step.cancel` and `build.cancel` return when the step or build is already finished or already cancelled?
- **Q-011-14:** Where does `BUILDKITE_COMMIT_RESOLVED` come from?

### 012 — [Secrets, OIDC and Repository Credentials](012-secrets-oidc-repository-credentials.md#open-questions)

- **Q-012-01:** Does the server match secret `key` case-insensitively?
- **Q-012-02:** For a secret that exists but is not available to the job's pipeline or cluster, does the server answer 403 or 404, and does it distinguish this from a non-existent key?
- **Q-012-03:** What is `uuid` in the secret response, and is `key` echoed as requested or in canonical case?
- **Q-012-04:** Which issuer, claims, default `sub`, `subject_claim` values, session-tag encoding, default audience and default lifetime does the server use for OIDC tokens? Upstream documentation describes them, but the client does not establish them.
- **Q-012-05:** Which statuses and messages does the server use for invalid `claims`, `aws_session_tags`, `subject_claim` or `lifetime`?
- **Q-012-06:** How does the server match `repo_url` against the pipeline's repository?
- **Q-012-07:** What are the lifetime and scope of tokens returned by `repository.access_token`, and is there server-side rate limiting, given that one call is made per Git authentication?
- **Q-012-08:** Under what conditions does the control plane set `BUILDKITE_USE_REPOSITORY_PROVIDER_GIT_CREDENTIALS` or `BUILDKITE_USE_GITHUB_APP_GIT_CREDENTIALS` in the job environment?
- **Q-012-09:** Must a compatible control plane issue `repository.access_token` credentials that `origin.cursor.com` accepts for the `origin-clonekit` experiment, or is Origin support specific to Buildkite's hosted backend?
- **Q-012-10:** Closed.
- **Q-012-11:** Since `secret get` can request any key at runtime, which policy authorises a key: the job's pipeline and cluster, the step's declared `secrets`, or both?

### 013 — [Cache Registry API](013-cache.md#open-questions)

- **Q-013-01:** What are `upload_instructions` and `download_instructions` (`[]string`), and `multipart`, on create and retrieve?
- **Q-013-02:** When does the server require `e_tags` on commit?
- **Q-013-03:** How is `~` resolved (cluster default registry from the job token?), and what does the server return for a missing registry on `GET /cache_registries/{r}`, create, commit, expire and confirm?
- **Q-013-04:** What does the server do with `platform`, which is sent on create only?
- **Q-013-05:** How are scopes (`pipeline`, `branch`, `build`) derived for save and for the restore search, and how are policy rules (`denied`, `rule`) evaluated?
- **Q-013-06:** What are the fallback search order, the search budget behind `budget_exhausted` / `search_incomplete`, and the meaning of the `incomplete` outcome?
- **Q-013-07:** Does retrieve itself touch retention or `expires_at`, or only confirm?
- **Q-013-08:** Does peek match exactly, or honour `mandatory` like retrieve?
- **Q-013-09:** Are the `BUILDKITE_AGENT_CACHE_REGISTRY` and `BUILDKITE_AGENT_CACHE_STORE_URL` environment variables ever supplied by the server in the job environment, or only by agent hooks and operators?
- **Q-013-10:** Is commit of an already-committed `upload_id` idempotent (200)?
- **Q-013-11:** Do expire and confirm compare the `mandatory` flags of the echoed `cache_key`, or only the `value` sequence?

### 014 — [Error Handling and Reliability](014-error-handling-and-reliability.md#open-questions)

- **Q-014-01:** Is exit code 28 (job locked) reachable from `agent start --acquire-job`?
- **Q-014-02:** Does the upstream server deduplicate replayed log chunks by `sequence`, replayed `annotate` calls with `append: true`, and replayed `start` calls?
- **Q-014-03:** Does the upstream server ever answer chunk uploads with 429?
- **Q-014-04:** How does the upstream server use `Buildkite-Timeout-Milliseconds`, given that the value reflects the context deadline (up to 1 h) rather than the 60 s the client actually waits?
- **Q-014-05:** Does the upstream server deduplicate `register` calls whose response was lost, or rely on reaping agents that never connect?
- **Q-014-06:** What does the upstream server do with captured-error `idempotency_key`, given that the agent never retries the call and generates a new key for each report?
- **Q-014-07:** Does the upstream server send `action` or `message` in non-2xx ping responses, as the stale comment at `agent/agent_worker_ping.go` L206-L209 suggests?
- **Q-014-08:** What does the upstream server do with a job whose `start` failed (accepted, never started, never finished) or whose `finish` exhausted retries?
- **Q-014-09:** When an acquire succeeds on the server but the response is lost, does a repeated acquire by the same agent return the job (2xx) or 422?

### 015 — [Compatibility, Versioning and Capability Matrix](015-compatibility-and-capabilities.md#open-questions)

- **Q-015-01:** Does the server use `features` for anything beyond usage measurement?
- **Q-015-02:** How should a server treat an agent that opens `StreamPings` without having advertised `streaming-pings`?
- **Q-015-03:** What did `StreamPingsResponse` field 1 (`endpoint`) carry, and did any released agent decode it?
- **Q-015-04:** What exact rule does the server use to gate keepalives: presence of `agent_version`, or a version threshold?
- **Q-015-05:** Do production endpoints serve gRPC `StreamPings` over HTTP/1.1 to `--no-http2` agents over TLS, and if not, what do they return?
- **Q-015-06:** `tracing.propagate_traceparent` is decoded but never applied. Is it vestigial, or is client support missing?
- **Q-015-07:** How does the server parse `priority`, a free-form string?
- **Q-015-08:** Which external stacks use `core` at this baseline, and do they send heartbeats, chunks starting at sequence 0, or the `stack_error` signal reason?
- **Q-015-09:** `env-http-proxy` checks only `HTTP_PROXY`/`http_proxy`, but the default endpoint is `https` and therefore governed by `HTTPS_PROXY`. Is the signal meant to say that a proxy is in use for the control plane?
- **Q-015-10:** Must a compatible server also serve v3 agents?
