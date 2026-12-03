---
name: buildkite-agent-api-docs
description: Use when creating or updating the Buildkite agent control-plane protocol specifications in docs/specs/ — a fresh specification set from the agent source, or revalidation of the existing set against a newer agent release. Covers the writer/reviewer/audit pipeline, the evidence conventions, and the scripts that check and build the set.
argument-hint: "[new | update [<agent commit or tag>]]"
---

# Buildkite agent control-plane specifications

Produce and maintain an implementation-independent specification of the control-plane API that the Buildkite agent (<https://github.com/buildkite/agent>) talks to, so that a compatible backend can be built without re-investigating the agent's internals. The specifications live in `docs/specs/` of this repository.

This is protocol research only. Do not propose a backend architecture, choose infrastructure, prescribe persistence, write an implementation, create an implementation backlog, or modify the upstream agent. Stay neutral about implementation language, deployment model and prospective consumers. Prioritise correctness, completeness, traceability and clarity over brevity.

## Choose the mode

- **new** — `docs/specs/CONVENTIONS.md` does not exist, or the user asks to start over. Follow [Creating the set](#creating-the-set).
- **update** — the set exists. Its baseline is in `CONVENTIONS.md` and in the `baseline` block of `coverage-manifest.yaml`. The target is the commit or tag the user names, or else the latest release tag. Follow [Updating the set](#updating-the-set).

With no argument, pick the mode from whether the set exists, and say which mode and which target commit you chose before starting.

## Inputs

- **Agent source:** the checkout at `~/src/github.com/buildkite/agent`. It is read-only evidence. Never edit it, and do not move its checked-out commit without asking. To read another commit, `git fetch --tags` and add a detached worktree in the scratchpad (`git worktree add <scratchpad>/agent-<sha> <sha>`), then remove it when done. Resolve the commit with `git rev-parse` and the version with `git describe`.
- **Dependencies:** cite modules at the version the baseline's `go.mod` requires. Their source is in the Go module cache (`~/go/pkg/mod/<module>@<version>`); `go mod download` from the agent worktree fills it. The modules that matter are `github.com/buildkite/roko` (retries), `github.com/buildkite/go-pipeline` (pipeline and signing types), `connectrpc.com/connect` (the streaming client) and `github.com/urfave/cli/v3` (flags).
- **Upstream documentation:** the checkout at `~/src/github.com/buildkite/docs`, cited at a pinned commit. It is supplementary evidence. Give it to reviewers and the auditor, not to writers: writers who start from documentation copy its claims instead of tracing the code.

## Evidence rules

`docs/specs/CONVENTIONS.md` is the contract every writer and reviewer works to. In new mode, write it before spawning anyone; in update mode, read it first and change it only deliberately. It defines the following, and the rules below are the ones that mattered most in practice:

- **Evidence classes.** Every substantive statement is one of: **Client** (verified agent behaviour), **Client (observed in a local experiment)** (agent code run against a local fake server, with the experiment described), **Server (required)** (the client cannot work unless the server does this), **Server (inferred)** (other server behaviours could also satisfy the client; say what the inference rests on), or **Open** (`Q-nnn-nn`, listed again in the document's _Open questions_).
- **RFC 2119 keywords** appear only in Server (required) statements. The test for a MUST: would any other server behaviour also satisfy the client? If yes, it is inferred. The commonest error was a client fact labelled Server (required); split it into the Client fact and the requirement that follows from it.
- **Citations** are inline links pinned to the baseline commit with line ranges, next to the claim. Module citations use the module's tag. Documentation citations use the docs pin and are listed in `sources` as `docs:<path>`. Every cited file is in the frontmatter `sources`, and every `sources` entry is cited.
- **Credentials** use one vocabulary: `registration-token`, `agent-access-token`, `job-access-token`, `none`, `external`. A list is allowed only when different callers of the same operation present different credentials.
- **Coverage fragments.** Each spec owns `docs/specs/coverage/BK-AGENT-nnn.yaml`, one entry per operation. `call_sites` lists direct production callers; callers through a helper, subprocess or the local Job API carry `# via <helper>`. An empty `tests` list carries a comment saying why.
- **Structure.** The only H1 is `# BK-AGENT-nnn: Title` matching the frontmatter title. Sequence and state diagrams are Mermaid. Wire formats are separate from interaction semantics, with field tables and fenced `json` examples.
- **One fact, one owner.** Define each concept in the spec that owns it and link to it elsewhere. Cross-cutting rules have a single authoritative home: retries and backoff in 014, the capability matrix in 015, credentials in 002.
- **Markdown.** One paragraph per line, fenced code names its language, tables only for tabular data.
- **Example values** in `json` blocks are obvious placeholders (`<header>.<claims>.<signature>`, `example-idempotency-key`). Realistic-looking tokens trip the repository's gitleaks pre-commit hook.

## Creating the set

### 1. Survey the surface

Before spawning anyone, map the whole surface yourself so the specs can be cut along the protocol's natural boundaries:

- the exported methods of `api.Client` (`api/*.go`) and of `core.Client`;
- the streaming protocol (`api/proto/*.proto` and the generated connect client);
- every outbound HTTP request outside `api/` (`grep -rn 'http.NewRequest\|\.Do(' --include=*.go`), sorted into control plane, external (storage, OTLP, clone manifests) and local;
- the flags and environment variables of `agent start` and the global flags that change the wire, the experiments (`internal/experiments`), and the `features` list advertised at registration (`clicommand/agent_start.go`, `AgentStartConfig.Features`).

The cut that worked, and that the existing set uses, is in the Cross-references table of `CONVENTIONS.md`: 001 transport, 002 credentials, 003 agent lifecycle, 004 polling dispatch, 005 streaming dispatch, 006 acquisition and the job payload, 007 job execution, 008 logs, 009 artifacts, 010 pipeline uploads, 011 meta-data, annotations and steps, 012 secrets, OIDC and repository credentials, 013 cache, 014 error handling and retries, 015 compatibility and capabilities, 016 open questions and audit, with the README as BK-AGENT-000.

### 2. Write, one subagent per spec

Spawn one writer per spec, in batches of about five; larger bursts failed to spawn. Each brief names:

- the spec ID, title, file name and the operations it owns;
- the conventions file and the baseline commit, and that the agent checkout is read-only;
- the deliverables: the spec, its coverage fragment, Mermaid diagrams that parse, and a status of `draft`;
- that discoveries belonging to another spec are sent to the lead, not written into someone else's file;
- that local experiments (a fake server in the scratchpad driving real agent code) are welcome for behaviour the source leaves ambiguous, labelled as observed;
- that long reports go by `SendMessage` in parts, because idle-notification results are truncated.

Keep a routing file in the scratchpad of the cross-spec discoveries writers report, and forward each one to its owner. Where two writers disagree, settle it from the source yourself and tell both; record the conflict for 016.

### 3. Review, one fresh reviewer per spec

When a draft is done, spawn a fresh `reviewer` subagent that has seen none of the writing. It checks claims against the source and the docs checkout, sends findings ranked wrong > missing > misleading > convention, and edits nothing. The author verifies each finding against the source before applying it and may reject one with evidence; reviewers were wrong several times, so this step matters. The author then sets `status: reviewed`.

### 4. Assemble

Build the manifest and the README operation table with the scripts below. Write the README: how to read the set, the spec table, a protocol overview with one lifecycle sequence diagram, required versus optional parts by mode, the generated operation table, and revalidation steps.

### 5. Audit

Spawn one independent auditor that wrote and reviewed nothing. Its checklist:

1. every outbound request in the agent against the manifest;
2. the generated protocol definitions against the streaming wire tables;
3. every client method's production call sites;
4. every flag, environment variable, experiment and feature string that changes the wire;
5. upstream tests that establish protocol behaviour and are not cited;
6. consistency of facts shared between specs;
7. every spec against the conventions;
8. a sample of Server (required) statements against the any-other-server-behaviour test;
9. neutrality.

Route each finding to the owning author with the same verify-then-apply rule, and record every disposition, including rejections and corrections of the finding itself.

### 6. Open questions, then the last review

Write `016-open-questions.md` last: questions that recur across specs, conflicts settled during authoring, upstream comments that disagree with the code, out-of-scope traffic, evidence gaps, and the audit (method, what was verified, a findings table with outcomes, checks not completed), followed by the generated question index. State every count with how and when it was counted, or a later edit makes it wrong. Then have a fresh reviewer check the README and 016 together, apply its findings, and mark both reviewed.

## Updating the set

1. **Find what moved.** Diff each spec's `sources` from the baseline to the target, following the README's revalidation steps: repository paths with `git diff`, module entries by comparing `go.mod` versions, `docs:` entries against the docs pin. Separately, diff the surface itself: `api.Client` and `core.Client` methods, the proto, outbound requests, flags, experiments and `features`. A new operation is the change a sources diff cannot show.
2. **Plan the work.** List each affected spec with the changes that touch it, and any new operation with the spec that should own it, or a new spec if none fits. Show the user this plan before spawning writers when it adds or splits a spec.
3. **Revise.** Spawn a writer only for each affected spec, briefed with its diff, the old and new commits, and the rule that unaffected text keeps its citations re-pinned but is not rewritten. Re-pin citations in unaffected specs mechanically, after confirming the cited lines are unchanged (`git diff` of that file is empty) or by moving each anchor to the new line numbers.
4. **Review.** A fresh reviewer for every spec whose content changed, as in creation.
5. **Keep identifiers stable.** Never renumber a `Q-nnn-nn` or rename an operation ID. Close a resolved question in place ("**Q-012-10:** Closed. …") instead of deleting it; retire a removed operation by marking its section and fragment removed at the new commit.
6. **Re-baseline.** Update the commit and version in `CONVENTIONS.md`, the manifest baseline, and the frontmatter of every spec, the README and 016 included; move the docs pin if documentation was re-read.
7. **Re-audit the changed scope** with an independent auditor, and add a dated section to 016's audit rather than overwriting the previous one.
8. Run every check below.

## Scripts

The scripts are in `scripts/` next to this file. Run `npm install` there once; Node comes from mise. Each takes the specs directory and exits non-zero on a problem.

| Script | Does |
|--------|------|
| `merge.mjs <specs>` | Rebuilds `coverage-manifest.yaml` from the fragments, with the baseline read from `CONVENTIONS.md`, and validates ids, kinds, credentials and fields. |
| `optable.mjs <specs>` | Prints the README operation table. Paste it over the existing table. |
| `qindex.mjs <specs>` | Prints the open-question index for 016. |
| `lint.mjs <file.md>…` | Parses every Mermaid block with mermaid's own parser under jsdom, with no browser needed. |
| `links.mjs <specs>` | Resolves every relative link and anchor with GitHub's slug rules. |
| `cites.mjs <specs> <agent-checkout>` | Checks pins, files, line ranges, label-versus-anchor and `sources` for agent and module citations. The checkout must be at the baseline commit. |
| `json.mjs <specs>` | Parses every `json` block. |
| `questions.mjs <specs>` | Checks that every listed question is raised in its spec's body and the reverse. |

## Lessons from the first run

- **The audit pays for itself.** It found a template token left in a link, a credential matrix that contradicted the source, overstated MUSTs in five specs and a dozen uncited tests, after every spec had passed its own review.
- **Findings can be wrong.** Of about 30 audit findings, authors corrected three and rejected one with evidence. Always have the owner verify before applying.
- **Behaviour worth re-checking on every update**, because it is easy to misstate:
  - non-2xx ping bodies are never decoded, so a `disconnect` there is ignored;
  - a ping-driven endpoint switch moves only `AgentWorker.apiClient`, while the `core.Client` behind connect, acquire and disconnect keeps the old endpoint;
  - zero intervals panic;
  - `Retry-After` is parsed as `ParseDuration(v+"s")`, and negative values are handled differently per call site;
  - `streaming-pings` is advertised only for the default host;
  - exit 125 is reported as `-1` with `process_run_error`;
  - the upstream comments on ping error bodies and on acquire backoff disagree with the code.
- **Tool friction:**
  - `mmdc` cannot render without a puppeteer config pointing at the installed Chrome, so use `lint.mjs` instead.
  - The mise `yq` shim is broken on darwin-arm64, so read YAML with Node and `js-yaml`.
  - The Write tool turned `<`-style escapes inside JSON into literal characters, so check `json` blocks after writing them.
  - `cd` into the agent checkout in a Bash call moves the session's working directory, so use absolute paths.
