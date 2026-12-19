# Thresh

Thresh is an independent, serverless CI control plane on AWS that the unmodified Buildkite agent talks to, with one disposable execution environment per job. Start with `docs/architecture.md` for the decisions, `docs/requirements.md` for the numbered requirements, and `docs/specs/README.md` for the agent protocol it implements. Don't edit `docs/specs/`: it is a reviewed artifact.

<!-- gk:begin agents -->
## Landing work

Each unit of work is a skift node, and its number names the branch. Follow these steps exactly:

1. Branch `thresh-<node number>` from a current `main`.
2. Commit small, coherent changes with conventional-commit messages.
3. Run `hk check --all` and the test labels the node names until they pass.
4. Rebase onto `main` and fast-forward `main` to the branch.
5. Never push. Never add a remote.

Acceptance criteria are commands. A node is done when each of its criteria runs and passes, not when the code looks finished.

## Test labels

Specs are Ginkgo and Gomega. Every spec carries a label saying what it needs to run. The foundation defines two, and a repository may define more in its own sections:

- `unit`: never reaches a container runtime;
- `integration`: needs emulators or other real tools.

Run them with `mise run test -- --label unit` (or `integration`).

## Markdown

One paragraph is one line. Don't wrap prose at any column.
<!-- gk:end agents -->

## Layout

`docs/development.md` covers the toolchain, the one-time fetch, the offline rule, how to run each label and how to add a package.

| Package | Purpose |
|---|---|
| `internal/domain` | domain logic |
| `internal/store` | only DynamoDB caller |
| `internal/adapters` | clients for AWS services other than DynamoDB |
| `internal/edge` | `/v3` agent API |
| `internal/api` | native Connect handlers |
| `internal/exec` | execution contract and backends |
| `internal/reactor` | stream event handling |
| `internal/timers` | deadlines |
| `internal/pipeline` | pipeline semantics |
| `internal/scheduler` | scheduling passes and selection policy |
| `internal/creds` | credentials |
| `internal/infra/defs` | AWS resource definitions shared by Compose and future IaC |
| `internal/testsupport` | test labels and helpers shared by every suite |
| `internal/compat` | the protocol compatibility matrix and its completeness check |
| `internal/tools` | development commands run with `go run` |
| `internal/devstack` | starting, stopping and locating local Compose stacks |
| `internal/devroute` | the development submission route under `/dev/v1/` |
| `internal/nativecli` | the `thresh` command tree and MCP server, generated from the native API's surface tables |
| `internal/shim` | local stand-ins for AWS behaviour with no emulator (ADR 0007) |
| `cmd/edge`, `cmd/api`, `cmd/reactor`, `cmd/scheduler`, `cmd/timers` | Lambda entry points |
| `cmd/shim-streams` | the local DynamoDB Streams event-source mapping |
| `cmd/shim-timers` | the local EventBridge Scheduler |
| `cmd/shim-gateway` | the local API Gateway front |
| `cmd/shim-sqs` | the local SQS event-source mapping |
| `cmd/threshctl` | operator and development command line |
| `cmd/thresh-dev` | submits builds to the development route and follows them |
| `cmd/thresh-load` | the load driver, which hosts synthetic agents for the synthetic backend |
| `cmd/thresh` | the native CLI and MCP server |

## Tests

Specs are Ginkgo. Every spec carries one of these labels:

- `unit`: no container runtime;
- `integration`: runs against the emulators in the Compose stack;
- `e2e`: runs the real pinned agent;
- `load`: synthetic agents at scale, run with `mise run test:load` (`docs/load/README.md`);
- `acceptance`, alongside `e2e` or `load`: the demonstrations `mise run acceptance` runs, milestones 2 to 5, the fault scenarios and the load scenarios (`docs/acceptance.md` records the last run);
- `aws`: a deployment in AWS, through the profile `THRESH_AWS_PROFILE` names, under `test/aws`; no task or `hk` step runs it, and it skips without the profile. `smoke`, alongside it, marks the quick checks of a deployment's basic paths; `acceptance`, alongside it, marks Milestone 2 on the EC2 backend and the idle check, which `idle` marks as well (`docs/development.md`, "AWS").

A `unit` spec that checks a document of the repository also carries `docs`, so `go tool ginkgo -r --label-filter='unit && docs'` runs those alone; `internal/tools/citecheck` checks that every figure in `docs/capacity.md`'s analysis carries its source. `internal/tools/capmodel` computes that analysis's tables from `docs/load/report.md`: rerun `go run ./internal/tools/capmodel` after regenerating the report.

Every spec also names the requirement and the protocol operation it covers, with the labels `req:R<n>` (from `docs/requirements.md`) and `op:<operation id>` (from `docs/specs/coverage-manifest.yaml`), for example `Label("unit", "req:R9", "op:job.acquire")`.
