# Development

## Prerequisites

- [mise](https://mise.jdx.dev), which installs every other tool at the versions pinned in `mise.toml`: Go, buf, hk, golangci-lint, pkl, the Docker Compose plugin and rumdl.
- A container runtime: Docker Desktop, or podman with `DOCKER_HOST` pointing at its socket. mise doesn't install it.

```bash
mise install
hk install   # runs the pre-commit checks on every commit
```

## The one-time fetch

Development uses the network once, to fill local caches; everything after that works offline.

```bash
mise run fetch
```

`fetch` downloads the Go modules and the AWS SDK package the depguard probe imports. As the Compose stack and the agent image arrive, it also pulls the container images (by digest) and the pinned `buildkite-agent` release (by version and SHA-256).

## The offline rule

After `mise run fetch`, building, linting and every test label run with no network and no AWS credentials (R34 in `docs/requirements.md`). A step that needs the network belongs in `fetch`, never in a build or a test.

To prove it on macOS, run a command under `sandbox-exec` with outbound network denied:

```bash
P='(version 1)(allow default)(deny network-outbound (remote ip))(deny network-outbound (remote unix-socket (path-regex #"^/private/var/run/mDNSResponder")))'
sandbox-exec -p "$P" env MISE_OFFLINE=1 mise run build
sandbox-exec -p "$P" env MISE_OFFLINE=1 mise run test:unit
```

The profile blocks IP connections and DNS lookups; `MISE_OFFLINE=1` stops mise checking for new versions. On Linux, run the same commands in a container started with `--network none`.

## Tests

Specs are Ginkgo and Gomega. Each carries one label from `AGENTS.md`, and a task runs each label:

| Task | Label | Needs |
|---|---|---|
| `mise run test:unit` | `unit` | nothing; specs call `testsupport.ForbidNetwork` to stay off the network |
| `mise run test:integration` | `integration` | the Compose stack (`mise run dev:up`) |
| `mise run test:e2e` | `e2e` | the Compose stack and the agent image |
| `mise run test:load` | `load` | the Compose stack |

`internal/testsupport` holds the label constants and the `Req` and `Op` helpers for the `req:R<n>` and `op:<id>` labels.

## Workshop and the file proxy

Thresh uses Workshop (`github.com/steading-ai/workshop`, a local-only repository at `~/src/github.com/steading-ai/workshop`) only at tagged versions, through a file-system Go module proxy. `mise.toml` sets:

- `STEADING_GOPROXY_DIR`, the proxy directory, defaulting to `${XDG_CACHE_HOME:-$HOME/.cache}/steading/goproxy`;
- `GOPROXY=file://$STEADING_GOPROXY_DIR,https://proxy.golang.org,off`;
- `GONOSUMDB=github.com/steading-ai/*`.

Workshop's `go tool devtool release-local` tags a release and publishes it into that directory. Thresh then requires the tagged version like any other module. Never use `GOPRIVATE`, `GOFLAGS=-mod=mod`, a `replace` directive or `go.work` to reach Workshop: a change Thresh needs is made in Workshop and released.

## Adding a package

`.golangci.yml` enforces the boundaries in `docs/architecture.md` with depguard:

- only `internal/domain` and `cmd/` import `internal/store`;
- only `internal/store` and `internal/adapters` import the AWS SDK;
- only `_test.go` files import `testing`;
- nothing imports testify; assertions are Gomega.

A new package that needs DynamoDB goes behind `internal/store`; one that needs another AWS service goes in `internal/adapters`. Domain code takes them as interfaces. If a rule refuses an import, move the code rather than widening the rule. `mise run lint:probe` proves the AWS rule still fires.

Add a row for the package to the layout table in `AGENTS.md`.
