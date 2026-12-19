# Development

## Prerequisites

- [mise](https://mise.jdx.dev), which installs every other tool at its pinned and locked version: Go, buf, hk, golangci-lint and rumdl from the foundation's `.mise/config.toml` and `.mise/mise.lock` (see [The foundation](#the-foundation)), and pkl, the Docker Compose plugin and `gk` from `mise.toml` and `mise.lock`.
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

`fetch` downloads the Go modules and the AWS SDK package the depguard probe imports. It also fetches the pinned `buildkite-agent` release tarballs for both architectures, checked against the SHA-256 sums in `images/agent/VERSIONS`, and the Alpine packages the agent image installs, into `THRESH_CACHE_DIR` (default `${XDG_CACHE_HOME:-$HOME/.cache}/thresh`). It pulls every image `compose.yaml` and `compose.offline.yaml` name, the Lambda emulator image, and the busybox image the container backend's specs run in place of the agent, each by digest. Last, it mirrors the AWS provider `contrib/terraform`'s lock files pin, for `darwin_arm64`, `linux_arm64` and `linux_amd64`, the platforms they lock, into `THRESH_CACHE_DIR/tofu/providers`, and fetches the TFLint AWS ruleset `contrib/terraform/VERSIONS` pins, checked against its SHA-256, for `mise run tf:check`, which formats, validates, tests and lints the Terraform module from them offline (`docs/adr/0009-packaging-and-deployment.md`, "Offline validation"). `tf:check` is an `hk` step for any change under `contrib/terraform/`.

### When Alpine replaces a locked package

Alpine's repositories keep only a package's latest release: when a patched release lands, the old file goes. A machine whose cache already holds the locked packages never notices, but a new one can't fetch them, and `fetch` fails listing each package Alpine removed and added, with its SHA-256. To accept the new set:

1. Run `THRESH_UPDATE_APK_LOCK=1 mise run fetch`. It rewrites `images/agent/APK.lock` for each architecture whose set changed.
2. Check the diff: each change should be a newer release of a locked package (a higher `-rN` or patch version) or a dependency one of them gained. Anything else, such as a package the image didn't install before, needs its own review.
3. Run `mise run image:agent`. The lock is part of the image's content hash, so the image gets a new tag.
4. Run the image's specs (`go tool ginkgo --label-filter='unit || integration' ./images/agent`) and Milestone 4 (`mise run test:e2e -- --label-filter='e2e && milestone:m4'`).
5. Commit `APK.lock`, naming the packages that changed, and add a line to `images/agent/VERSIONS` saying when the lock was refreshed and why.

## The agent image

`mise run image:agent` builds the execution environment image (`images/agent`) for the host architecture from that cache with `docker build --network=none`, tags it `thresh-agent:<agent version>-<content hash>`, and writes the tag to `images/agent/TAG`, which git ignores. `images/agent/VERSIONS` records what the image pins and when it was checked; the `Dockerfile` pins the same values, and a unit spec keeps them in step. `images/agent/APK.lock` pins the Alpine packages by SHA-256 for both architectures: `fetch` leaves an architecture whose cached packages match it alone, fails naming the packages that changed when the repositories serve a different set (below), and `image:agent` refuses a cache that doesn't match it. Fetching the other architecture's packages needs a Docker that can run its containers; without one, `fetch` skips it with a warning.

The image's integration specs reach a stub edge on the host through `host.docker.internal` (mapped with `--add-host host.docker.internal:host-gateway`), which needs Docker 20.10 or later and no firewall rule blocking containers from the host.

## The EC2 environment image

The EC2 backend's environments boot an AMI that EC2 Image Builder builds (`docs/adr/0009-packaging-and-deployment.md`, "The EC2 environment image"). `images/ami/` holds everything the build uses: `VERSIONS`, the pinned Ubuntu 24.04 LTS serial, the architectures the image is built for, the AWS CLI's version and SHA-256 sums, and the agent's version and sums for arm64 and amd64, which a unit spec keeps equal to `images/agent/VERSIONS`; `component.yaml`, the Image Builder component that installs git and podman from Ubuntu and the AWS CLI and the agent for the architecture it runs on, each checked against that architecture's sum, and the boot script; `boot.sh`, which reads the edge's endpoint from the instance's user data, the job from the instance's tags, and the acquisition token from its SSM parameter, trying 18 times, 5 seconds apart, while the control plane tags the parameter for the instance, starts the agent with ADR 0002's flags and the token on fd 3, and powers the instance off when the agent exits; and `thresh-agent.service`, the systemd unit that runs it at boot. Unit specs run `boot.sh` with fakes for the commands it calls and check that the token reaches the agent only on fd 3, in no command line or environment. The fakes stand in for `runuser` too, so that fd 3 survives the real `runuser` is **unverified** until the EC2 backend boots the image (thresh#113). The unit powers the instance off when the service ends however it ends, and the script exits with the agent's status.

The job's user, `buildkite`, has passwordless sudo, as a hosted runner's job does (`docs/security.md`, "Jobs on an EC2 environment"), and runs containers rootless with `podman`. The component installs podman, slirp4netns, uidmap and dbus-user-session from Ubuntu, lets unprivileged processes create user namespaces with every capability by setting `kernel.apparmor_restrict_unprivileged_userns` to 0, which Ubuntu 24.04 sets to 1, gives `buildkite` 65,536 subordinate user and group IDs from 100000, and enables its linger, so its user manager starts at boot and keeps its runtime directory, `/run/user/10001`. The unit waits for that manager, and `boot.sh` gives the agent `XDG_RUNTIME_DIR`. Containers storage is podman's rootless default, under `/home/buildkite/.local/share/containers`, on the root volume the queue's `disk_mib` sizes. The component's validate step runs `podman info` as `buildkite`, requiring rootless mode and the overlay driver. It then imports a one-binary image from a tarball and runs it with podman's default rootless network, so nothing is pulled, and resets the storage so the image ships none. That this works under `runuser` from a systemd unit on the real AMI is **unverified**, as is whether podman finds `buildkite`'s user bus and uses systemd's cgroup manager or falls back to cgroupfs, under which a container's `--memory` and `--cpus` limits may not apply. The first image build with this component shows both.

The component serves either architecture: it installs the agent's tarball and the AWS CLI's zip for the machine it runs on, each checked against that architecture's sum, and fails on any other. Its specs run its agent install step on each architecture with fakes. The environments module builds one pipeline per architecture in `ARCHES`, each with these inputs, and tags each image `thresh:arch`:

| Architecture | Queue `arch` | Base image name, owner Canonical, `099720109477` | Base image `architecture` filter | Component | Build instance type |
|---|---|---|---|---|---|
| arm64 | `arm64` | `ubuntu/images/hvm-ssd-gp3/ubuntu-<UBUNTU_CODENAME>-<UBUNTU_RELEASE>-arm64-server-<UBUNTU_SERIAL>` | `arm64` | `component.yaml`, unchanged for both | `c7g.large` |
| x86_64 | `amd64` | `ubuntu/images/hvm-ssd-gp3/ubuntu-<UBUNTU_CODENAME>-<UBUNTU_RELEASE>-amd64-server-<UBUNTU_SERIAL>` | `x86_64` | `component.yaml`, unchanged for both | `c7i.large` |

That the pinned serial's images resolve by these names in the deployment's Region is **unverified** until the first build.

`mise run image:ami` checks offline all of it: `shellcheck`, the image's unit specs, and `mise run tf:check`, whose `tests/environments.tftest.hcl` renders the component with the boot script and checks the pipeline. The build itself runs in AWS. Terraform writes the rendered component to the deployment's bucket at `images/environment/component.yaml` and creates each component version from that object's `s3://` uri, so the component's size isn't bound by Image Builder's 16,000-character cap on inline data. The root module declares the pipeline when `environment_image` is true; it has no schedule, so it builds only when started, and no test phase, since an instance booted without a job's tags powers itself off. The component's and recipe's versions are the agent's major and minor with a patch derived from their content, so a change to any file in `images/ami/` or to the base image makes new versions beside the old, and the pipeline moves to them; earlier component versions are kept. That Image Builder then deletes the earlier recipe while images built from it remain is **unverified** until the first rebuild in the sandbox. Each pipeline builds on the instance type the table gives, in the Region's default VPC, unless `image_build_instance_types` names others for its architecture:

```bash
aws imagebuilder start-image-pipeline-execution   --image-pipeline-arn "$(tofu -chdir=contrib/terraform/sandbox output -json thresh | jq -r .environment_image.pipelines.arm64.pipeline_arn)"
```

To move to a newer Ubuntu serial, read the image the SSM parameters `/aws/service/canonical/ubuntu/server/24.04/stable/current/<arm64|amd64>/hvm/ebs-gp3/ami-id` name, which is the serial Canonical has published to EC2 (cloud-images.ubuntu.com lists serials earlier), and update `UBUNTU_SERIAL` and `CHECKED` in `images/ami/VERSIONS`. To move to a newer AWS CLI, download both zips and their `.sig` files from `https://awscli.amazonaws.com/awscli-exe-linux-<aarch64|x86_64>-<version>.zip`, check each signature with `gpg --verify` against the key the AWS CLI's install guide prints, and record the version and sums.

## The local stack

`compose.yaml` runs a stand-in for each AWS service Thresh uses, plus a git server with a fixture repository. `docs/adr/0007-local-emulation.md` records which stand-in and why. Every image is pinned by digest, and `hk check` fails on one that isn't.

```bash
mise run dev:up          # start a stack, provision it, record its endpoints
mise run test:integration
mise run dev:down        # remove its containers, networks and volumes
```

`dev:up` starts a Compose project with a new name, using the first `docker-compose` on the `PATH`, which under `mise run` is the version `mise.toml` pins (`compose.offline.yaml` needs Compose 2.24 or later for `!reset`), waits until every service is healthy, creates the table, queues and bucket that `internal/infra/defs` describes (`mise run dev:provision` does that alone: it changes nothing that matches its definition, sets a missing TTL or a drifted queue attribute, and fails on a missing stream or index, which only a new stack fixes), and writes the endpoints to `.thresh/<project>/endpoints.env`. Ports are chosen by Docker on loopback, so stacks never collide. The file uses the AWS SDKs' own variables, `AWS_ENDPOINT_URL_<SERVICE>` with the region and credentials, so `set -a; . .thresh/<project>/endpoints.env` points any SDK client or the AWS CLI at the stack. Every service accepts AWS's documented example key pair, `AKIAIOSFODNN7EXAMPLE`. `THRESH_GIT_URL` is the git daemon's base URL; the fixture is `$THRESH_GIT_URL/fixture.git`.

`mise run dev:seed` loads the operator configuration in `config/dev.yaml` into the current stack's table: one cluster, its four queues, among them `deploy`, whose jobs get workload identity (`docs/security.md`) and with it the cache store, the `thresh-cache` bucket in Moto (`docs/local-limitations.md`), and three pipelines, and the global limits. It runs `threshctl seed`, which creates what is missing and updates what differs, leaving everything else at its version, so running it again changes nothing; it never removes anything. Seeding finds clusters by name, queues by key and pipelines by slug, and sets every field the file has, so it replaces what the native API changed on those, and a cluster the API renamed is created again under the file's name, which its pipelines then fail to move to, since a pipeline's cluster can't change. The task gives each queue the agent image `mise run image:agent` last built, from `images/agent/TAG`, in place of the file's `thresh-agent:local`. `threshctl secret put -cluster default DEPLOY_KEY < value` stores a cluster's secret, and `-pipeline <slug>` a pipeline's; `threshctl secret delete` takes the same flags and removes one. `threshctl dump` writes every item of the table as one JSON object a line, for debugging and for audits such as checking that no item holds a credential. `threshctl capacity` prints the capacity counters, and each pipeline's fair share of a queue as `shares`, by `<queue>/<pipeline>`, with its `environments` and `runnable`, as one JSON object; with `-audit` it recounts them from the environments and jobs (`capacity.Audit`), lists a drifted counter under `drift` and a drifted share under `share_drift`, and exits 1 when any has drifted. `threshctl token` issues a native API token into the table and prints it once, as `thresh-dev bootstrap-token` does. Every `threshctl` command uses the current stack unless `AWS_ENDPOINT_URL_DYNAMODB` names an endpoint; `threshctl -aws <command>` reaches AWS instead, with the AWS SDK's own credentials and Region, as `docs/deployment.md` runs it. Once seeded, the file's global environment limit is the one enforced: the reactor profile's `THRESH_GLOBAL_ENV_LIMIT` only sets the global counter's limit while no operator has set the global limits, and the file uses the same value, 10.

If `dev:up` fails after starting containers, it leaves them for inspection and prints the project name to pass to `dev:down`. A stack started without a name becomes the checkout's current stack, which `dev:down`, `dev:provision` and the integration specs use when `THRESH_PROJECT` is unset. Set `THRESH_PROJECT` to run several named stacks at once, and pass the same name to each command. An integration suite run with no stack at all starts one for itself and removes it when it ends (`internal/testsupport/stack`).

Two runs of `ginkgo` in the same checkout at once collide: it builds each suite's test binary in the package directory. Run concurrent suites from separate worktrees.

### The scheduler shim

Every stack runs `shim-timers`, the stand-in for EventBridge Scheduler (`docs/adr/0007-local-emulation.md`), and `endpoints.env` points `AWS_ENDPOINT_URL_SCHEDULER` at it, so the Scheduler SDK client reaches it with no code of its own. `dev:up` builds it into `.thresh/bin` with the profiles' commands. It keeps its schedules in the stack's `timers` volume, so they survive a restart of its container, and fires each to its SQS target. The functions keep their schedules in the stack's own group, `thresh` (`defs.ScheduleGroup`), which `compose.yaml` gives them, and the gateway shim that runs the api in process, as `THRESH_SCHEDULE_GROUP`, which each requires, and the shim as `SHIM_SCHEDULE_GROUPS`. `THRESH_SCHEDULER_FIRING_DELAY=60s mise run dev:up` makes every schedule fire a minute late, Scheduler's worst case. What it doesn't model is in `docs/local-limitations.md`.

Every stack also runs `shim-gateway`, the stand-in for API Gateway (`docs/adr/0007-local-emulation.md`), and `endpoints.env` gives its address as `THRESH_GATEWAY_URL`, the local custom domain: `/v3` for agents, `/` for unary Connect calls and `/stream` for streaming ones, as `internal/infra/defs/routes` lists. `mise run dev:up -- -profile edge` adds the agent edge, as `LocalReplicas` containers under the Lambda Runtime Interface Emulator, which the shim invokes; without the profile, edge routes answer `500`. `-profile api` adds the `api` function the same way.

### The reactor profile

`mise run dev:up -- -profile reactor` adds the reactor, as `LocalReplicas` containers under the Lambda Runtime Interface Emulator, and `shim-streams`, the stand-in for its event-source mapping (`docs/adr/0007-local-emulation.md`), which feeds them the table's stream. It adds the scheduler too, the same way, and `shim-sqs-scheduler`, an SQS shim feeding it `thresh-scheduling.fifo` with `defs.SchedulingQueue`'s settings: the reactor enqueues a scheduling pass on each event that can change a queue's schedulability, and the scheduler runs it, so without the scheduler no job is reserved. It adds `reactor-events` too, more replicas of the reactor, and `shim-sqs-events`, an SQS shim feeding them `thresh-events.fifo` with `defs.EventLogQueue`'s settings: the reactor publishes each build and job change there, and these replicas write each pipeline's event log, which `WatchEvents` reads (`docs/adr/0003-events-and-deadlines.md` "Event history"). They are replicas of their own because the emulator dies on a second concurrent invocation, which the streams shim's and the events shim's could send one replica. The scheduler caps a pass at the Burst of the backend `THRESH_BACKEND` names, the reactor's, and arms a timer on `thresh-timers` for a queue whose backend's refusal paused it, so a queue paused that way resumes only with the timers profile running. `dev:up` first builds them for Linux into `.thresh/bin`, which `compose.yaml` mounts into their containers, so the profile runs this checkout's code. `docker-compose -p <project> --profile reactor logs shim-streams` shows what the shim reads and discards. `dev:down` removes every profile's services. The containers mount the binaries, so after rebuilding them for a running stack, restart the services with `docker-compose -p <project> --profile reactor restart reactor reactor-events shim-streams shim-sqs-events scheduler shim-sqs-scheduler`. `docker-compose -p <project> --profile '*' exec -T shim-sqs-scheduler /opt/thresh/bin/shim-sqs -invocations` prints how many times an SQS shim has invoked its function. Setting `SHIM_REDELIVER_ONCE=true` in the shim's environment delivers every batch twice, to exercise idempotency.

The reactor runs the provisioner with the in-process fake backend (`THRESH_BACKEND=fake`), since the emulator's containers have no container runtime for the local backend, a global environment limit of 10, and the edge's signing key from the volume the edge profile shares, so the edge verifies the acquisition tokens the reactor signs. Each replica runs its own fake, which knows only the environments that replica provisioned, while the stream hands an environment's teardown to any replica. So the reactor's backend applies every termination itself, after the fake's, and fails the invocation when that fails, so the stream delivers the record again (`cmd/reactor/stack.go`); and an invocation returns only once the fake has reported every event it caused, since Lambda may freeze the process afterwards. Any other event the provisioner fails to apply after its retries is logged and dropped, where a real backend's report arrives again through its own channel: the profile suits development, not a deployment. `cmd/reactor` refuses to start without `THRESH_GLOBAL_ENV_LIMIT`, `THRESH_BACKEND`, `THRESH_EDGE_ENDPOINT`, `THRESH_COMPACTION_QUEUE_URL`, `THRESH_SCHEDULING_QUEUE_URL`, `THRESH_EVENTS_QUEUE_URL`, and the timers queue's `THRESH_TIMERS_QUEUE_URL`, `THRESH_TIMERS_QUEUE_ARN` and `THRESH_TIMERS_ROLE_ARN`, and its `table` in `cmd/reactor/main.go` lists every setting.

The reactor sends each ended job's log compaction to `thresh-log-compaction`, delayed `defs.EdgeTimeout`. Without the compactor profile nothing consumes it, and a job's log stays live. The reactor, the edge and the api keep build graphs too large for their items in the `s3` service's bucket too, addressed by path (`docs/data-model.md`, "build graph"). The edge profile stores large chunks in the `s3` service's bucket, addressed by path (`THRESH_S3_PATH_STYLE=true`). versitygw doesn't implement lifecycle configuration, so provisioning skips the log-chunk expiry there and chunk objects stay until the stack is removed. It keeps artifacts in the same bucket, and the URLs it presigns for them name the endpoint it reaches S3 at, `http://s3:7070`, which environments on the stack's network reach too; `THRESH_ARTIFACT_ENDPOINT_URL` names another when they reach S3 elsewhere. An artifact over `THRESH_ARTIFACT_MULTIPART_THRESHOLD_BYTES` (5 GiB by default) is uploaded in parts of at least `THRESH_ARTIFACT_PART_SIZE_BYTES` (64 MiB), which `compose.yaml` passes to the edge from the environment `dev:up` runs in; the e2e suite sets 16 MiB and 8 MiB, so a 20 MiB file takes the multipart path. Each URL lasts `THRESH_ARTIFACT_URL_EXPIRY_SECONDS`, an hour by default and at most (`docs/security.md`, "Artifact URLs").

### Deadlines and the timers profile

A transition that arms a deadline writes its epoch and due time (`docs/data-model.md`, "timer epoch") only for the kinds whose duration is configured: `THRESH_DEADLINE_<KIND>_SECONDS`, such as `THRESH_DEADLINE_TERMINATION_GRACE_SECONDS`, which `compose.yaml` passes to every function that writes transitions, the edge, api, reactor, scheduler and timers, from the environment `dev:up` runs in. A stack started without them arms the kinds `config.DefaultDeadlines` gives a default, the termination grace, the recovery kinds of ADR 0003 and the job expiry, so a canceled job whose agent never finishes still ends `canceled` with exit `-1`, an abandoned job ends `lost`, and a job no environment acquires within 30 days of its creation ends `expired`, once the timers profile runs; the others stay unarmed. `THRESH_DEADLINE_JOB_EXPIRY_SECONDS` may only shorten the expiry, to no less than 60 (`config.DeadlineBounds`), as an organization may in Buildkite. While any build or environment hasn't ended, the scheduler's activity check keeps the reconciler's schedule, `thresh-reconciler`, every `THRESH_RECONCILE_INTERVAL_SECONDS` (300 by default), and the timers function's pass fires each deadline more than `THRESH_RECONCILE_TOLERANCE_SECONDS` overdue on up to `THRESH_RECONCILE_PAGE_SIZE` items the `due` index lists, and schedules a pass for each queue whose oldest runnable job has waited more than `THRESH_RECONCILE_STARVED_SECONDS` (120 by default). Each pass also deletes the acquisition tokens of ended environments from Moto's Parameter Store, and a check that finds no work arms one final pass, `reconcile-final`, an interval later. The job timeout isn't configured here: it comes from the job's step, else its pipeline's `default_timeout_in_minutes` in the seed file, else the edge's `THRESH_JOB_TIMEOUT_DEFAULT_MINUTES`, cut to the pipeline's `maximum_timeout_in_minutes` and the edge's `THRESH_JOB_TIMEOUT_MAXIMUM_MINUTES`. Neither of the edge's is set by default, so a job whose step and pipeline set no timeout has none, as in Buildkite; the maximum may be at most 225 minutes (`defs.MaxJobTimeout`), so a job that runs past its timeout times out before its environment's lifetime ends it.

The reactor arms a deadline when a record moves its epoch (`internal/reactor/handlers/deadlines.go`): as a delayed message to `thresh-timers`, or as a schedule on `shim-timers`, which sends it to `thresh-timers` when due. `mise run dev:up -- -profile timers` adds the timers function (`cmd/timers`), as `LocalReplicas` containers under the Lambda Runtime Interface Emulator, and `shim-sqs-timers`, feeding it `thresh-timers` with `defs.TimersQueue`'s settings. It hands each fired deadline to its kind's consequence, registered in `cmd/timers`'s `consequences`, while the item is still at the epoch it fired at, and drops it otherwise. Every kind has one: `THRESH_DEADLINE_ENV_LIFETIME_SECONDS` drains an environment that outlives it, whose job is lost once it ends, and `THRESH_DEADLINE_BUILD_LIFETIME_SECONDS` moves a build that outlives it to canceling, which cancels its jobs. The timers function reads a build's graph for that, so it reaches the `s3` service's bucket too. Give every writing function the same durations: a writer without a kind's duration ends a deadline by removing its due time, which drops its timer when it fires, but leaves a Scheduler kind's schedule until then, and doesn't re-arm a deadline the item already holds.

### The compactor profile

`mise run dev:up -- -profile compactor` adds the log compactor, as `LocalReplicas` containers under the Lambda Runtime Interface Emulator, and `shim-sqs-compactor`, an SQS shim (`cmd/shim-sqs`) standing in for its event-source mapping from `thresh-log-compaction` (`docs/adr/0007-local-emulation.md`). The shim long-polls the queue, invokes a replica with each batch as Lambda's SQS event, deletes the messages the function handled and leaves those its response names in `batchItemFailures`, or the whole batch when the function errs, for the queue to deliver again once their visibility timeout passes. Its settings are `defs.LogCompactionQueue`. The compactor reads and writes the same table and bucket as the edge. Run it with the reactor profile, which queues the compactions: a job's log is compacted `defs.EdgeTimeout` after the job ends.

An integration suite that needs a profile's services names the profile to `stack.Use`, which starts any of them the stack it reuses isn't running, building only their commands, and leaves them running. For a profile the stack already runs, it rebuilds the profile's commands and, when a binary changed, stops and recreates the profile's services, so a reused stack runs the checkout's code; Compose stops a shim before the function it invokes, so the shim finishes its invocations in flight rather than leaving their messages invisible for the queue's visibility timeout; the stack's emulators and the services every stack runs are left as they are. Before it uses a stack, and before `Ensure` starts a profile on one, `devstack.CheckDrift` compares each container's `com.docker.compose.config-hash` label with `docker-compose config --hash`, and refuses a stack whose containers were created from other Compose files, naming the services and `mise run dev:down`; it never recreates them, since the stack may hold state its owner wants. A service's definition includes the variables the Compose files interpolate, such as `THRESH_SCHEDULER_FIRING_DELAY`, so `dev:up` records those it was started with in `.thresh/<project>/compose.env`, and every later Compose command for the stack reads them; a value set in the environment still wins. The reactor and compactor profiles act on the stack's `thresh` table, so a spec that writes jobs there and must not see them provisioned or compacted makes a table of its own, as most suites do.

### The synthetic profile

`mise run dev:up -- -profile synthetic` adds `thresh-load`, the load driver (`cmd/thresh-load`), whose environments are synthetic agents: goroutines that speak the real agent protocol to the edge through the gateway shim, and run no job process (`internal/exec/synthetic`, R36). The reactor provisions them through the driver's control API, `THRESH_SYNTHETIC_ENDPOINT`, for any queue whose template names `backend: synthetic`, as `config/dev.yaml`'s `synthetic` queue does, and every other queue on its default backend. A job's command picks what its agent does: `synthetic:normal:30s:2kbps` runs 30 seconds logging 2,000 bytes a second, and the package's `Select` lists the rest, which fail, crash after a phase, stall their heartbeats, finish twice or acquire twice. Run it with the edge, api and reactor profiles, which serve the agents and provision them. The driver reads each environment's acquisition token from moto, as an environment does, and admits environments at `THRESH_LOAD_RATE` a second after a burst of `THRESH_LOAD_BURST`, for every reactor replica together. Without the profile, the reactor's synthetic backend can't reach the driver, logs once that it is retrying, and leaves the `synthetic` queue's environments unprovisioned.

### Offline

`mise run dev:up:offline` starts the same stack with `compose.offline.yaml`, whose network is `internal: true`, so no emulator has an outbound route. Docker publishes no ports from an internal network, so an nginx gateway, on that network and an ordinary one, forwards each loopback port to its service. The gateway is the only container with an outbound route, and it runs nothing but TCP forwarding; a service added to the stack goes on the internal network alone. Endpoints, specs and `dev:down` work as for any stack. Later milestones use this task to prove a feature works with no network.

### Real environments

`go run ./internal/tools/devstack up -containers -profile edge -profile api -profile reactor` adds `compose.containers.yaml`, whose reactor provisions each environment as a container running the agent image (`internal/exec/local`) instead of the in-process fake, so a submitted build runs the real agent. The reactor reaches the container runtime through its socket, `/var/run/docker.sock` or `THRESH_DOCKER_SOCKET`, and runs as one replica, since each replica follows the runtime's events for every environment of the run. An environment joins the stack's network, reaches the edge through the gateway shim, reads its acquisition token from moto and clones from the git daemon, and carries the label `thresh.run_id=<project>`. `dev:down` stops the stack's services, removes the environments with that label, which hold the stack's network, and then the stack. `threshctl seed -image "$(cat images/agent/TAG)"` points the seeded queues on the default backend at the image `mise run image:agent` last built. With `-offline` as well, the network is internal, so an environment has no outbound route either.

## Deployment packages

`mise run package` builds each function in `defs.Functions` for `provided.al2023` on arm64 and writes its deployment package to `.thresh/dist/<function>.zip`, printing each package's SHA-256 hash. `internal/tools/lambdazip` builds with `devstack.BuildFlags`, the flags `dev:up` builds the stack's binaries with, and writes each package with `archive/zip`: one entry, `bootstrap`, deflated, mode `0755` and with no time, so one commit always builds the same bytes (`docs/adr/0009-packaging-and-deployment.md` "Reproducible builds"). `mise run package:check` builds every package twice, recompiling everything the second time, and fails naming any package whose hashes differ.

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

Specs are Ginkgo and Gomega. Each carries one label from `AGENTS.md`, and a task runs each label but `aws`:

| Task | Label | Needs |
|---|---|---|
| `mise run test:unit` | `unit` | nothing; specs call `testsupport.ForbidNetwork` to stay off the network |
| `mise run test:integration` | `integration` | the Compose stack (`mise run dev:up`); the agent image specs and the container backend's token spec need `mise run image:agent` |
| `mise run test:e2e` | `e2e` | the agent image (`mise run image:agent`); it starts its own stack |
| `mise run test:load` | `load` | nothing more; `test/load` starts its own stack |
| none | `aws` | a deployment in AWS and the profile `THRESH_AWS_PROFILE` names; [below](#aws) |

### End to end

The e2e specs live under `test/e2e`, and `mise run test:e2e` runs them from there, with the AWS credential variables unset, so `mise run test:e2e -- --label-filter='req:R1'` selects among them alone. The suite starts its own offline stack with real environments (above) and the timers profile, with a job expiry of 3 minutes, under a `testkit.RunName` project, and removes it when it ends, failed or not, then checks no container, volume or network of the project is left; the volumes hold every emulator's tables, queues and buckets. It submits `test/e2e/testdata`'s pipelines with `thresh-dev`, reads the outcome through the development route, and counts each job's environments from the container runtime's events, which it follows from the start. One pipeline proves the no-route rule: its job passes only if it can open a TCP connection to moto and can't open one to a public address. `test/e2e/recorder` runs on the stack's network, a proxy in front of the gateway shim, behind the fault proxy below, which is the environments' edge. It records where each log chunk an agent uploads falls in the job's log, which shows chunk boundaries split the log's sequences, and each artifact state update an agent sends, which shows which artifacts went up in parts, and it repeats the agent's own `acquire`, `start` and `finish` of any job whose command holds `thresh-e2e-replay`, recording both answers with the job's version around each repeat. It repeats each request at once, while the job's tokens are live; a retry after the job token is revoked is outside what it shows. It also sends two requests with the pinned agent's API client and records their answers, because the agent can't be made to send them on cue: `token.identity` with each registering agent's token, and `dispatch.ping` with the agent token of a job whose command holds `thresh-e2e-ping`, once it has forwarded and repeated the job's finish (`docs/milestones/m4.md`). It also builds `thresh`, which the Milestone 5 specs drive as a command line and as an MCP server over stdio, through a proxy in the spec that can cut every connection to the gateway at once (`docs/milestones/m5.md`).

Milestone 2's scenarios, in `test/e2e/m2_test.go`, run the real pinned agent through Buildkite pipelines in `test/e2e/testdata/m2`, one per scenario. Those with step attributes a submission refuses, such as `matrix`, `parallelism`, `if` and `depends_on`, are sent as one step that uploads the file with `buildkite-agent pipeline upload`. After each scenario, `test/e2e/invariants_test.go` checks that no environment container of the stack is left, that the capacity counters hold no environment and match the items, and that every job of the scenario's builds, and of the builds their trigger steps created, has ended. The edge's `job_timeout_minute_seconds` (`THRESH_JOB_TIMEOUT_MINUTE_SECONDS`) sets how many seconds one minute of a job's timeout lasts, 60 unless set; the suite sets 20, so a job with `timeout_in_minutes: 1` times out after 20 seconds. Run one scenario by its spec text, or all of them by their label:

```bash
mise run test:e2e -- --label-filter='milestone:m2' --focus='parallelism 3'
mise run test:e2e -- --label-filter='e2e && !load'
```

`test/faultproxy` sits in front of the recorder as every environment's edge, and forwards everything unchanged until `test/e2e/faults_test.go` gives it rules through its control API: drop a request, drop the answer after forwarding, delay, send copies at once, or answer an error status, each matched on method and path, for a number of requests or with a probability drawn from a source seeded with the run's random seed. A failure names the seed, which reproduces the draws in their order; which request meets which draw follows the order requests arrive in. The faults specs also kill environment containers, and switch on the streams shim's redelivery of every batch by creating `SHIM_REDELIVER_FILE` in its container, which compose.yaml sets only when the suite does. After each, the shared invariants also check that every request answered with a job's token came from the environment that holds the job. Run them alone, with a failure's seed:

```bash
mise run test:e2e -- --label-filter='faults' --seed=<seed>
```

`internal/testsupport` holds the label constants and the `Req` and `Op` helpers for the `req:R<n>` and `op:<id>` labels.

`go run ./internal/tools/tracereq` reports which specs cover each requirement of `docs/requirements.md` and each operation of `docs/compatibility/matrix.yaml`, by their `req:` and `op:` labels; a label on a container covers the specs inside it (R37). `-o json` prints the report as JSON, and `-q` prints only problems. It fails on a malformed label or one naming an ID that doesn't exist, and `hk` runs it that way on every commit. `mise run trace:strict` also fails while a requirement, or an operation whose disposition is `supported`, has no spec; milestone nodes and the final acceptance run it. tracereq reads labels from the syntax tree, evaluating constants, variables and helpers such as `testsupport.Req`; a label built from something only known at run time, such as a parameter, isn't seen.

### Load

`mise run test:load` runs the specs labelled `load`: the log storage measurement in `internal/store`, which records its figures in ADR 0008, and the load suite in `test/load`. The suite starts its own offline stack with the synthetic profile under a `testkit.RunName` project, runs four scenarios of at least 200 environments each while a monitor checks the capacity counters and every job, writes `docs/load/report.md`, and removes the stack. It takes about 30 minutes; keep the host awake through it, since a host that sleeps leaves the emulators' request signatures expired. `docs/load/README.md` describes the scenarios, the invariants and the measurements. The `unit` run `hk` makes leaves load specs out.

#### Against a deployment in AWS

`THRESH_LOAD_TARGET=aws` points the load suite at a deployment in AWS instead of a stack of its own; unset, or `local`, it runs as above, and nothing else selects AWS, `THRESH_AWS_PROFILE` alone included. It needs the three variables the [AWS](#aws) specs read, and stops at once, naming those unset, without any of them: `THRESH_AWS_PROFILE`, `THRESH_AWS_ENDPOINT` and `THRESH_AWS_TABLE`, which has no default here. As the aws suite does, it unsets every variable that would override the profile and sets `AWS_PROFILE` to it. The deployment's `backend` must be `fake`, since the suite runs every environment's synthetic agent itself: before anything else the suite reads the `THRESH_BACKEND` of the function named `THRESH_AWS_TABLE` with `-reactor` appended, and stops on any other backend; and the profile must read the deployment's `/thresh/env/` parameters with `ssm:GetParameter`, which the deployer policy doesn't grant, so it is one with administrator access to the account. Run it from the checkout's root, with nothing else running on the deployment, since the scenarios saturate its global limit and the audit fails on any environment still counted; `THRESH_LOAD_AWS_JOB_SECONDS`, below, sets how long the scenarios' long jobs run:

```bash
THRESH_LOAD_TARGET=aws THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo --label-filter=load --timeout=3h ./test/load
```

Before it creates anything, the suite reads the account's Lambda concurrency with `GetAccountSettings`, its concurrent executions and those left unreserved, which the report records, since the deployment's functions share what other functions of the account don't reserve; the profile needs `lambda:GetAccountSettings` for it. It checks that the deployment's custom domain answers `GET /` with a `Date` header, which the clock check reads, then bootstraps an operator token with `threshctl -aws token`, and fails unless the deployment lists no live environment and `threshctl -aws capacity` shows every counter at zero: the monitor's reads cover the whole table, so another's work would fail the audit or count towards the run's peak.

It then seeds `test/load/testdata/config.yaml` with `threshctl -aws seed`, with the cluster and every pipeline named after the run and the queues on the deployment's default backend rather than the synthetic one, which only the local stack's load driver serves. It changes nothing the deployment already holds but the global environment limit, which it sets to 200; it keeps the deployment's spending limit, which seeding would otherwise clear. At the end it sets the global limit back to what the deployment reported; a deployment that reported none keeps 200, since a global limit can't be cleared once set, and the report says so.

It submits through the native API's `SubmitBuild` in builds of at most 31 steps, `build.MaxSubmittedSteps`, polls each build's state every 5 seconds, then less often while it doesn't change, down to every 30, and reads logs with `GetLog`. It finds the environments the deployment provisions by listing the live ones of each of its three queues every 3 seconds, and runs a synthetic agent for each booting one on this machine (`test/load/agenthost`), with the token Parameter Store holds, through `test/faultproxy` running here in front of the deployment's `/v3`, so the chaos scenario's 503s apply as they do locally. Every native API and Parameter Store call it makes retries throttling and server errors with backoff for up to 5 minutes, and the report counts each retry. At the end it cancels every build of its pipelines that hasn't ended, those whose submission's answer was lost included, sets the global limit back, deletes the pipelines, queues and cluster it seeded, each step whatever the others did, and revokes its token; the builds, their jobs and environments stay in the table, as any ended build's do. It writes `docs/load/report-aws.md`, never `docs/load/report.md`, naming the deployment by its table's name, which is the Terraform module's `name`, and not its domain.

The monitor's reads are those of the local run, made with `threshctl -aws` against the whole table, not the run's items alone: `capacity -watch` reads every counter by key each 500 ms and scans the table for new counters each 10 seconds; `dump` scans it each 15 seconds while a scenario's builds run, and each 5 seconds for up to 4 minutes as one ends, with `capacity -audit`, which scans it too, each 5 seconds for up to 2 minutes. Two checks read the functions' logs locally, which a deployment keeps in CloudWatch, so AWS mode makes them otherwise, and the report lists both. The burst scenario's quiet once drained waits for 60 seconds in which no environment of the table was live or reserved and every counter stayed at zero, rather than 60 seconds in which the streams and timers shims and the scheduler invoked nothing, whose lines are the functions' logs. The chaos scenario's one environment acting for each job (R9) checks every request about a job an agent sent and was answered below 400 against the environment the job's item names, from the agents' own exchanges, rather than the edge's access lines.

The deployment's fake backend admits environments at its default rate of 2 a second with a burst of 10 (`internal/exec/fake`, `DefaultLimits`), a bucket in each reactor process, and so in each Lambda execution environment the reactor runs in, while the scheduler reserves at most the burst, 10, a pass. At the worst, one execution environment, an environment that lasts `T` seconds lets `2 × T` be held at once, so holding 200 takes `T ≥ 200 / 2 = 100` seconds, and an environment lasts its job's length and the few seconds its agent takes to be found, register and start. AWS mode therefore runs each job of the scenarios that runs for a duration, the 60- and 90-second ones, for at least `THRESH_LOAD_AWS_JOB_SECONDS` seconds, 150 when unset: 50 seconds of margin over the 100. The Fairness scenario's small pipelines' 10-second jobs keep their length. More reactor execution environments admit faster, so the peak comes sooner, not higher than the global limit.

The scenarios hold 200 environments at once, and each running agent sends a log chunk each second, polls its job's state every 5 seconds and heartbeats every 60, the edge's default intervals (`cmd/edge`): about 1.2 requests a second, so about 245 a second at 200 agents, more as jobs start and end. At `docs/capacity.md`'s workload model, 123 concurrent executions across every function at 1,000 environments, that is about 25 at 200, which a new account's Lambda concurrency, lower than the default 1,000, can fall short of; the suite and the agents then retry the throttled requests, and the run slows rather than fails while each still succeeds within its retries. With 150-second jobs the scenarios come to about 94 job-hours, 25 for Saturation, 17 for Burst and drain, 10 for Chaos and 42 for Fairness, so at `docs/capacity.md`'s running cost of about $12.29 for 1,000 job-hours the control plane costs about $1.16 for a run, plus the reads of the table's scans above, which grow with the table. With the fake backend the environments cost nothing. A run takes longer than the local one, hence the `--timeout`; Ginkgo's default of an hour is too short.

### Acceptance

`mise run acceptance` (`test/acceptance.sh`) runs every demonstration `docs/acceptance.md` records, and stops at the first that fails. It brings this checkout's current stack down, and refuses to start while containers of another Thresh stack remain, naming them. Then it runs:

1. the `acceptance` label, which milestones 2 to 5, the fault scenarios and the load scenarios carry. The e2e and load suites each start a stack of their own and remove it.
2. `capmodel`, since the load suite rewrites `docs/load/report.md` and `docs/capacity.md`'s tables are computed from it.
3. the compatibility matrix and open-question specs.
4. `tracereq -strict`.
5. every unit spec, among them the conformance specs the matrix names and the documentation checks, since `hk check --all` runs none.
6. `gk check` and `hk check --all`.

Last, it checks that no container of a Thresh stack or environment is left. A run takes over an hour. To prove it needs no network, run it under the sandbox profile from [the offline rule](#the-offline-rule), with loopback allowed for the stacks' published ports. The rule allowing loopback must come last, or a later deny refuses it too:

```bash
P='(version 1)(allow default)(deny network-outbound (remote ip))(deny network-outbound (remote unix-socket (path-regex #"^/private/var/run/mDNSResponder")))(allow network-outbound (remote ip "localhost:*"))'
sandbox-exec -p "$P" env MISE_OFFLINE=1 mise run acceptance
```

### AWS

The `aws` specs live under `test/aws` and reach a deployment in AWS, such as the sandbox (`docs/deployment.md`). No task runs them, and every task's and `hk`'s label filter leaves them out. They need:

- `THRESH_AWS_PROFILE`, a local AWS profile in the deployment's account whose Region is the deployment's; without it the suite skips. The suite sets `AWS_PROFILE` to it and unsets every variable that would override the profile's credentials or Region, static keys, web identity and container credentials, `AWS_REGION` and `AWS_DEFAULT_REGION` among them, and `AWS_ENDPOINT_URL*`, so neither it nor the `threshctl` it runs can reach anything else.
- `THRESH_AWS_ENDPOINT`, the native API's URL, the deployment's `endpoints.api` output (`tofu -chdir=contrib/terraform/sandbox output -json thresh | jq -r .endpoints.api`). The edge is its `/v3`.
- `THRESH_AWS_TABLE`, the deployment's table, which is its `name`: `thresh-sandbox` when unset.

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> \
  go tool ginkgo -label-filter='aws && smoke' ./test/aws/...
```

The smoke specs, labelled `smoke` as well, run in order and stop at the first that fails. They bootstrap an operator token with `threshctl -aws token`, as `docs/deployment.md` does, and call `ListTokens` with it and without it. They create a cluster, its default queue on the deployment's default backend, and a pipeline, each named by `testkit.RunName`, and submit a build of two synthetic steps (`internal/exec/synthetic`), then wait until the reactor has provisioned an environment for each job, which only it moves to booting. The backend must be `fake`, and on any other they skip, as on the sandbox, whose backend is `ec2`: the specs run each job's synthetic agent themselves, in the suite's process, with the acquisition token the reactor published, read from Parameter Store as an environment reads it. That read needs `ssm:GetParameter` on the deployment's `/thresh/env/` parameters, which `contrib/terraform/deployer-policy.json` doesn't grant, so the profile is one with administrator access to the account. One agent registers against `/v3`, runs its job and pings; the other stops once it has acquired its job, which the accepted-not-started deadline then loses with exit status -1, two minutes later when the deployment's deadlines are the defaults. The run takes two to four minutes. Afterwards they cancel the build if it hasn't ended, delete the pipeline, queue and cluster, and revoke the token; the build, its jobs and environments, and the revoked token's item stay in the table, as any ended build's do.

The `ec2scope` spec, labelled `ec2scope` as well, shows that an EC2 environment's bootstrap identity reads only its own acquisition token (`docs/security.md`, "Acquisition token"). It needs a deployment with `environment_network = true`, whose security group, subnets and `<name>-environment` instance profile it finds by name. It writes two tokens under `/thresh/env/`, launches two `t4g.nano` instances of the newest Amazon Linux 2023 with the deployment's own bootstrap profile and security group, tagged with the run, tags each token with one instance's ARN as the reactor does, and reads from each instance's serial console what it could read: its own token, and `AccessDeniedException` on the other's. It terminates every instance tagged with the run and deletes the tokens whether it passes or not. It takes about two minutes and costs under a cent:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> \
  go tool ginkgo -label-filter='aws && ec2scope' ./test/aws/...
```

The `ec2` spec, labelled `ec2` as well, runs one job on a real EC2 environment. It needs a deployment whose `backend` is `ec2` and an environment image built for the queue's arch, `THRESH_AWS_EC2_ARCH`, `arm64` when unset; `THRESH_AWS_TABLE` names the deployment's table. It bootstraps an operator token, creates a cluster, a queue whose template names the image `latest` with 1 vCPU, 2 GiB and 8 GiB of disk, and a pipeline of the public `steading-ai/workshop` repository on GitHub, each named by `testkit.RunName`, and submits a build of one step that echoes a marker and `uname -m`. It waits up to 15 minutes for the job to finish with exit status 0, stopping at once if the job or its environment ends otherwise, reads the marker and the arch as lines of the job's complete log, and waits for the environment to terminate. With `-v` it prints the launch's timings twice: by the deployment's timestamps, from the environment's creation to the job's start, finish and the environment's end; and by the spec's own polls every two seconds, from the submission to when it first saw the environment launched and registered, the job finished and the environment terminated. Afterwards it removes what it created, revokes the token, and fails if any instance tagged with an environment of the build is still running five minutes on, terminating it. It costs a Spot instance for a few minutes:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo -v -label-filter='aws && ec2' ./test/aws/...
```

The `signing` spec, labelled `signing` as well, signs and attests an image from a job on an EC2 environment with the KMS key `THRESH_AWS_SIGNING_KEY` names, as `docs/signing.md` describes; it skips when the variable is unset. It needs what the `ec2` spec needs, with an amd64 image, and a deployment with workload identity whose job-runner role may sign with the key for the pipeline slug `THRESH_AWS_SIGNING_PIPELINE`, `thresh-signing-spec` when unset, which no pipeline may already have. It creates a cluster with two amd64 queues, one with `workload_identity` and one without, and that pipeline, and submits a build of two steps that run the same script, `test/aws/testdata/sign.sh`: it installs cosign from the URL and SHA-256 `mise.lock` records for `linux-x64`, runs a registry of its own in rootless podman, pushes an image built from scratch, signs and attests it with no transparency log, and verifies both with the key's public key. The job on the first queue must pass and log the verification; the one on the second must fail without a credential endpoint. It cleans up as the `ec2` spec does, and costs two Spot instances for a few minutes:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  THRESH_AWS_SIGNING_KEY=awskms:///<key or alias ARN> \
  go tool ginkgo -v -label-filter='aws && signing' ./test/aws/...
```

The `ingress` spec, labelled `ingress` as well, proves how the deployment's API Gateway delivers requests (`docs/local-limitations.md`). It bootstraps an operator token, creates a cluster, a synthetic queue and a pipeline, and runs one synthetic job whose agent uploads a 1.2 MB log as gzip chunks through `/v3`, then reads the stored log back through the native API and compares it byte for byte. Without a credential it posts to the chunk route: with job ids holding escapes, which the custom domain and the HTTP API each undo once before the edge, so that `%2F` and `%252F` reach it as a real slash and are answered 404, `%25252F` as `%2F` within one segment and is answered 401, `%25` is refused 400 before any invocation, and `%2525` reaches the edge's adapter as a lone `%`, which it refuses 400; with a body over the HTTP API's 10 MB, which the gateway must answer 413; and with a 7 MB body, past Lambda's 6 MB invocation payload, which the gateway must answer 413 without the edge running. Last, it watches the build's events through the `stream` mapping with protobuf encoding. It costs a few Lambda seconds:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo -v -label-filter='aws && ingress' ./test/aws/...
```

The `dataplane` specs, labelled `dataplane` as well, read a deployment and change nothing. They simulate every role of the deployment with IAM's policy simulator (`test/aws/iam_test.go`): each is implicitly denied actions no role holds and actions outside its purpose, and each function is allowed to read its table; a role the deployment lacks, other than a function's, is skipped. They compare the table's stream, indexes and TTL, the reactor's stream mapping and filter, every queue mapping and the high-throughput queues' attributes with `internal/infra/defs`, sign 20 digests with the deployment's signing key and report the latency, and read OIDC discovery and its keys, skipping when the deployment issues no OIDC tokens (`test/aws/dataplane_test.go`). `THRESH_AWS_TABLE` names the deployment, whose resources are named after it. They cost a few API calls:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo -v -label-filter='aws && dataplane' ./test/aws/...
```

The `streaming` spec, labelled `streaming` as well, holds `WatchEvents` open through the deployment's `stream` mapping for six and a half minutes, past the REST API's 5-minute idle timeout. It bootstraps an operator token and creates a cluster and a pipeline that nothing else builds, so the stream stays quiet, then submits one build of a single block step, which needs no agent. The stream must deliver a frame at least every 65 seconds, the build's first event within 15 seconds of its submission, and stay open throughout. With `THRESH_AWS_STREAM_FULL` set, a second spec watches the same pipeline until the server ends the stream, 14 minutes on, and must see it end cleanly with a cursor, and a watch resumed from that cursor repeat none of its events. It then cancels the build and removes what it created; it needs no backend and costs a few Lambda seconds:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo -v -label-filter='aws && streaming' ./test/aws/...
```

The Milestone 2 specs, labelled `acceptance` and `milestone:m2` as well, run the pipelines of `test/e2e/testdata/m2` with the real pinned agent on EC2 environments, through the native API, and assert what the e2e suite's `m2_test.go` asserts locally (`test/aws/acceptance_test.go`). They need what the `ec2` spec needs: a deployment whose `backend` is `ec2`, an environment image for `THRESH_AWS_EC2_ARCH`, and `THRESH_AWS_TABLE` naming it. They bootstrap an operator token, create a cluster, a queue like the `ec2` spec's, a pipeline of the public `steading-ai/workshop` repository and a child pipeline with the steps `test/e2e/testdata/config.yaml` gives `m2-child`, each named by `testkit.RunName`, and submit the twelve builds at once, those whose job runs until the spec acts on it first; trigger.yml triggers the child pipeline in `m2-child`'s place. While they run, the reconciler's schedule must exist. A thresh-dev unblock is `UnblockJob`, a thresh-dev cancel of the build's one job is `CancelBuild`, and a `docker kill` is EC2's `TerminateInstances` on the job's instance, found by its `thresh:env-id` tag. Where `m2_test.go` reads a job's output, these read the job's complete log with `GetLog` and find each line the command printed as a whole line, byte for byte once the agent's framing is gone. The native API shows no signal reason, so the canceled job's isn't checked. Last, every environment of the run must have terminated, by `GetEnvironment` and by EC2, and the queue list no live one. Afterwards they cancel any build that hasn't ended, remove what they created, revoke the token, and fail if any instance tagged with an environment of the run is still running five minutes on, terminating it. The 29 environments run at most the deployment's `global_env_limit` at once, so on a limit of 4 the run takes about half an hour; each is a Spot instance for a few minutes, under $0.25 in all at `c7g.large`'s on-demand price.

The `idle` spec, labelled `acceptance` and `idle` as well, runs last: it removes what the Milestone 2 specs created, so no call of its own invokes a function, waits up to 15 minutes for no instance tagged `thresh:deployment=<THRESH_AWS_TABLE>` to be pending, running, stopping or shutting down and for the reconciler's schedule, `thresh-reconciler` in the account's default schedule group, to be gone, then checks both every minute through a window of `THRESH_AWS_IDLE_MINUTES`, 30 when unset, and prints the window's start and end. No other work may run in the deployment, or in another deployment of the account and Region, through the window. It costs a few EC2 and Scheduler API calls:

```bash
THRESH_AWS_PROFILE=<admin profile> THRESH_AWS_ENDPOINT=https://<domain> THRESH_AWS_TABLE=<name> \
  go tool ginkgo -v -label-filter='aws && acceptance' ./test/aws/...
```

`-label-filter='aws && acceptance && !idle'` runs Milestone 2 alone, and `-label-filter='aws && acceptance && idle'` the idle check alone.

## Workshop and the file proxy

Thresh uses Workshop (`github.com/steading-ai/workshop`, a local-only repository at `~/src/github.com/steading-ai/workshop`) only at tagged versions, through a file-system Go module proxy. `mise.toml` sets:

- `STEADING_GOPROXY_DIR`, the proxy directory, defaulting to `${XDG_CACHE_HOME:-$HOME/.cache}/steading/goproxy`;
- `GOPROXY=file://$STEADING_GOPROXY_DIR,https://proxy.golang.org,off`;
- `GONOSUMDB=github.com/steading-ai/*`.

Workshop's `go tool devtool release-local` tags a release and publishes it into that directory. Thresh then requires the tagged version like any other module. Never use `GOPRIVATE`, `GOFLAGS=-mod=mod`, a `replace` directive or `go.work` to reach Workshop: a change Thresh needs is made in Workshop and released.

`go.mod` requires Workshop at a released version and declares its `devtool` command as a tool, so `go tool devtool` runs here; `mise run build` builds the tools too, so a Workshop version the proxy can't serve fails the build. A spec in `repository_test.go` fails if `go.mod` replaces a `github.com/steading-ai/` module, or if Go would use a workspace: a `go.work` at the root, in a parent directory, or named by `GOWORK`. Like the other specs about the repository rather than the protocol, it carries only the `unit` label.

`mise run fetch` fills the module cache for offline work: its `go mod download` takes Workshop from the file proxy and every other module from `proxy.golang.org`. Run it again after changing `go.mod`.

### Updating Workshop

1. Find the released versions: `cat "$STEADING_GOPROXY_DIR/github.com/steading-ai/workshop/@v/list"`, or `go list -m -versions github.com/steading-ai/workshop`.
2. `go get github.com/steading-ai/workshop@<version>`, which also updates the `devtool` tool.
3. `go mod tidy`.
4. `mise use go:github.com/steading-ai/workshop/foundation/cmd/gk@<version>`, then `gk apply`, and review what it changes (see [The foundation](#the-foundation)).
5. `mise run fetch` (or just `go mod download`) while online, then `mise run build`.

If the proxy lacks the version, Go asks the next entry in `GOPROXY`, `proxy.golang.org`, which never has it: online, `go get` and `go mod download` end at the final `off` entry with `module lookup disabled by GOPROXY=off`, and offline they fail with `lookup proxy.golang.org: no such host`. A `go.mod` edited by hand to an unreleased version fails `mise run build` with a missing `go.sum` entry for `github.com/steading-ai/workshop`. Either way the fix is in Workshop: release the change with `go tool devtool release-local` there (Workshop's `docs/consuming.md`), then retry. Never add a `replace` or a `go.work`.

### The foundation

Thresh adopts Workshop's Steading foundation (Workshop's `docs/foundation.md`): the files every Steading repository shares, which Groundskeeper's `gk`, pinned in `mise.toml`, keeps in line with Workshop's release. `groundskeeper.toml` selects every component and sets Thresh's vars, and `groundskeeper.lock` records what `gk` last wrote. hk's `gk-check` step fails when a managed file drifts.

What `gk` manages, and so must not be edited by hand:

- `.mise/config.toml`, which pins Go, buf, golangci-lint, hk and rumdl at Workshop's versions, and `.mise/mise.lock`, which locks them with the checksums and provenance Workshop's own `mise.lock` holds. `mise.toml` pins only the tools the foundation doesn't, since a pin there would override the foundation's. Pin a tool there with `mise use --path mise.toml`: a bare `mise use` writes into `.mise/config.toml`, which `gk check` then reports. Don't run `mise lock` over the foundation's tools.
- `.mise/tasks/`: `generate`, `check-generated` and `test`, each a `go tool devtool` verb. `go tool devtool test` takes `unit` and `integration` and the labels `devtool.toml`'s `[test]` table adds (`e2e`, `load` and `acceptance`), and runs `unit` specs with an unreachable `DOCKER_HOST`. `mise run test:unit`, `test:integration` and `test:load` run it; `test:e2e` runs Ginkgo itself from `test/e2e`, without AWS credentials, so a `--label-filter` passed after `--` narrows the e2e specs.
- `hk.pkl`. Thresh's own steps (`buf-breaking`, `compose-pins`, `tracereq` and `gk-check`) live in `hk.steps.pkl`. The pre-commit hook's unit specs wait for these as for the foundation's checks.
- `.golangci.base.yml`: revive's default rules, `no-testing-package` (only a `*_suite_test.go` bootstrap or a `fuzz_test.go` imports `testing`) and `store-boundary`. hk and `mise run lint` run golangci-lint with it and then with Thresh's own `.golangci.yml`.
- `buf.gen.yaml` and `third_party/steading/surface/v1/`.
- The sections between `gk:begin` and `gk:end` markers in `AGENTS.md`, `buf.yaml` and `devtool.toml`. Everything outside the markers is Thresh's: `buf.yaml`'s breaking rules and deps, and `devtool.toml`'s `native-docs` generator.

`.editorconfig`, `hk.steps.pkl`, `.golangci.yml`, `.rumdl.toml` and `internal/conformance/` were scaffolded once and are Thresh's to edit. `internal/conformance` runs Workshop's conformance checks as `unit` specs: spec texts are sentences, specs don't write into their package or use fixed ports, and relative links under `docs/` resolve. A spec there also keeps the five landing steps in `AGENTS.md` verbatim.

`store-boundary` allows the DynamoDB SDK in `internal/store` and in the paths `store_sdk_also` names in `groundskeeper.toml`: the adapters, the shims and the reactor's integration specs. These are `.golangci.yml`'s AWS-rule exceptions but the timers integration specs, which use SQS and EventBridge Scheduler and not DynamoDB. A change to a var is a change to `groundskeeper.toml` followed by `gk apply`. To change a managed file itself, change Workshop's foundation and release it. `gk apply` with nothing to do prints `{"changes":0}`.

### The development submission route

The api profile's function serves the development submission route under `/dev/v1/` (`internal/devroute`, `docs/adr/0006-ingress-and-native-api.md`), which `THRESH_DEV_ROUTES=true` enables, with the token `THRESH_DEV_TOKEN` names: `thresh-dev` in `compose.yaml`. `cmd/api` refuses to start with the route where `THRESH_ENV` is `aws`. A submission takes a pipeline of independent command, block and input steps, one job each; anything else is refused with `422` naming the step. `go run ./cmd/thresh-dev submit testdata/one-step.yml` submits a build of the seeded `hello` pipeline (`mise run dev:seed`) and prints its ID, and `status`, `wait` and `logs [-follow]` follow it. `cancel [-reason r] <build|job>` cancels a build, or a job when no build has the ID, and `unblock <job> [-field key=value ...]` unblocks a block or input step's job with its fields' values, which become the build's meta-data. thresh-dev reaches `THRESH_GATEWAY_URL`, or the current stack's, with `THRESH_DEV_TOKEN` or the stack's default. With the reactor profile running too, the build's jobs are released and reserved as any build's are.

## The native API

`proto/thresh/v1` is the native API's contract (`docs/api.md`), and `gen/` is generated from it and committed. `mise run generate` regenerates it with the generators `devtool.toml` lists, from the plugins `go.mod` declares as tools, so it needs no network once modules and `buf.lock`'s googleapis are cached. `hk check` runs `buf lint` with Workshop's conventions plugin, fails when `gen/` is stale (`mise run check-generated`), and fails when a change breaks the API on `main` (`mise run proto:breaking`). `third_party/steading/surface/v1` holds Workshop's surface options at the version `go.mod` requires; after updating Workshop, copy them again from `$(go list -m -f '{{.Dir}}' github.com/steading-ai/workshop)/foundation/files/interfaces/surface/` and regenerate.

The api profile's function serves every procedure through the gateway, behind native API token authentication (`docs/security.md`, "Native API token"). `go run ./cmd/thresh-dev bootstrap-token --scopes operate` writes the first operator token into the current stack's table, or `THRESH_PROJECT`'s, and prints it once (`--scopes read --pipeline <slug>` issues a read token restricted to that pipeline); present it as `Authorization: Bearer <token>`, and issue every other token with `OperatorService.CreateToken`.

## Terraform inputs

`contrib/terraform/defs.json` is the Terraform module's copy of what `internal/infra/defs` declares: the table and its indexes, the buckets, queues, event-source mappings, functions and routes (ADR 0009, "One source of truth"). `internal/tools/tfdefs` writes it as one of `devtool.toml`'s generators, so a change to `defs` needs `mise run generate`, and `mise run check-generated`, an `hk` step, fails until it has run.

## Adding a package

`.golangci.yml` enforces the boundaries in `docs/architecture.md` with depguard:

- only `cmd/` imports `internal/store`, which it wires into the ports the domain declares (`docs/architecture.md` "Layering");
- only `internal/store` and `internal/adapters` import the AWS SDK;
- the shims, `internal/shim` and `cmd/shim-*`, import the AWS SDK too, since they model AWS infrastructure;
- the spec files of `internal/reactor/integration` and `internal/reactor/handlers/integration` import both the store and the AWS SDK, since they test the reactor and its handlers against the real stream, which only the store writes and only the SDK reads; a file there that isn't a spec is held to the rules above;
- the spec files under `internal/domain/*/integration` import the store, since they run the use cases against real items;
- the spec files of `internal/timers/integration` import the AWS SDK, since they read back the schedules and queue messages the timers adapters write;
- only `_test.go` files import `testing`;
- nothing imports testify; assertions are Gomega.
- only `internal/pipeline` imports `github.com/buildkite/go-pipeline`; everything else uses its model.

A new package that needs DynamoDB goes behind `internal/store`; one that needs another AWS service goes in `internal/adapters`. Domain code takes them as interfaces. If a rule refuses an import, move the code rather than widening the rule; the exceptions above are for code that stands in for AWS or tests against it. `mise run lint:probe` proves the store rule and the AWS rule still fire.

Add a row for the package to the layout table in `AGENTS.md`.
