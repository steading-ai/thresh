# ADR 0009: Packaging and deployment

Status: accepted

## Context

Thresh runs as six Go Lambda functions, `edge`, `api`, `reactor`, `scheduler`, `timers` and `compactor` (`defs.Functions` in `internal/infra/defs/function.go`), each with its entry point in `cmd/<name>`. They run on the OS-only runtime `provided.al2023` on arm64 (`docs/architecture.md`, "Ingress"). The Compose stack already runs them that way: `dev:up` builds each one for Linux into `.thresh/bin/<fn>` with `CGO_ENABLED=0 -trimpath -buildvcs=false` (`internal/devstack/devstack.go`), and `compose.yaml` mounts the binary as `/var/runtime/bootstrap` in the pinned `public.ecr.aws/lambda/provided` al2023 image ([ADR 0007](0007-local-emulation.md)).

`internal/infra/defs` describes the AWS resources Compose creates, "for Compose and future IaC": the table, its indexes and stream, the store bucket and its expiry rules, the queues, the event-source mappings, the functions and the routes. Nothing deploys Thresh to AWS yet. This ADR decides how the functions are packaged, which infrastructure-as-code tool deploys them, how its inputs stay in step with `defs`, how it is checked under the offline rule (`docs/development.md`), how the roles are kept least-privilege, and how the EC2 backend's machine image is built. The nodes of the deployment epic build what it decides.

The binaries measured for this ADR, built as `dev:up` builds them, are 25 to 41 MB each and compress to 12 to 17 MB with deflate:

| Function | Binary | Deflated |
|---|---|---|
| `edge` | 41.1 MB | 17.3 MB |
| `reactor` | 38.4 MB | 16.5 MB |
| `api` | 36.5 MB | 16.2 MB |
| `compactor` | 31.3 MB | 14.0 MB |
| `scheduler` | 28.0 MB | 13.0 MB |
| `timers` | 24.8 MB | 11.7 MB |

## Decision

### 1. Packaging

Each function is a **.zip archive holding one file, `bootstrap`**, the statically linked binary for `linux/arm64`, deployed to the `provided.al2023` runtime with `arm64` architecture.

The runtime requires an executable named `bootstrap` at the archive's root, and OS-only runtimes run on arm64 as well as x86_64 (<https://docs.aws.amazon.com/lambda/latest/dg/golang-package.html>). A .zip archive may be 50 MB when uploaded through the Lambda API, and its contents 250 MB unzipped, layers included; a larger archive is uploaded through S3, which removes the first limit but not the second (<https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>). The largest archive, the edge's, is 17.3 MB, and its contents 41.1 MB. Lambda keeps up to 300 GB of code per Region (the same page), against Thresh's six archives of under 100 MB together. That Lambda doesn't charge for the code it keeps is **unverified**: the pricing page renders only with JavaScript, and the deployment guide's cost section (thresh#105) verifies it.

The candidates:

1. **A .zip archive uploaded with the function.** It runs the same `bootstrap` the Compose stack mounts, so what the local stack exercises is what AWS runs. Every package is well inside the direct-upload limit.
2. **A container image.** An image may be 10 GB uncompressed (<https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>), and must be in an Amazon ECR repository in the function's Region, though it may be another account's whose repository policy allows it (<https://docs.aws.amazon.com/lambda/latest/dg/images-create.html>). ECR charges $0.10 per GB-month for storage in us-east-1, by the worked example on its pricing page (<https://aws.amazon.com/ecr/pricing/>). Every consumer of the module would first need an ECR repository and a push step in the deployment region, and would pay for the repository's storage while Thresh is idle, against R17.
3. **A .zip archive in S3.** The same archive, which Lambda reads from a bucket instead of the request.

The module takes the archives from a local directory, `.thresh/dist` by default, or from an S3 bucket and key prefix the consumer names, so a release can publish its archives once and a deployment can use them without building. A package that outgrew the direct-upload limit would use the S3 form; none is near it.

**One binary per function, not a multicall binary.** A multicall binary would link all six functions' code into each, about the size of the largest plus the others' own packages, and every function would carry the dependencies of the rest, such as the edge's and the API's HTTP stacks in the reactor. Separate binaries keep each package to its function's code, keep a dependency of one function out of the others' attack surface, and match `cmd/<name>` and Compose one for one.

**Streaming.** ADR 0006 leaves open whether the Go runtime client streams a response behind the REST API's STREAM mode, with two fallbacks: (a) a streaming-aware Runtime API client inside Workshop's `lambdahttp` adapter, and (b) a sidecar adapter in the style of Lambda Web Adapter. Lambda streams responses natively only on its Node.js runtimes; other languages need a custom Runtime API integration or Lambda Web Adapter (<https://docs.aws.amazon.com/lambda/latest/dg/configuration-response-streaming.html>). The streaming spike of this epic (thresh#108) chooses between the fallbacks, not this ADR. Fallback (a) changes nothing here. Fallback (b) would change the `api` function's packaging: the adapter runs beside the handler, so the function would no longer be one `bootstrap` alone, and the reproducibility and size checks below would cover the adapter too. Whether it ships as a layer or inside the archive is **unverified**, and the spike (thresh#108) settles it.

### 2. Reproducible builds

Building the same commit twice must produce byte-identical archives, so the archive's hash changes only when the code does, and a deployment of an unchanged commit updates no function. Lambda records a function's `CodeSha256`, the SHA-256 hash of its deployment package (<https://docs.aws.amazon.com/lambda/latest/api/API_FunctionConfiguration.html>). The AWS provider's `code_sha256` argument is that hash, base64-encoded, and its `source_code_hash` is a record the provider keeps itself, which isn't compared with Lambda's and misses changes made outside it (<https://github.com/hashicorp/terraform-provider-aws/blob/main/website/docs/r/lambda_function.html.markdown>). The module sets `code_sha256` to `filebase64sha256` of each archive and leaves `source_code_hash` unset, so the hash it compares is the one Lambda reports.

The binary is built with:

- the Go toolchain `go.mod` pins, so every build uses one compiler;
- `CGO_ENABLED=0 GOOS=linux GOARCH=arm64`, so the binary links no C library and is the same on any host;
- `-trimpath`, which removes the build host's file system paths;
- `-buildvcs=false`, which leaves out the working tree's revision and dirty flag, so an uncommitted file that doesn't change the code doesn't change the binary;
- `-ldflags='-s -w'`, which drops the symbol table and the DWARF debugging data, for a smaller archive; a deployed function is never run under a debugger;
- `-tags lambda.norpc`, which leaves out the RPC mode `aws-lambda-go` kept for the deprecated `go1.x` runtime; AWS's build instructions use it and call it optional (<https://docs.aws.amazon.com/lambda/latest/dg/golang-package.html>).

The Go team states that "a reproducible build is as simple as compiling with CGO_ENABLED=0 go build -trimpath" (<https://go.dev/blog/rebuild>), and `-buildvcs=false` always omits the version-control stamp (<https://pkg.go.dev/cmd/go>), so these flags make the binary a function of the commit and the toolchain alone. The archive's deflated bytes depend on the toolchain's `compress/flate` too, which the same pin fixes. thresh#100's acceptance criterion, two builds with identical hashes, checks it.

The archive is written by a Go tool under `internal/tools`, with `archive/zip`, not the `zip` command, whose output depends on its version and on the host's file metadata. It holds one entry, `bootstrap`, deflated, with Unix mode `0755`, as the runtime needs (<https://docs.aws.amazon.com/lambda/latest/dg/golang-package.html>), and no modification time: `archive/zip` writes none unless the header sets one. So nothing of the build host reaches the archive. HashiCorp's own `archive_file` makes its archives stable the same way, zeroing the times and fixing the modes (<https://github.com/hashicorp/terraform-provider-archive/blob/main/internal/provider/zip_archiver.go>). `mise run package` builds every function in `defs.Functions` this way into `.thresh/dist/<fn>.zip` (thresh#100).

`dev:up` builds the Compose stack's binaries with only `-trimpath` and `-buildvcs=false` today (`internal/devstack/devstack.go`). thresh#100 gives it the same flags and tags as the packages, so the local stack runs the code AWS runs, built the same way. The architecture still differs where the host's does: a Compose stack on an x86-64 host runs x86-64 containers, so its binaries are built for the host, not for arm64.

### 3. Tool and providers

Thresh deploys with **OpenTofu**, pinned in `mise.toml` at its latest stable release, as every tool is (`docs/development.md`), with the AWS provider pinned in the module's `required_providers` and locked, with its checksums, in `.terraform.lock.hcl`.

At the time of writing, the latest releases are OpenTofu v1.13.11 (<https://github.com/opentofu/opentofu/releases/tag/v1.13.11>), Terraform v1.17.3 (<https://github.com/hashicorp/terraform/releases/tag/v1.17.3>) and the AWS provider v6.75.0 (<https://github.com/hashicorp/terraform-provider-aws/releases/tag/v6.75.0>), which OpenTofu's registry serves too. OpenTofu verifies a provider's signature when it installs one from its registry, but skips the check for a provider the registry holds no key for unless `OPENTOFU_ENFORCE_GPG_VALIDATION=true` (<https://opentofu.org/docs/cli/plugins/signing/>); every task that installs providers sets it, so an unsigned provider fails rather than installs.

OpenTofu is chosen over Terraform for its licence: it is MPL 2.0 (<https://github.com/opentofu/opentofu/blob/main/LICENSE>), where Terraform from 1.6.0 is under the Business Source License (<https://github.com/hashicorp/terraform/blob/main/LICENSE>), and a module Thresh publishes shouldn't require its consumers to accept a licence that restricts competing use. The module uses only the language both tools share, so a consumer on Terraform can apply it, but only OpenTofu is tested.

`tofu` and `tflint` are installed by mise like every other tool, so `mise.lock` records each one's checksum and the provenance its release offers, as it does for the tools already pinned; a tool whose release offers no signature or attestation is recorded as such, as `images/agent/VERSIONS` records the agent's. TFLint installs its AWS ruleset as a plugin it downloads itself, so the plugin's version and the SHA-256 of its release asset for each platform are pinned in `contrib/terraform/VERSIONS`, checked against the release's published checksums when pinned, and `mise run fetch` downloads it into the plugin directory and verifies the sums.

The providers are `hashicorp/aws`, for every resource, and `hashicorp/archive` only if a resource needs an archive the build doesn't make; none does, since `mise run package` makes the function archives. The lock file records the provider's hashes for `darwin_arm64`, `linux_arm64` and `linux_amd64`, so it verifies on every platform a developer or a deployment uses. A provider installed from a mirror records only the current platform's checksums (<https://opentofu.org/docs/language/files/dependency-lock/>), so a provider upgrade rewrites the lock file with `tofu providers lock` for all three platforms, from the registry, with the network, as `mise run fetch` does.

### 4. Layout

The module lives in **`contrib/terraform/`**, outside the Go module's packages, as deployment code a consumer may copy or call:

```text
contrib/terraform/
  versions.tf           required_version, required_providers
  variables.tf          the consumer's inputs
  outputs.tf            what a consumer reads back
  main.tf               the submodules, wired together
  defs.json             generated from internal/infra/defs; never edited
  policies/<fn>.json    each function's IAM policy, as a template
  modules/
    data/               table, bucket, queues, KMS key, SSM paths, Scheduler group
    functions/          functions, roles, log groups, event-source mappings
    ingress/            HTTP API, REST STREAM API, custom domain, certificate
    environments/       the EC2 backend's launch template, instance profile, image pipeline
  sandbox/              the root configuration the epic's sandbox deploys
```

`contrib/terraform/` is the root module a consumer calls. The submodules are its internal structure, not separate interfaces, and are called only by it. `sandbox/` is a root configuration that calls the module with the sandbox's values and holds its backend block; a consumer writes their own.

The consumer's inputs:

- `name`, prefixing every resource, so two deployments share an account without colliding;
- the packages: `package_dir`, or `package_s3_bucket` and `package_s3_prefix`;
- `domain_name` and the Route 53 `zone_id` its records go in, from which the module requests and validates the certificate;
- the deployment's configuration that the functions read at start: the global environment limit, the deadlines (`THRESH_DEADLINE_<KIND>_SECONDS`) and `log_retention_days`;
- the EC2 backend's network: `subnet_ids` and `security_group_ids`, and the AMI the image pipeline built, or one the consumer names;
- `tags`, applied to every resource that takes tags, beside `thresh:deployment`, which is `name`, so anything a deployment left behind can be found. The module sets them on each resource rather than through the provider's default tags, because a module can't configure its caller's provider.

Its outputs are the endpoint URL, the table and bucket names, the queue URLs, the function names and the role ARNs, which the smoke tests and the runbook read.

### 5. State

The module declares no backend. Where state lives, and how it is locked, is the consumer's choice, made in their root configuration. Nothing in the module reads remote state, so it works with any backend.

The sandbox's root configuration uses the `s3` backend, in a bucket in the sandbox account with versioning on, and S3's own lock file for locking, so it needs no DynamoDB lock table. That OpenTofu's `s3` backend locks with a lock file in the state bucket, with no DynamoDB table, at the pinned release, is **unverified**; the sandbox deployment (thresh#107) verifies it before relying on it, and otherwise adds the table.

### 6. One source of truth

What `internal/infra/defs` declares is generated, never copied. A generator registered in `devtool.toml` writes **`contrib/terraform/defs.json`** from `defs`: the table's keys, indexes, stream view and TTL attribute; the items' key shapes the stream filter matches; the bucket and its expiry rules; every queue, with its FIFO, throughput, visibility and dead-letter settings; every event-source mapping, with its batching, parallelization, retries, filter and on-failure destination; the functions, with the timeouts Thresh's code depends on, which the module sets alongside the rest; and the routes. The module reads it with `jsondecode(file("${path.module}/defs.json"))` into locals.

JSON, not a `.tfvars` file, because these aren't the consumer's inputs: a variable could be overridden, and a queue setting that differs from what the code assumes is a bug, not a choice. The generator writes sorted keys and fixed indentation, so the output is deterministic. `go tool devtool check-generated`, already an `hk` step, fails when the committed file differs from what the generator produces (thresh#101).

Terraform owns what Compose doesn't need: IAM, the domain and certificate, log groups, alarms and the EC2 backend's infrastructure. The stream filter is the one setting both sides apply, the streams shim locally and the event-source mapping on AWS; both read it from `defs.ReactorStream`, the shim through its environment and the module through `defs.json`.

### 7. Offline validation

`mise run fetch` mirrors the locked providers, for the platforms the lock file names, into `THRESH_CACHE_DIR` with `tofu providers mirror`, and fetches the linter's ruleset plugin there too. `mise run tf:check` then runs with a CLI configuration whose only installation method is that filesystem mirror:

1. `tofu fmt -check -recursive contrib/terraform`;
2. `tofu init -backend=false` in the module and in `sandbox/`, which installs the providers from the mirror and verifies them against the lock file;
3. `tofu validate` in both;
4. `tflint` with the AWS ruleset, which checks what `validate` can't, such as an invalid instance type or a runtime name;
5. `tofu test` with a mocked AWS provider, which applies the module without AWS and checks that every table, bucket and queue in `defs.json` has its resource, keyed, named and configured as `defs` declares it (`contrib/terraform/tests/`);
6. the Go unit specs over `contrib/terraform`'s IAM policies (below).

`tofu providers mirror` copies the configuration's providers into a local directory (<https://opentofu.org/docs/cli/commands/providers/mirror/>), and a CLI configuration's `provider_installation` block with only a `filesystem_mirror` installs from it alone (<https://opentofu.org/docs/cli/config/config-file/>). `tofu validate` checks the configuration "referring only to the configuration and not accessing any remote services", once `tofu init -backend=false` has installed its providers (<https://opentofu.org/docs/cli/commands/validate/>). TFLint v0.66.0 and its AWS ruleset v0.50.0 are the latest releases (<https://github.com/terraform-linters/tflint/releases/tag/v0.66.0>, <https://github.com/terraform-linters/tflint-ruleset-aws/releases/tag/v0.50.0>); TFLint is a third-party linter, not part of OpenTofu.

None of these needs AWS credentials or the network, so `tf:check` runs under the offline rule and joins `hk check --all`. `plan` and `apply` need an account and run only against the sandbox, after the epic's account gate (thresh#106).

### 8. IAM

Each function has its own execution role, whose policy allows only the calls its code makes. `docs/security.md` "Function permissions" is the complete list: every action of every role, with DynamoDB's, the log group's and the event-source mappings', each derived from the calls the function makes through `internal/store` and `internal/adapters`. Each role also carries the permissions to write its own log group, and the event-source mappings' read permissions on its sources. An execution role is the IAM role that grants a function its access to AWS services (<https://docs.aws.amazon.com/lambda/latest/dg/lambda-intro-execution-role.html>).

A feature the deployment may leave off has its own `policies/<fn>.<feature>.json`, which the module adds only when the feature is on (the edge's `edge.oidc` and `edge.workload`). Each policy is a JSON template in `contrib/terraform/policies/<fn>.json`, which the module fills with `templatefile` from the resources' ARNs, rather than an `aws_iam_policy_document` data source, so a Go unit spec can read it offline without evaluating HCL. The spec fails on:

- an `Action` of `*`, or a service-wide `<service>:*`;
- a `Resource` of `*`, except for an action AWS doesn't scope to a resource, which the spec's allowlist names with the AWS docs URL that says so;
- an action `docs/security.md` lists for a policy that the policy lacks, or one the policy has that the section doesn't list;
- a Sid repeated within a policy.

DynamoDB access is to the one table and its indexes, by ARN. A `dynamodb:LeadingKeys` condition limits a role to items whose partition keys it names (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html>), but every function legitimately reads and writes items across many kinds of partition, so it would add little and is left out.

### 9. The EC2 environment image

The EC2 backend's environments boot an AMI holding the pinned `buildkite-agent` and the boot script ADR 0002 "Agent bootstrap" describes (thresh#112). The AMI is built by **EC2 Image Builder**, defined in the `environments` submodule: a recipe on Canonical's Ubuntu 24.04 LTS image of each architecture `images/ami/VERSIONS` lists, arm64 and x86_64, and one component that installs git and rootless podman from Ubuntu, the AWS CLI and the agent from the release archives `images/ami/VERSIONS` and `images/agent/VERSIONS` pin for the architecture it runs on, each checked against the SHA-256 sum recorded, and the boot script. Image Builder is AWS's managed service for building and distributing machine images (<https://docs.aws.amazon.com/imagebuilder/latest/userguide/what-is-image-builder.html>).

The base is Ubuntu 24.04 LTS. Jobs build and run containers with podman, as containerfiles' do, and Amazon Linux 2023 packages no podman (<https://docs.aws.amazon.com/linux/al2023/release-notes/all-packages-AL2023.12.md>). Fedora, which packages podman and which the project's owner prefers, was looked at first, but Image Builder supports no Fedora release, and Ubuntu 24.04 is one it supports, whose AMIs Canonical publishes with the SSM agent Image Builder drives (<https://docs.aws.amazon.com/imagebuilder/latest/userguide/what-is-image-builder.html>, "Supported operating systems"). It is also the system GitHub's `ubuntu-24.04` hosted runner runs, so a job that runs there finds the same packages here, and it is supported until 2029, so the base doesn't move every six months. Podman from upstream static builds would keep Amazon Linux but put a third party's binaries in every environment; docker from Amazon Linux would make every podman job change.

The base is pinned, not "latest": the Ubuntu serial the recipe builds on is recorded beside the agent's pins, in `images/ami/VERSIONS`, with the date it was checked, as `images/agent/VERSIONS` records Alpine's, and the recipe resolves that serial's image by name, owned by Canonical, in the deployment's Region (<https://documentation.ubuntu.com/aws/aws-how-to/instances/find-ubuntu-images/>). The public SSM parameter `/aws/service/canonical/ubuntu/server/24.04/stable/current/<arch>/hvm/ebs-gp3/ami-id` names the newest serial, so it is what a pin update reads, not what a build uses. The AWS CLI, which Ubuntu doesn't ship and `boot.sh` reads the acquisition token with, is pinned by version and per-architecture SHA-256 sums, recorded after its zips' signatures were checked against the AWS CLI team's published key. The agent's version and SHA-256 sums are shared with `images/agent/VERSIONS`, and a unit spec keeps them equal (thresh#112).

Image Builder over Packer: it is AWS's own service, declared in the same module with the same provider, and needs no further tool. It charges nothing beyond the resources a build uses (`docs/deployment.md`, "Expected cost"). The component's document and the boot script are files in the repository, so a unit spec keeps the component's pins equal to `images/agent/VERSIONS`, as the container image's are, and `shellcheck` and specs check the boot script offline. Only the build itself needs AWS.

The pipeline's AMI ID is a module output, and is also written to an SSM parameter, `/<name>/environment-image/<agent version>`; whether Image Builder's distribution writes the parameter itself or the module does is **unverified**, and the EC2 backend node (thresh#113) settles it. Nothing gives a queue an AMI on its own. An operator creating an EC2 queue through the native API sets its template's `Image` to the AMI ID the module output or the parameter gives, and the template holds that ID itself, not the parameter's name. So the environments a queue launches don't change until an operator changes its template: a new image is adopted deliberately, queue by queue, and a queue's environments are reproducible.

### 10. Out of scope

- **Multi-region and multi-account deployments.** The module deploys into one account and one region, the provider's. Running it twice, under two names or in two regions, is possible, but nothing coordinates the deployments.
- **A release pipeline.** There is no CI (`hk check --all` is the whole check), so publishing archives to S3 for others is a later decision; the module only accepts them.
- **Function versions, aliases and gradual deployment.** A deployment updates `$LATEST`. Provisioned concurrency and SnapStart are out too, the first because it costs money while idle (R17), the second because it supports no OS-only runtime (<https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html>).
- **Functions in a VPC.** The functions reach only AWS service endpoints, so they need no VPC. The EC2 environments run in the subnets the consumer names.
- **Alarms beyond the log compaction dead-letter queue's**, which ADR 0008 requires, and dashboards.
- **Backups beyond DynamoDB's point-in-time recovery.** The module turns point-in-time recovery on unless a consumer turns it off; that is the module's default, not DynamoDB's.

## Consequences

- What the local stack runs and what AWS runs are the same binaries but for the architecture, so the gap between local and deployed behaviour is the runtime and the services, which `docs/local-limitations.md` tracks, not the build.
- A deployment of an unchanged commit changes no function, and a diff of `source_code_hash` shows which functions a commit changed.
- A queue setting, timeout or route changed in `defs` reaches Compose and Terraform from one edit, and a stale `defs.json` fails `hk check --all`.
- `tf:check` adds OpenTofu, `tflint` and a provider mirror to `mise run fetch`'s download, a few hundred megabytes, so that the deployment code is checked offline like the rest.
- Deploying needs only OpenTofu, AWS credentials and `mise run package`; no container registry, Docker daemon or image push.
- The streaming spike may change the `api` function's package, as section 1 says.

## Alternatives rejected

- **Container images for the functions.** Rejected for the repository every consumer would need, its idle storage cost, and the push step, for no gain: the binaries are well inside the archive limits and need nothing an image would add.
- **A multicall binary.** Rejected in section 1: each function would carry every other's code.
- **Terraform.** The same language, under a licence a published module shouldn't impose; consumers may still apply the module with it.
- **AWS CDK or CloudFormation.** CDK needs a second language runtime beside Go. Plain CloudFormation templates would avoid that, but would need their own linter and offline checks, where OpenTofu's `validate`, TFLint and a provider mirror are covered in section 7.
- **Copying `defs` into Terraform variables by hand.** Rejected for drift: a visibility timeout or a filter that differs between Compose and AWS would pass every local test.
- **`.tfvars` for the generated values.** Rejected in section 6: they'd be overridable.
- **`aws_iam_policy_document` for the policies.** It reads well, but it is a data source: its JSON exists only once OpenTofu evaluates it with the AWS provider, so a check would need a plan, and a plan needs credentials. A JSON template is data a Go spec reads directly.
- **Packer for the AMI.** A second tool to pin, mirror and learn, where Image Builder is part of the provider the module already uses.
