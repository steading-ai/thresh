# ADR 0007: Local emulation

Status: accepted

## Context

Thresh's first milestone is the whole system running under Docker Compose with no AWS credentials and no connection to AWS. It runs the same handlers and the same AWS SDK clients against emulators, and is not a second, local-only implementation (R34). What emulation can't validate is listed in `docs/local-limitations.md` (R35). `docs/architecture.md` decision 10 outlines the stack; this ADR fixes the emulators, the three shims Thresh owns, how every artifact is pinned, and the offline rule.

The facts it rests on, checked on 2026-12-03:

| Fact | Source |
|---|---|
| Since 23 March 2026 LocalStack ships one image that requires an auth token, "including for CI usage" | <https://blog.localstack.cloud/localstack-single-image-next-steps/> |
| MinIO's repository was archived on 25 April 2026 and is "no longer maintained"; it is AGPL-3.0 | <https://github.com/minio/minio> |
| ExtendDB is an Apache-2.0 adapter serving the DynamoDB API from SQLite or another backend; its dev image `extenddb/extenddb-dev` needs no external database; the dev build skips the SigV4 check | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ExtendDB.html>, <https://github.com/ExtendDB/extenddb> |
| ExtendDB sweeps expired items every 60 seconds, gives each stream four shards by partition-key hash, and answers `TransactionConflictException` while a `TransactWriteItems` holds an item | <https://github.com/ExtendDB/extenddb/blob/main/docs/differences-from-dynamodb.md> |
| DynamoDB Local 3.3.2 never throws `TransactionConflictException`, ignores provisioned throughput, and its stream shards "are ephemeral" | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html> |
| ElasticMQ v1.7.1 is the latest stable release (v2.0.0-rc1 is a candidate); it supports FIFO queues, delayed delivery and dead-letter queues, and its release notes treat the SQS JSON protocol as supported | <https://github.com/softwaremill/elasticmq>, <https://github.com/softwaremill/elasticmq/releases> |
| Moto 5.2.6 runs as a server; its STS accepts any role, and its EventBridge Scheduler stores schedules but never fires them | <https://docs.getmoto.org/en/latest/docs/server_mode.html> |
| The Lambda Runtime Interface Emulator "does _not_ emulate Lambda's orchestration, or security and authentication configurations" | <https://github.com/aws/aws-lambda-runtime-interface-emulator> |

## Stack

Every service in `compose.yaml` stands in for one AWS service and is reached only through the real AWS SDK client with an endpoint override.

| AWS service | Local stand-in | Why |
|---|---|---|
| DynamoDB and DynamoDB Streams | ExtendDB, `extenddb/extenddb-dev` | it raises transaction conflicts, which Thresh's conditional writes must handle, deletes expired items within a minute, and gives streams more than one shard, so per-shard ordering is exercised; DynamoDB Local never raises transaction conflicts and documents its shards as ephemeral |
| SQS, standard and FIFO | ElasticMQ v1.7.1 | FIFO with message groups and deduplication, delay, visibility timeout and dead-letter queues, as ADR 0003 uses them |
| S3 | Decided by `thresh#15`, the spike that runs the real agent's artifact uploader against the candidates | the agent's presigned uploads must work unmodified |
| STS and SSM | Moto 5.2.6 | credential vending (`docs/security.md`, ADR 0004) and parameter reads go through real clients |
| a git host | `git daemon` in a container, serving bare repositories read-only | jobs check out code, and the agent's checkout runs unmodified |

DynamoDB Local remains the fallback if ExtendDB fails a store spec that DynamoDB Local passes. Switching is a change to `compose.yaml` and nothing else, and the switch records which limitations it adds.

ElasticMQ's JSON protocol, which the AWS SDK for Go v2 uses for SQS, is not documented in its README. Until an integration spec exercises each SQS operation Thresh calls (`SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, and the FIFO and DLQ attributes), ElasticMQ's fidelity for them is **unverified**; `thresh#16` carries that criterion.

Each Lambda binary runs in its own container under the Lambda Runtime Interface Emulator, started through the same `lambda.Start` entry point it uses on AWS, and the shims invoke it through the emulator's invoke endpoint. The only exception is the one `thresh#43` may need for streaming, below.

The emulator runs one invocation at a time, as a Lambda execution environment does; whether it queues or refuses a concurrent request is **unverified**. AWS runs concurrent invocations of the reactor (`ParallelizationFactor` 10 in ADR 0003) and of the scheduler (one per FIFO message group), so the Compose stack runs several replicas of each function's service, reached by the service name, and a shim never has more invocations of a function in flight than it has replicas. `thresh#16` fixes the replica counts and proves the emulator's behaviour under a concurrent request.

## S3 store

Decided by `thresh#15`. The spike runs the pinned agent's artifact uploader, presigned POST and multipart included, against each candidate (Garage, versitygw, SeaweedFS and s3proxy) and records the choice and its evidence here.

## Shims

Three AWS behaviours have no trustworthy emulator, so Thresh owns a shim for each. A shim models AWS infrastructure, never Thresh logic: it calls the same handler entry points and AWS APIs the deployed system uses, and is tested against the AWS documentation for the behaviour it models.

1. **Streams event-source mapping** (`thresh#31`). It polls each shard of the table's stream through the DynamoDB Streams API and invokes the reactor with batches, honouring every event-source mapping setting in ADR 0003's table: `TRIM_HORIZON`, `ReportBatchItemFailures`, bisecting a failed batch, 5 retries, no record-age limit, `ParallelizationFactor` 10 with order kept per partition key, `BatchSize` 100 and no batching window. Delivery is at least once. A discarded batch sends its shard ID and sequence-number range to the stream recovery queue, as Lambda's on-failure destination does, not the records.
2. **EventBridge Scheduler** (`thresh#35`). It serves the `CreateSchedule`, `UpdateSchedule` and `DeleteSchedule` subset that ADR 0003's timers use (create, and update on `ConflictException`), answering `ConflictException` for a duplicate name and `ResourceNotFoundException` for a missing one, called by the real AWS SDK client with an endpoint override. It fires one-time `at()` schedules to SQS targets and honours `ActionAfterCompletion=DELETE`. Moto's Scheduler isn't used because it never fires.
3. **API Gateway front** (`thresh#43`). It accepts HTTP on the routes in ADR 0006 and turns each request into the payload v2 event for the HTTP API routes or the REST proxy event for the `stream` mapping. It then invokes the Lambda through the emulator. Whether the emulator streams a response is unverified. If it can't, `thresh#43` serves the streaming route by running that entry point's `http.Handler` in process through Workshop's `lambdahttp` adapter. That path skips `lambda.Start` and the Runtime API, which is exactly where the deployed streaming risk lies, so `docs/local-limitations.md` records that local streams can't detect it.

## Same code paths

- AWS SDK clients take their endpoints and region from configuration. Local configuration points them at the stack with fixed dummy credentials; deployed configuration leaves the endpoints unset.
- There is no `if local` branch in `internal/domain`, `internal/store` or any handler. A behaviour that differs locally is either an emulator limitation, recorded in `docs/local-limitations.md`, or a shim, which models AWS.
- Shim code lives in `cmd/shim-streams`, `cmd/shim-timers`, `cmd/shim-gateway` and `internal/shim/...`. Two depguard rules in `.golangci.yml` keep it apart: `internal/domain` and `internal/store` may not import `internal/shim`, and the shim packages are exempt from the rule that confines the AWS SDK to `internal/store` and `internal/adapters`, because a shim talks to AWS APIs as AWS infrastructure would, not as Thresh. The first shim node to land (`thresh#31`, `thresh#35` or `thresh#43`) adds both rules. The shims take resource names from `internal/infra/defs`, the definitions shared by Compose and future IaC.

## Pinning and the offline rule

- Every image in `compose.yaml` is pinned by digest, with its version in a comment.
- The `buildkite-agent` binary is pinned by version and SHA-256 (`thresh#12`).
- `mise run fetch` is the one step that uses the network. It downloads Go modules, pulls every image by digest and fetches the agent binary (`docs/development.md`).
- After the fetch, building, linting and every test label run with networking disabled. Nothing in the stack resolves a public hostname, and no image pulls at start-up.
- Runs are isolated. Each gets a unique Compose project name and free host ports, and no container has a fixed name, so two runs on one machine don't collide.

## Rejected alternatives

- **LocalStack**: it requires an auth token, in CI too, and its open-source repository is archived ([blog](https://blog.localstack.cloud/localstack-single-image-next-steps/)). An older community tag would pin the stack to software that no longer gets fixes.
- **MinIO**: archived and unmaintained ([repository](https://github.com/minio/minio)).
- **SAM CLI local**: it has no local response streaming, and it starts a container for every invocation, which needs Docker inside the stack.
- **An in-memory store for local runs**: a second implementation of `internal/store` would pass tests the real one fails, which R34 forbids.
- **Moto's EventBridge Scheduler**: it stores schedules but never fires them, so no deadline would ever expire.
- **DynamoDB Local as the default**: it never raises transaction conflicts, so the conflict paths of conditional writes would go untested locally.

## Consequences

- Local runs exercise every Thresh code path except what `docs/local-limitations.md` lists, and the deployment epic must validate each of those before a deployment relies on it.
- The three shims are Thresh code that models AWS. When AWS behaviour changes, a shim can drift from it unnoticed, so each shim cites the AWS documentation it follows.
- The S3 stand-in is open until `thresh#15` lands, and the spike records its choice in this ADR.
