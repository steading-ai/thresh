# ADR 0007: Local emulation

Status: accepted

## Context

Thresh's first milestone is the whole system running under Docker Compose with no AWS credentials and no connection to AWS. It runs the same handlers and the same AWS SDK clients against emulators, and is not a second, local-only implementation (R34). What emulation can't validate is listed in `docs/local-limitations.md` (R35). `docs/architecture.md` decision 10 outlines the stack; this ADR fixes the emulators, the four shims Thresh owns, how every artifact is pinned, and the offline rule.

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
| S3 | versitygw v1.11.0 | the pinned agent's form POST, presigned PUT, multipart and download all work against it unmodified, it refuses what AWS refuses with the status codes AWS documents, and it is an Apache-2.0 single binary that answered the spike's first readiness poll; see [S3 store](#s3-store) |
| STS, SSM and KMS | Moto 5.2.6 | credential vending (`docs/security.md`, ADR 0004), parameter reads and the request-hash key's `GenerateMac` go through real clients |
| a git host | `git daemon` in the official `buildpack-deps` image, serving bare repositories read-only | jobs check out code, and the agent's checkout runs unmodified; the Alpine git image ships neither `git daemon` nor `git http-backend` |

DynamoDB Local remains the fallback if ExtendDB fails a store spec that DynamoDB Local passes. Switching is a change to `compose.yaml` and nothing else, and the switch records which limitations it adds.

ElasticMQ's JSON protocol, which the AWS SDK for Go v2 uses for SQS, is not documented in its README. The integration specs in `internal/adapters/emulators` exercise each SQS operation Thresh calls through that client: `SendMessage` and `SendMessageBatch` with message groups, deduplication IDs and `DelaySeconds`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility` and `ChangeMessageVisibilityBatch`, and a FIFO redrive to a dead-letter queue. ElasticMQ v1.7.1 passes them all. It accepts the high-throughput attributes `DeduplicationScope=messageGroup` and `FifoThroughputLimit=perMessageGroupId` but ignores them, deduplicating across the whole queue; `docs/local-limitations.md` records why that doesn't change Thresh's behaviour, and a spec fails if ElasticMQ starts honouring them.

Each Lambda binary runs in its own container under the Lambda Runtime Interface Emulator, started through the same `lambda.Start` entry point it uses on AWS, and the shims invoke it through the emulator's invoke endpoint. The only exception is the one `thresh#43` may need for streaming, below.

The emulator runs one invocation at a time, as a Lambda execution environment does, and it neither queues nor refuses a second one: a concurrent invocation makes it panic (`ReserveFailed: AlreadyReserved`) and exit, failing the invocation in flight too. That is an open upstream bug, [aws-lambda-runtime-interface-emulator#97](https://github.com/aws/aws-lambda-runtime-interface-emulator/issues/97), reproduced on the `public.ecr.aws/lambda/provided` al2023 image of 2026-12-02 by a spec in `internal/adapters/emulators`, which fails if a later image fixes it. AWS runs concurrent invocations of the reactor (`ParallelizationFactor` 10 in ADR 0003) and of the scheduler (one per FIFO message group), so the Compose stack runs several replicas of each function's service, and a shim sends each replica at most one invocation at a time, queueing the rest. A shim addresses each replica by its own container name, never by the service name: Docker's DNS answers a service name with every replica's address, so two requests could reach one replica and kill it. The replica counts are `LocalReplicas` in `internal/infra/defs`, caps chosen for local runs rather than AWS's concurrency: 10 for the reactor (on AWS, up to 10 per stream shard), 4 for the scheduler (on AWS, one per active message group), 8 for the edge, and 2 each for the native API and the timers.

## S3 store

The stand-in is **versitygw**, `versity/versitygw:v1.11.0@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5`, Apache-2.0, run with its POSIX backend.

`thresh#15` ran the pinned agent (v4.15.0, the `thresh-agent` image) against each candidate on 2026-12-03, each at its latest release and pinned by the digest `docker buildx imagetools inspect` reported. A throwaway stub of `/v3` (`internal/tools/s3spike`) issued each kind of upload instruction the agent accepts (`docs/specs/009-artifacts.md` "artifacts.storage.upload") for a 12.6 MB file:

- **Form POST**: one presigned POST with a POST policy whose key is `jobs/<id>/${artifact:path}`, limited by `starts-with` and `content-length-range`.
- **PUT**: one action holding a presigned PutObject URL. The agent has no separate PUT form: this is its multipart path with a single part, so it sends the artifact's `Content-Type`, requires an `ETag`, and reports the one ETag in `multipart_etags`. A handler issuing it must not complete a multipart upload for it, and since only `host` is signed, the URL carries no size limit, unlike a POST policy's `content-length-range`.
- **Multipart**: two presigned UploadPart URLs; the stub completes the upload when the agent reports the part ETags.
- **Download**: `artifact download` of each upload through a presigned GET from `artifacts.search`, compared by SHA-256, after a presigned HEAD confirmed the stored size.

Each store then had to refuse five requests that AWS refuses and that Thresh's isolation relies on (`docs/security.md`): a POST over its `content-length-range`, a PUT with a tampered signature, a PUT with an expired URL, a GET with a URL presigned for PUT, and a POST of a key outside the policy's `starts-with` prefix.

| Store | Image | Licence | Form POST | PUT | Multipart | Download | Refused | Ready | Image size |
|---|---|---|---|---|---|---|---|---|---|
| Garage | `dxflrs/garage:v2.6.0@sha256:4b5a318fc9fe2fbec5d3af590eeafe05d83492e6411266fa0b9e215c20264013` | AGPL-3.0 | pass | pass | pass | pass | 5 of 5 | 0.6 s | 94 MB |
| versitygw | `versity/versitygw:v1.11.0@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5` | Apache-2.0 | pass | pass | pass | pass | 5 of 5 | 0.1 s | 112 MB |
| SeaweedFS | `chrislusf/seaweedfs:4.56@sha256:01e431db4f26c46be5c9a038e52931e7a067066b4d1fa3cbf08f720481f8466d` | Apache-2.0 | pass | pass | pass | pass | 5 of 5 | 2.7 s | 1071 MB |
| s3proxy | `andrewgaul/s3proxy:s3proxy-4.3.0@sha256:5158d3f0ffb7412b44017819219e2b261bfad2ea2e94d845ce6306a40a30fc1b` | Apache-2.0 | pass | pass | pass | pass | 5 of 5 | 0.7 s | 1398 MB |

"Ready" is the time from `docker run` until the store answered and its bucket existed, from one run, with readiness polled every 500 ms; versitygw answered the first poll. Every candidate passed every form, so the choice rests on the rest:

- **How it refuses.** versitygw, SeaweedFS and s3proxy answer an expired URL and a failed policy condition with `403`, as AWS's `AccessDenied` is (<https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html>), and an oversized POST with `400 EntityTooLarge`. The spike counts any `4xx` as a refusal, so it shows each request was refused, not that it was refused for the right reason. Garage answers all three with `400` and its own messages, so a handler that branches on the status would behave differently locally. The spike didn't send these requests to AWS itself.
- **Setup.** versitygw takes its credentials as flags and needs nothing else. Garage needs a layout assignment, a key import and a bucket grant through its CLI before it serves a request, and SeaweedFS an identities file.
- **Footprint.** versitygw and Garage are single binaries of about 100 MB; SeaweedFS and s3proxy images are ten times larger.
- **Licence.** AGPL would have been acceptable for a development dependency that is never distributed, but Apache-2.0 needs no such argument.

`go run ./internal/tools/s3spike/cmd/s3spike` reruns the comparison and prints the table; `go test ./internal/tools/s3spike/... --ginkgo.label-filter=integration` reproduces versitygw's run. The stub stays only until `thresh#24` builds the real artifact handlers. What versitygw is not known to do as AWS does is in `docs/local-limitations.md`.

## Shims

Four AWS behaviours have no trustworthy emulator, so Thresh owns a shim for each. A shim models AWS infrastructure, never Thresh logic: it calls the same handler entry points and AWS APIs the deployed system uses, and is tested against the AWS documentation for the behaviour it models.

1. **Streams event-source mapping** (`thresh#31`). It polls each shard of the table's stream through the DynamoDB Streams API and invokes the reactor with batches, honouring every event-source mapping setting in ADR 0003's table: `TRIM_HORIZON`, `ReportBatchItemFailures`, bisecting a failed batch, 5 retries, no record-age limit, `ParallelizationFactor` 10 with order kept per partition key, `BatchSize` 100 and no batching window. Delivery is at least once. A discarded batch sends its shard ID and sequence-number range to the stream recovery queue, as Lambda's on-failure destination does, not the records. The shim is `cmd/shim-streams` over `internal/shim/streams`, configured by environment variables named after `CreateEventSourceMapping`'s parameters, with the reactor's values in `defs.ReactorStream`; it joins the stack with the reactor's replicas under the `reactor` Compose profile. It invokes the reactor through each replica's emulator invoke URL rather than an HTTP server of the binary's own, so the reactor runs through `lambda.Start` and the Runtime API exactly as on AWS. The emulator answers a function error with status 200 and an `errorType` body but without the `X-Amz-Function-Error` header the Invoke API sets, so the shim tells an error from a result by that body. It keeps each shard's position in memory: a restarted shim reads every shard again from `TRIM_HORIZON`, which at-least-once delivery allows. Lambda's documentation says a partial batch response with bisecting on is "bisected at the returned sequence number" (<https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-batchfailurereporting.html>); the shim reads that as resuming from the lowest failed record, as without bisecting, and halves a batch only when the whole batch failed. A configuration flag, `SHIM_REDELIVER_ONCE`, makes it deliver every batch twice, which the reactor's idempotency specs use.
2. **EventBridge Scheduler** (`thresh#35`). It serves the `CreateSchedule`, `UpdateSchedule` and `DeleteSchedule` subset that ADR 0003's timers use (create, and update on `ConflictException`), answering `ConflictException` for a duplicate name and `ResourceNotFoundException` for a missing one, called by the real AWS SDK client with an endpoint override. It fires one-time `at()` schedules to SQS targets and honours `ActionAfterCompletion=DELETE`, and fires the reconciler's recurring `rate()` schedule every interval. Moto's Scheduler isn't used because it never fires. The shim is `cmd/shim-timers` over `internal/shim/timers`, in every stack rather than a profile, since the Timers adapter needs it wherever deadlines are armed. It also serves `GetSchedule`, which its own specs use to observe a schedule's deletion. It answers a create repeated with the same `ClientToken`, as the SDK's retry sends it, as a success. It serves the default schedule group and the groups it is configured with, the stack's own as a deployment has its own, keeping a schedule's name unique only within its group, and answers any other group as missing. It keeps schedules in a file on a Compose volume, so they outlive its container, and `SHIM_FIRING_DELAY` adds a fixed lateness to every firing, up to Scheduler's 60 s.
3. **API Gateway front** (`thresh#43`). It accepts HTTP on the routes in ADR 0006, which `internal/infra/defs/routes` holds as data, and turns each request into the payload 2.0 event for the HTTP API routes or the REST proxy event for the `stream` mapping, whose `path` keeps the mapping's base path and whose `resource` and path parameters don't, as the deployed REST API's event does. It enforces the HTTP API's 10 MB payload limit (`413`) and 30-second integration timeout (`504`), and the REST STREAM 5-minute idle and 15-minute limits. A buffered route invokes its function over the emulator's invoke URL, each replica by container name and at most one invocation at a time, as the streams shim does, so the function runs through `lambda.Start` and the Runtime API as on AWS; a replica stays taken until it answers, even after the client has been answered `504`, since a second invocation kills the emulator. A streaming route runs its entry point in process instead, the handler `lambdahttp.RESTStream` returns, because the emulator's invoke URL returns a response only once the function has finished. That path skips `lambda.Start` and the Runtime API; whether Lambda streams a Go function's response was settled on AWS, not locally (ADR 0006, "Go response streaming on Lambda"). The shim is `cmd/shim-gateway` over `internal/shim/gateway`, in every stack, and its one host port is the local custom domain, `THRESH_GATEWAY_URL` in `endpoints.env`. The edge's replicas join under the `edge` Compose profile; a route whose function isn't running answers `500`, as an integration that fails does. A function's streaming entry point is linked into `cmd/shim-gateway` when that function serves a streaming procedure.
4. **SQS event-source mapping** (`thresh#86`). It long-polls a queue and invokes a function with each batch as Lambda's SQS event, deleting the messages the function handled. With `ReportBatchItemFailures` it leaves the messages the response names in `batchItemFailures`, and it leaves the whole batch when the function errs, the invocation fails, or a failure names a message not in the batch, for the queue to deliver again once their visibility timeout passes (<https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html>). One poller runs per function replica, each with one invocation at a time. The shim is `cmd/shim-sqs` over `internal/shim/sqs`, invoking through the emulator as the streams shim does, with the compactor's mapping from the log compaction queue in `defs.LogCompactionQueue` and the scheduler's from the scheduling FIFO queue in `defs.SchedulingQueue`. One shim container runs per mapping: `shim-sqs-compactor` under the `compactor` Compose profile, and `shim-sqs-scheduler` under the `reactor` profile, since the reactor's jobs are reserved only by the scheduler's passes. It serves the count of its invocations, so a spec can show an idle stack invokes nothing (R17). Unlike Lambda's mapping it stops, whenever a Compose profile's services are recreated, so it lets a receive in flight finish, as ElasticMQ may hand that receive messages after the shim stopped listening, and makes visible at once what it was handed and didn't invoke the function with, rather than holding back their FIFO message groups for the visibility timeout; a batch it did invoke the function with waits for its timeout, since the function may still be running it. Compose gives it a 5 s long poll, which finishes within the default stop grace.

## Same code paths

- AWS SDK clients take their endpoints and region from configuration. Local configuration points them at the stack with fixed dummy credentials; deployed configuration leaves the endpoints unset.
- There is no `if local` branch in `internal/domain`, `internal/store` or any handler. A behaviour that differs locally is either an emulator limitation, recorded in `docs/local-limitations.md`, or a shim, which models AWS.
- Shim code lives in `cmd/shim-streams`, `cmd/shim-timers`, `cmd/shim-gateway`, `cmd/shim-sqs` and `internal/shim/...`. Two depguard rules in `.golangci.yml` keep it apart: `internal/domain` and `internal/store` may not import `internal/shim`, and the shim packages are exempt from the rule that confines the AWS SDK to `internal/store` and `internal/adapters`, because a shim talks to AWS APIs as AWS infrastructure would, not as Thresh. The first shim node to land (`thresh#31`, `thresh#35` or `thresh#43`) adds both rules. The shims take resource names from `internal/infra/defs`, the definitions shared by Compose and future IaC.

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
- The four shims are Thresh code that models AWS. When AWS behaviour changes, a shim can drift from it unnoticed, so each shim cites the AWS documentation it follows.
- The S3 stand-in is versitygw, chosen by measurement; a later release that changes its answers shows up in the spike's integration spec.
