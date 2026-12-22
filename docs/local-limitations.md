# Local limitations

What the local stack can't show about the deployed system. Each entry says what is untested locally, why, and what must prove it before a deployment relies on it.

## Gzip request bodies through the HTTP API

Agents upload log chunks with `Content-Encoding: gzip` (`docs/specs/008-job-logs.md`). The local gateway shim (`internal/shim/gateway`) base64-encodes any body with a `Content-Encoding`, or that isn't UTF-8, unmodified and with its `Content-Encoding` header, as the deployed HTTP API does. On 2026-12-19 the `aws && ingress` spec (`test/aws/ingress_test.go`) uploaded a 1.2 MB synthetic log as gzip chunks through the sandbox's `/v3` and read it back through the native API byte for byte, as the deployment epic required (`thresh#109`).

## Delivery of a stream's messages

A `Watch` stream sends a heartbeat at least every 30 seconds (`internal/api/observe`) so the Regional REST API's 5-minute idle timeout never ends it (<https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode.html>), and the gateway shim (`cmd/shim-gateway`) enforces that timeout and the 15-minute limit. What the shim can't show is whether API Gateway passes each write on as the handler flushes it or holds bytes back, as a proxy that buffers small writes would: the shim copies each write to the client as it is made. A client that sees messages late, or a heartbeat never arrive, would show it. The deployment epic watches a quiet stream through the REST API for longer than the idle timeout and checks each message's arrival time.

On 2026-12-19 a `WatchEvents` stream through the deployed `stream` mapping delivered events one to two seconds after they occurred, spread across a 331-second stream, and the `aws && streaming` spec held a quiet stream past the idle timeout and another to the server's 14-minute end, for the deployment epic (`test/aws/streaming_test.go`, `thresh#108`).

## Binary bodies through the REST STREAM integration

The native API's streaming procedures carry protobuf request bodies (`application/proto`, `application/connect+proto`), which the REST API lists as binary media types (`docs/adr/0006-ingress-and-native-api.md`). The local gateway shim passes bodies through by construction. On 2026-12-19 `WatchEvents` with `application/connect+proto`, the Connect client's default, streamed through the deployed `stream` mapping: the `aws && streaming` and `aws && ingress` specs send it so (`test/aws/streaming_test.go`, `test/aws/ingress_test.go`), proving it for the deployment epic (`thresh#108`, `thresh#109`).

## API Gateway quotas and timeouts

The local gateway shim routes and builds events as API Gateway does, and enforces the HTTP API's 30-second integration timeout (`504`) and 10 MB payload limit (`413`) and the REST STREAM 15-minute stream and 5-minute idle timeouts, and answers `413`, as the deployed HTTP API does, for an event past Lambda's 6 MB limit on a synchronous invocation's payload, but not throttling, the REST STREAM bandwidth limit or custom-domain TLS (<https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-quotas.html>, <https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode.html>). On 2026-12-19 the deployed limits behaved as follows:

- **10 MB payload limit:** a body one byte over it was answered `413` by the gateway with no `Content-Type`; the shim answers the same status with `application/json`.
- **Lambda's 6 MB invocation payload:** a 7 MB body under the HTTP API's limit was answered `413` too, with `Content-Type: application/json`, without invoking the edge, as the shim answers it.
- **REST STREAM limits:** a quiet watch stayed open past the 5-minute idle timeout on heartbeats, and one held to the server's 14 minutes ended cleanly.

The `aws && ingress` and `aws && streaming` specs prove these for the deployment epic (`test/aws/ingress_test.go`, `test/aws/streaming_test.go`). The 30-second integration timeout is unexercised on AWS: no handler runs that long, and none is made to for a test.

## Path escapes through the HTTP API's custom domain

Measured on 2026-12-19: the custom domain's front end undoes a request path's escapes once, refusing an invalid one with an HTML `400`, and the HTTP API undoes the result's once more, refusing an invalid one with `400` `{"message":"Bad Request"}`, before the function's `rawPath`. So `%2F` and `%252F` reach the edge as a real slash, `%25252F` as `%2F`, and `%25` is refused before any invocation; `%2525` reaches the function as a lone `%`, which Workshop's `lambdahttp` adapter refuses with `400`. Only `rawPath` was measured: the event's `requestContext.http.path` and path parameters are assumed to carry the same decoded path. The gateway shim decodes twice in the same way (`internal/shim/gateway`); net/http's server stands in for the front end's refusal with a `400` of its own. The `aws && ingress` spec proves the deployed behaviour for the deployment epic (`test/aws/ingress_test.go`, `thresh#109`). The HTTP API's own `execute-api` URL, which no client uses, was not measured.

## Lambda concurrency, scaling and cold starts

Each function runs locally as one container under the Runtime Interface Emulator, which "does _not_ emulate Lambda's orchestration" (<https://github.com/aws/aws-lambda-runtime-interface-emulator>). So the local stack shows nothing of the default quota of 1,000 concurrent executions (new accounts start lower), the scaling limit of 1,000 execution environments per function every 10 seconds, throttled invocations, or cold-start latency (<https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>). The `load` label measures Thresh's own behaviour at scale; the deployment epic measures these limits against a real account.

On 2026-12-19 the load label ran against the sandbox at 200 environments (`thresh#114`, `docs/load/report-aws.md`): no function was throttled or failed, with 925 of the account's 1,000 concurrent executions unreserved, and the edge peaked at 107 concurrent executions and the reactor at 116 (`docs/load/cloudwatch-aws.md`). Cold-start latency wasn't measured apart.

## DynamoDB throughput, partitions and transactions

ExtendDB's dev image stores tables in SQLite (<https://github.com/ExtendDB/extenddb>) and models none of DynamoDB's per-partition throttling or adaptive capacity (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/burst-adaptive-capacity.html>), so the local stack never raises the throttling errors a hot key causes on AWS. It answers `TransactionConflictException` only while a `TransactWriteItems` holds an item (<https://github.com/ExtendDB/extenddb/blob/main/docs/differences-from-dynamodb.md>), and DynamoDB Local never does (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html>), so the local stack under-reports conflicts. A pipeline's event log moves one counter item for every build and job change (`docs/adr/0003-events-and-deadlines.md`, "Event history"), so how a busy pipeline's writers contend for it is among what only a real table shows. The deployment epic runs the `load` label against a real table to prove hot-key and conflict behaviour.

On 2026-12-19 the load label ran against the sandbox's table at 200 environments (`thresh#114`): the table throttled 146 `TransactWriteItems` and counted 22,509 transaction conflicts, the reactor logged 28 conflicts on the global counter, and no pipeline's event log saw a second writer (`docs/load/cloudwatch-aws.md`). DynamoDB also answered 259 calls with HTTP 500 after the SDK's attempts, which the agents retried. Every scenario's audit found the counters at zero with no drift.

## DynamoDB Streams shards and retention

ExtendDB gives every stream four fixed shards by partition-key hash (<https://github.com/ExtendDB/extenddb/blob/main/docs/differences-from-dynamodb.md>). A real stream splits shards, closes parents and keeps records for 24 hours (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html>), and a lagging consumer loses what the trim removes. The local Streams shim never sees a split or a trim. Shard lineage is Lambda's job on AWS, not Thresh's (`docs/adr/0003-events-and-deadlines.md`), and the deployment epic runs the reactor through a real split. The shim reads a child shard only after its parent, as Lambda does, which its unit specs check against an in-memory stream rather than a real split. It also keeps its shard positions in memory, so restarting it redelivers the whole stream; Lambda resumes from its checkpoints.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/dataplane_test.go`) found both deployed tables streaming as `internal/infra/defs` describes, and the reactor's mapping enabled with the batch size, parallelization, bisection, retries and filter `defs.ReactorStream` gives. Under the load run of 2026-12-19 the reactor's `IteratorAge` reached 53.4 seconds at most, far inside the stream's 24 hours, and no record went to the stream-recovery queue (`docs/load/cloudwatch-aws.md`); whether a shard split in that run wasn't read.

## DynamoDB latency and throughput

The local measurements in `docs/adr/0008-log-storage.md` time ExtendDB, whose tables are one SQLite file on the developer's machine, so its write latency and the rate it sustains say nothing about DynamoDB's: an on-demand table serves a partition up to 1,000 write units a second and a table 40,000 by default (ADR 0001). The local `load` label checks that keys, conditions and ordering hold under concurrency; the deployment epic measures latency and throughput against a real table.

On 2026-12-19 the load label ran against the sandbox's table (`thresh#114`): the table consumed 687,686 write and 9,006,090 read units in 65 minutes, and the agents saw a `job.state` at p50 97 ms and a chunk upload at p50 107 ms including their network path to `us-east-1` (`docs/load/report-aws.md`, `docs/load/cloudwatch-aws.md`). DynamoDB's own per-operation latency wasn't read.

## DynamoDB TTL timing

ExtendDB deletes expired items within 60 seconds (<https://github.com/ExtendDB/extenddb/blob/main/docs/differences-from-dynamodb.md>); DynamoDB does it "within a few days" (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html>). A local run therefore can't show that nothing depends on prompt TTL deletion. `docs/adr/0003-events-and-deadlines.md` uses TTL only for garbage whose removal time doesn't matter, and no deadline depends on it; the deployment epic confirms TTL is enabled on the deployed table.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/dataplane_test.go`) found TTL enabled on `defs.Thresh.TTLAttribute` on both deployed tables, through a read-only check (`internal/adapters/provision`). How long DynamoDB takes to delete is not measured; nothing waits on it, and the deployment epic's load run (`thresh#114`) is where a dependence would show.

## IAM, SigV4 and session policies

Moto's STS issues credentials for any role, and ExtendDB's dev build skips SigV4 verification (<https://docs.getmoto.org/en/latest/docs/server_mode.html>, <https://github.com/ExtendDB/extenddb>). No local request is ever denied, so neither the IAM policies nor the session policies that scope a job's credentials (`docs/security.md`, ADR 0004) are evaluated; Moto's `AssumeRole` checks neither a session policy's size or syntax nor the tags' or duration's limits either, so `internal/creds/workload`'s specs hold those. The deployment epic proves each policy by a request it must allow and one it must deny.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/iam_test.go`) simulated each role with IAM's policy simulator for the deployment epic: on prod the six functions' roles and the environment, image-build, timers-scheduler and jobs roles, and on the sandbox all but the image-build and jobs roles, which it lacks. Each is implicitly denied actions no role holds and actions outside its own purpose, only the api's may use the request-hash key, and each function's is allowed to read its table, which shows the simulation reads its policy. A job's session policy and the jobs role's conditions on session tags, which a simulation can't supply, are proven live only in part: the `signing` spec signs from a job on a queue with workload identity and finds no credentials on one without, and the `ec2scope` spec reads only the environment's own acquisition token, refused another's (`test/aws/signing_test.go`, `test/aws/ec2scope_test.go`). A job of another pipeline, branch or pull request refused `kms:Sign` is for the deployment epic's acceptance run (`thresh#115`).

## KMS signing

The Compose stack signs with a file-backed P-256 key instead of KMS (`docs/security.md` "Keys"). KMS's request quota, its latency, key policies and rotation are not exercised locally. The KMS adapter (`internal/adapters/kms`) is specified against a fake client that signs digests with a local P-256 key and returns DER signatures and a DER public key, as the KMS `Sign` and `GetPublicKey` references describe; no spec calls real KMS. The deployment epic signs and verifies a token with the KMS key, and rotates it once with both keys published. Moto's KMS can't stand in for a key that signs images: cosign sends KMS a SHA-256 digest with `MessageType` `DIGEST` (sigstore's `pkg/signature/kms/aws/client.go`, `sign`), and Moto 5.2.6 ignores the message type and hashes the digest again, so its signature verifies against the digest's own hash and never against the signed payload, as a direct `Sign` and verification with `cryptography` showed. The signing spec runs only against a deployment (`docs/signing.md`).

On 2026-12-19 the `aws && dataplane` spec (`test/aws/dataplane_test.go`) signed 20 digests with each deployment's signing key, ECDSA_SHA_256 in us-east-1: a median of 82 ms on the sandbox and 83 ms on prod, and about one second for each run's first call. KMS's request quota under load is for the deployment epic's load run (`thresh#114`).

## KMS request-hash key

The Compose stack's `thresh-request-hash` HMAC key is in Moto, which provisioning makes after the stack is up (`internal/adapters/provision`), so the API container derives its request-hash key through the real KMS client (`docs/security.md` "Secrets"). Moto authorizes every call, so the key policy and the API role's `kms:GenerateMac` grant are not evaluated, and KMS's request quota and latency at a cold start are not exercised. The gateway shim's in-process stream entry point derives no key, since the streaming procedures write no receipts. Moto keeps its keys in memory, and only starting a stack provisions them, so a Moto that restarts under a running stack loses the key: an API container that starts after that fails until the stack is started again, and its new key refuses the receipts written before as `key_reused`, as Moto's SSM loses secrets. The deployment epic checks that the API derives its key under its role and that no other function may.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/iam_test.go`) found every function role but the api's denied `kms:GenerateMac`, for the deployment epic; the api derives its key under its own role at each cold start and refuses to start without it (`docs/security.md` "Secrets"), and the `aws && smoke` spec's native API calls reach it on both deployments (`test/aws/smoke_test.go`).

## OIDC

The Compose stack's OIDC issuer is `http://shim-gateway:8080`, the gateway's address on the stack's own network, so a relying party outside that network reads discovery through the gateway's published port instead, as `test/e2e/oidc_test.go` does. AWS requires an `https` issuer with no port (`docs/security.md` "OIDC tokens"), and Moto's `AssumeRoleWithWebIdentity` is its `AssumeRole`, which issues credentials without reading the token (`assume_role_with_web_identity` in <https://github.com/getmoto/moto/blob/master/moto/sts/models.py>), so no local run proves that AWS accepts a token. `keys.RotateLocal`, which specs use, rewrites the key file without a lock, so two concurrent rotations can lose a key, and an edge signs with a rotated key only from its next start, while replicas that started earlier still publish the set they read. The specs verify tokens against the published key set with their own relying party (`internal/creds/oidc/oidctest`); the deployment epic proves the exchange with STS.

On 2026-12-19, with `oidc_issuer` set on the sandbox, the `aws && dataplane` spec (`test/aws/dataplane_test.go`) read discovery at `https://sandbox.thresh.stead.ing` with no port and its JWKS, for the deployment epic. Prod issues no OIDC tokens.

## Container credential provider over HTTPS

Jobs fetch AWS credentials from the edge's `GET /env/credentials` through the SDKs' container credential provider (`docs/security.md` "Workload identity"). Locally the gateway shim serves it over `https` on port 8443 with a certificate from a CA it generates into the stack's `gateway-tls` volume, since `aws-sdk-go-v2` refuses an `http` full URI on a non-loopback host; the container backend mounts that volume's trust directory, never the CA's key, into every environment and adds it to `SSL_CERT_DIR`. A tool that reads neither the system's certificates nor `SSL_CERT_DIR` doesn't trust it. Every environment of the stack trusts the CA, not only those of queues with workload identity, and the CA has no name constraints, so it could vouch for any host; it exists only in the stack's volume. The mount takes a volume subpath, which needs Docker Engine 26 or later. API Gateway's certificate, and SDKs other than Go, are not exercised. The deployment epic runs a job that refreshes its credentials past an hour.

The `signing` spec proves it on AWS for the deployment epic: a job on an EC2 environment fetches its session from the edge's `GET /env/credentials` through the SDKs' container credential provider, signs with KMS, and a job on a queue without workload identity finds no endpoint (`test/aws/signing_test.go`, `docs/signing.md`).

## EventBridge Scheduler timing and retries

The local Scheduler shim fires a one-time schedule at its time plus a fixed firing delay, 0 s unless `THRESH_SCHEDULER_FIRING_DELAY` sets it when the stack starts, and delivers once. EventBridge Scheduler has 60-second precision and retries failed deliveries by its retry policy (<https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html>, <https://docs.aws.amazon.com/scheduler/latest/APIReference/API_RetryPolicy.html>). The shim instead retries a refused send, backing off from one second to 30, until it succeeds, with no retry limit, maximum age or dead-letter queue. `THRESH_SCHEDULER_FIRING_DELAY=60s` runs a stack at Scheduler's worst-case lateness, but no setting reproduces its spread within the minute. Deadlines tolerate late and repeated firing by design: the timers handler ignores a firing whose epoch is stale (`docs/adr/0003-events-and-deadlines.md`). The deployment epic measures real lateness.

The shim serves only `CreateSchedule`, `UpdateSchedule`, `DeleteSchedule` and `GetSchedule`, in the default schedule group and the groups `SHIM_SCHEDULE_GROUPS` lists, which `compose.yaml` sets to the stack's own, `thresh` (`defs.ScheduleGroup`). It serves none of the schedule group operations, so a group exists only by that setting, and it answers a request naming any other group with `ResourceNotFoundException`, as Scheduler does for a group that doesn't exist. A schedule's name is unique within its group, so each group may hold its own `thresh-reconciler`. It accepts `at()` and `rate()` expressions, `cron()` expressions as a pipeline schedule writes them (six fields, `*` for the year, one day field `?`), SQS targets and a `Target.Input`; it refuses anything else with `ValidationException`. A `cron()` schedule fires at the start of each minute its expression names, and a firing missed while the shim was down isn't caught up; Scheduler's handling of a zone's daylight-saving change, which skips a time that doesn't occur and fires a repeated one once, is modelled by the domain's cron, which the shim uses: it fires a repeated time at its later instant, as AWS does. A `rate()` schedule first fires one interval after it is created or updated, then every interval; `SHIM_MINUTE` shortens the minute its intervals count in, for the shim's own specs. IAM is not evaluated, so a target's `RoleArn` is accepted unread. A schedule whose time has passed when it is created fires at once; the Scheduler documentation doesn't say what AWS does with one. A `FLEXIBLE` window fires at its start. A restarted shim container publishes a new host port, so a spec that restarts it takes the stack's endpoints from `devstack.Restart`.

On 2026-12-19 containerfiles' first scheduled build on prod was created 47 seconds after its cronline (`docs/containerfiles-port.md`); no spec measures Scheduler's lateness. Its lateness over many firings and its retries of a failed delivery are for the deployment epic's acceptance run (`thresh#115`).

## EC2 Fleet capacity, Spot and API rate limits

The local stack runs no EC2 backend. The adapter's integration specs run against the stack's Moto (`internal/adapters/fleet`), which launches an instant fleet and keeps tags, but models no capacity error, interruption, throttling, quota or booting agent. Capacity shortages, Spot interruptions and rebalance recommendations, the RunInstances token bucket and vCPU quotas exist only on AWS (<https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instant-fleet.html>, <https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html>, <https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html>, <https://docs.aws.amazon.com/ec2/latest/instancetypes/ec2-instance-quotas.html>). The EC2 backend's specs drive `*CapacityError`, throttling and interruptions from a fake of its interface (`internal/exec/ec2`, `docs/adr/0002-execution-model.md`), and the deployment epic proves the rest once a deployment runs the backend.

The `ec2` spec launches, runs and terminates a Spot environment (`test/aws/ec2_test.go`), and containerfiles' pull request, push and scheduled builds on prod ran on Spot without an interruption (`docs/containerfiles-port.md`). Capacity errors, interruptions and EC2's rate limits are for the deployment epic's acceptance run (`thresh#115`).

## S3 behaviour beyond what the spike measured

The local S3 store, versitygw (`docs/adr/0007-local-emulation.md` "S3 store"), was checked against the agent's three upload forms, download, and five refusals: an oversized POST, a tampered signature, an expired URL, a URL used with the wrong method, and a key outside a POST policy's prefix. Everything else is unverified locally:

- **Credentials.** The spike started versitygw with one fixed account. Presigned URLs signed with STS session credentials, as Lambda functions sign them on AWS (`docs/adr/0004-credentials-and-isolation.md`), and their expiry with the session, can't be exercised; locally the functions sign with the store's fixed credentials.
- **Policies.** IAM policies, session policies and bucket policies aren't evaluated, so the job-scoped S3 access ADR 0004 relies on is untested locally.
- **POST policy conditions** other than `bucket`, `starts-with $key` and `content-length-range`, and the checksum headers (`x-amz-checksum-*`, `Content-MD5`) on PUT and UploadPart.
- **Addressing.** Only path-style URLs were used; virtual-hosted-style URLs, which AWS recommends, were not.
- **Presigned PUT size.** A presigned PUT, which the agent sends as a one-part multipart upload, signs only `host`, so nothing limits its size; only form POST's `content-length-range` does. Whether Thresh issues it, and how it bounds artifact size if so, is `thresh#24`'s decision.
- **Limits.** Part-size limits, the 10,000-part maximum and request-rate throttling.

The deployment epic runs the artifact acceptance specs against a real bucket with the deployed roles before relying on these.

The deployment epic's acceptance run proves the artifact paths against the deployed bucket and roles with the real agent (`thresh#115`).

## The cache bucket in Moto

The cache bucket (`defs.Cache`) holds the archives the agent's cache commands upload with a job's STS session. versitygw authenticates only the accounts it was started with and can't take a session Moto's STS issued, so the local stack keeps every bucket a job reaches (`defs.Bucket.JobReached`) in Moto's S3, which accepts any access key and checks no signature (<https://docs.getmoto.org/en/latest/docs/server_mode.html>). The edge's `cache_endpoint_url` points jobs there. Locally, then:

- the job's session policy doesn't confine it to its pipeline's prefix, as [IAM, SigV4 and session policies](#iam-sigv4-and-session-policies) says of every policy;
- Moto answers a missing archive `404` whatever the policy grants, so nothing local proves the policy's `ListBucket` makes AWS answer `404` too, which the agent needs to expire an entry whose archive is gone;
- the bucket's lifecycle rules are stored and never run, so an archive never expires, and the cache's expiry path is exercised by deleting an archive instead (`test/e2e/cache_test.go`);
- Moto's S3 is not the store `docs/adr/0007-local-emulation.md` chose for Thresh's own bucket, so the agent's cache transfers (`cache.blob.*`) are proved against Moto's behaviour, not versitygw's or AWS's. The deployment epic runs the cache e2e spec against a real bucket.

The deployment epic's acceptance run proves the agent's cache commands against the deployed cache bucket with a job's STS session (`thresh#115`).

## SQS FIFO high-throughput mode

ElasticMQ, the local SQS, accepts `DeduplicationScope=messageGroup` and `FifoThroughputLimit=perMessageGroupId` but ignores both (`internal/adapters/emulators`), so it deduplicates across the whole queue where AWS deduplicates per message group (<https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/high-throughput-fifo.html>), and enforces no throughput quota. Thresh's deduplication IDs are stream event IDs (`docs/adr/0003-events-and-deadlines.md`), unique across groups, so the scopes never differ for Thresh; local runs can't show the throughput limit. The deployment epic's `load` run against a real queue covers it.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/dataplane_test.go`) found the deployed scheduling queue with `DeduplicationScope=messageGroup` and `FifoThroughputLimit=perMessageGroupId` on both deployments, for the deployment epic. Per-group throughput under load is for the load run (`thresh#114`).

## The SQS event-source mapping

The SQS shim (`cmd/shim-sqs` over `internal/shim/sqs`) stands in for Lambda's mapping from the log compaction queue to the compactor and from the scheduling FIFO queue to the scheduler (`docs/adr/0007-local-emulation.md`). It runs one poller per function replica, each with one invocation at a time, so locally a queue's consumers never scale. Lambda starts five concurrent invocations of a standard queue's batches, adds up to 300 a minute while messages remain, up to 1,250, and caps a FIFO queue's at its number of message groups or the mapping's maximum concurrency, whichever is lower (<https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html>). The shim's FIFO ordering is ElasticMQ's. Unlike Lambda's mapping, the shim stops whenever its Compose profile is recreated. When it stops, it makes the messages it received but hadn't passed to the function visible again at once. So the local stack shows neither how many scheduling passes run at once on AWS nor how a backlog of compactions drains. The deployment epic's `load` run against real queues measures both, as `docs/capacity.md` "Bottlenecks" asks.

On 2026-12-19 the `aws && dataplane` spec (`test/aws/dataplane_test.go`) found every queue's mapping enabled, with the batch size and batch-item failures `defs.QueueMappings` gives, on both deployments, for the deployment epic. How Lambda scales its pollers is for the load run (`thresh#114`).

## One event-log writer per pipeline

On AWS, Lambda invokes the reactor with one batch of a FIFO message group at a time, so each pipeline's event log has one writer (`docs/adr/0003-events-and-deadlines.md` "Event history", <https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html>). Locally the SQS shim's pollers receive from `thresh-events.fifo` side by side, and which group's messages ElasticMQ hands each while another's are in flight is ElasticMQ's FIFO behaviour, not proven to match Lambda's. Correctness doesn't depend on it: the writer moves the log's counter only from the value it read, and appends an event only above its subject's logged version, so two writers of one pipeline can't leave a gap or a repeat. A second writer can make an event arrive after a newer one of its subject, which the log then drops. Locally the writer runs in its own replicas, `reactor-events` in `compose.yaml`, since a replica that the Streams shim also invoked could be sent two invocations at once. That the deployed mapping keeps one writer per group under load, with no dropped events, is for the deployment epic's load run (`thresh#114`).

## Concurrent invocations of one Lambda container

The Runtime Interface Emulator dies on a second concurrent invocation (`docs/adr/0007-local-emulation.md`), where Lambda would run it in another execution environment or throttle it. Locally a shim queues invocations per replica, so a function's local concurrency is its replica count in `internal/infra/defs`, a cap chosen for local runs, and local runs can't show Lambda's scaling or throttling; "Lambda concurrency, scaling and cold starts" above covers what the deployment epic measures.

The deployment epic's load run against the sandbox measures concurrency on Lambda itself (`thresh#114`).

## Environments reading their acquisition token

An environment reads its acquisition token from the SSM parameter its `EnvSpec.BootstrapCredential` names (`docs/security.md` "Acquisition token"). On AWS it signs that request with its bootstrap identity, which may read only its own parameter. Locally an environment holds no credentials: the image's entrypoint sends the request with a SigV4 credential scope and no signature, which Moto accepts because it routes by the scope and authorizes everything. So the local stack shows neither that a bootstrap identity can read its own parameter nor that it can't read another's. The aws suite's `ec2scope` spec, from the deployment epic, proves both on AWS with a deployment's own bootstrap profile (`docs/development.md`, "AWS").

The `ec2scope` spec proves it on AWS for the deployment epic: an EC2 environment's bootstrap identity reads its own acquisition token and is refused another's (`test/aws/ec2scope_test.go`).

## Container resource limits

The container backend applies a template's CPU and memory as container limits, but not its ephemeral disk: Docker can cap a container's writable layer only on some storage drivers (<https://docs.docker.com/reference/cli/docker/container/run/#storage-opt>). A job that fills its disk locally fills the host's. The EC2 backend sizes the instance's volume from the template, and its own epic proves a job can't write past it.

The `ec2` spec runs a job on an EC2 environment sized by its queue's template, with its own volume (`test/aws/ec2_test.go`); a job that fills that volume fills only its own instance, which the deployment epic's acceptance run exercises with real builds (`thresh#115`).
