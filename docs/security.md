# Security

Thresh runs untrusted job code in disposable environments and gives each environment credentials. This document is the policy every edge, native-API, credential and backend node implements: the threat model, the credentials, what a job may reach, the keys, the secrets and workload identity. [ADR 0004](adr/0004-credentials-and-isolation.md) records why. It serves requirements R24 to R28 in `docs/requirements.md`.

## Threat model

### Assets

- **Job state**: builds, steps, jobs, their outcomes and exit statuses.
- **Logs**: a job's output, which may contain whatever the job printed.
- **Artifacts and meta-data**, and annotations.
- **Secrets**: cluster and pipeline secrets served through `secrets.get`.
- **Signing keys**: the keys that sign acquisition tokens and OIDC tokens.
- **Capacity and spending**: the counters and ledger in `docs/data-model.md`. Exhausting them denies service to every other pipeline.

### Actors

- **Job code in one environment.** It is untrusted. It holds that job's job token (exported as `BUILDKITE_AGENT_ACCESS_TOKEN`), and it can read anything the environment holds, including the agent's process memory.
- **A compromised environment.** It holds everything the job holds plus the agent access token, the acquisition token before registration, and the environment's bootstrap identity (an EC2 instance profile reachable through the instance metadata service). That identity reads only the environment's own acquisition-token parameter, which is deleted at registration, so that after registration it reaches nothing. One instance profile serves every environment, scoped per instance by a tag condition (see [Acquisition token](#acquisition-token)).
- **A native-API client**, holding one token with scope `read`, `submit` or `operate`.
- **The operator**, who deploys Thresh, issues native-API tokens and holds AWS access. The operator is trusted.

### Trust boundaries

- **The API Gateway ingress.** Every request from outside AWS arrives through the custom domain. Nothing behind it trusts a request that the application's authentication middleware has not resolved to a credential.
- **Environment to edge.** An environment is outside the control plane's trust. It reaches the control plane only through the edge, with the credentials below.
- **Control plane to AWS APIs.** Control-plane Lambdas call AWS with their execution roles. An environment's AWS calls use only the workload identity described below, never a control-plane role.

### Function permissions

Each function has its own execution role, whose policy allows only the calls its code makes ([ADR 0009](adr/0009-packaging-and-deployment.md), "IAM"). Each policy is `contrib/terraform/policies/<function>.json`, filled in by the module with the deployment's ARNs; the edge's `policies/edge.oidc.json` and `policies/edge.workload.json` are added only when OIDC or workload identity is turned on. The actions were derived by following each `cmd/<function>` entry point to the AWS SDK calls it reaches through `internal/store`, the only DynamoDB caller, and `internal/adapters`, then mapping each call to its IAM action; a DynamoDB transaction needs the action of each item it writes, a presigned URL the action it presigns. Code reached only in local runs is left out.

The table below is every statement of every policy, and a unit spec (`contrib/terraform/policies_test.go`) fails when a policy's actions and its rows differ, or when a statement allows every action of a service or every resource, but for an action AWS doesn't scope to one. In the resources, `<table>`, `<stream>` and `<store>` are the table's, its stream's and the store bucket's ARNs, `<parameters>` is the account's Parameter Store parameters, `<schedules>` every schedule in the default group, `<pipeline_schedules>` those of pipeline schedules, named `pipeline-schedule-<id>`, and `<queue_…>` each queue by its name.

| Role | Actions | Resource | Why |
|---|---|---|---|
| `edge` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, `dynamodb:ConditionCheckItem`, `dynamodb:Query`, `dynamodb:BatchGetItem` | `<table>` | `internal/store` calls on the table, through the items the edge wires (`cmd/edge/main.go`); transactions need each item's action, and conditions on agents and builds `dynamodb:ConditionCheckItem`. It queries no index. |
| `edge` | `s3:PutObject`, `s3:PutObjectTagging`, `s3:GetObject` | `<store>/logs/*` | Large log chunks: `blobs.Bucket.Create` writes each with the tag the log-chunk expiry matches (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>), and a repeated upload reads the stored one (`internal/domain/logs/service.go`). |
| `edge` | `s3:GetObject` | `<store>/graphs/*` | Reads a build graph too large for its item (`items.Builds.Snapshot`), for steps and cancellation; the edge never writes one. |
| `edge` | `s3:PutObject`, `s3:GetObject`, `s3:AbortMultipartUpload` | `<store>/artifacts/*` | Artifacts: a presigned URL acts with its signer's permissions (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html>), so form uploads, a multipart upload's create, part and complete calls, `HeadObject` and downloads need these, and an artifact whose upload failed is aborted ([Artifact URLs](#artifact-urls)). |
| `edge` | `s3:ListBucket` | `<store>` | Without it S3 answers a missing key 403, not 404 (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html>), and finishing an artifact whose object is gone must see it as not found (`internal/adapters/artifacts`). |
| `edge` | `ssm:GetParameter` | `<parameters>/thresh/secrets/*` | A job's `secrets.get` reads its pipeline's, then its cluster's, value (`internal/adapters/secrets`, [Secrets](#secrets)). |
| `edge` | `kms:GetPublicKey` | `<signing_key>` | Verifies acquisition tokens and serves the JWKS (`internal/adapters/kms`). |
| `edge` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group, which the module creates. |
| `edge.oidc` | `kms:Sign` | `<signing_key>` | Signs OIDC tokens, only with `oidc_issuer` set (`THRESH_OIDC_ISSUER`, [OIDC tokens](#oidc-tokens)). |
| `edge.workload` | `sts:AssumeRole`, `sts:TagSession` | `<job_runner_role>` | Narrows a session to one job, with session tags, only with `workload_identity` set ([Workload identity](#workload-identity)); session tags need `sts:TagSession` (<https://docs.aws.amazon.com/IAM/latest/UserGuide/id_session-tags.html>). |
| `edge.github` | `ssm:GetParameter` | `<parameters>/thresh/github/app-private-key` | Reads the GitHub App's private key at cold start, to mint each job's `GITHUB_TOKEN` for its pipeline's repository, only with `github_app_id` set. |
| `api` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, `dynamodb:ConditionCheckItem`, `dynamodb:Query`, `dynamodb:BatchGetItem` | `<table>` | `internal/store` calls on the table through the services `cmd/api/apiserver` wires, transactions with condition checks among them. |
| `api` | `dynamodb:Query` | `<table>/index/by_parent`, `<table>/index/live_envs` | Lists tokens, builds, jobs and a cluster's children on `by_parent`, and a queue's live environments on `live_envs`. |
| `api` | `s3:GetObject` | `<store>/logs/*`, `<store>/graphs/*`, `<store>/artifacts/*` | Serves logs, reads build graphs, and presigns artifact downloads (`internal/domain/observe`). |
| `api` | `s3:PutObject`, `s3:PutObjectTagging` | `<store>/graphs/*` | Writes a submitted build's graph when it is too large for its item, and tags one a failed submission left for the retired-graph expiry (`items.Submissions`). |
| `api` | `ssm:PutParameter`, `ssm:DeleteParameter`, `ssm:GetParametersByPath` | `<parameters>/thresh/secrets/*` | `OperatorService` writes and deletes secrets, and lists a cluster's or a pipeline's secret names, without a value, before deleting it. |
| `api` | `ssm:GetParameter` | `<parameters>/thresh/webhooks/github` | Reads the GitHub webhook's secret, which verifies each delivery (`docs/webhooks.md`). |
| `api` | `kms:GenerateMac` | `<request_hash>` | Derives the idempotency request-hash key from the `thresh-request-hash` HMAC key once per cold start ("Secrets"). |
| `api` | `scheduler:CreateSchedule`, `scheduler:UpdateSchedule`, `scheduler:DeleteSchedule` | `<pipeline_schedules>` | `OperatorService` keeps each pipeline schedule's recurring cron schedule, `pipeline-schedule-<id>` (`internal/adapters/timers`, ADR 0003 "Pipeline schedules"). |
| `api` | `iam:PassRole` | `<timers_role>` | Every pipeline schedule runs as the Scheduler's role, passed only to Scheduler. |
| `api` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group. |
| `api.rotation` | `kms:GenerateMac` | `<previous_hash>` | Derives the key of the request-hash key a rotation replaced, only with `previous_request_hash_key` set ("Secrets"). |
| `reactor` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, `dynamodb:ConditionCheckItem`, `dynamodb:Query`, `dynamodb:BatchGetItem` | `<table>` | `internal/store` calls on the table through the handlers `cmd/reactor` wires. |
| `reactor` | `dynamodb:Query` | `<table>/index/by_parent`, `<table>/index/limited` | Lists a pipeline's unfinished builds of a branch on `by_parent`, to cancel or skip those a new build supersedes, and offers a concurrency group's next job on `limited`. |
| `reactor` | `dynamodb:DescribeStream`, `dynamodb:GetRecords`, `dynamodb:GetShardIterator` | `<stream>` | Its event-source mapping reads the table's stream (<https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSLambdaDynamoDBExecutionRole.html>). |
| `reactor` | `dynamodb:ListStreams` | `*` | The same mapping lists streams, an action with no resource type (<https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html>). |
| `reactor` | `s3:GetObject`, `s3:PutObject`, `s3:PutObjectTagging` | `<store>/graphs/*` | Reads and writes build graphs when it evaluates, applies an upload or triggers a build, and tags the graph an upload replaced, or one a lost write left, for the retired-graph expiry. |
| `reactor` | `ssm:PutParameter`, `ssm:DeleteParameter` | `<parameters>/thresh/env/*` | Publishes and withdraws each environment's acquisition token ([Credentials](#credentials)). |
| `reactor` | `kms:Sign` | `<signing_key>` | Signs acquisition tokens (`internal/creds`). |
| `reactor` | `sqs:SendMessage` | `<queue_thresh_log_compaction>`, `<queue_thresh_scheduling_fifo>`, `<queue_thresh_timers>`, `<queue_thresh_stream_recovery>`, `<queue_thresh_events_fifo>` | Enqueues compactions, scheduling passes and deadlines within 15 minutes, and publishes each build and job change to its pipeline's event log (`internal/adapters/eventlog`); the stream mapping sends a discarded batch's range to `thresh-stream-recovery` (<https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html>). |
| `reactor` | `scheduler:CreateSchedule`, `scheduler:UpdateSchedule`, `scheduler:DeleteSchedule` | `<schedules>` | Arms and disarms deadlines more than 15 minutes away as schedules (`internal/adapters/timers`). |
| `reactor` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | `<queue_thresh_ec2_events>` | Its event-source mapping consumes EC2's instance state changes and Spot interruption warnings, which an EventBridge rule delivers only with `backend = "ec2"`. |
| `reactor` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | `<queue_thresh_events_fifo>` | Its event-source mapping consumes the build and job changes it published, and its event-log writer appends them to their pipelines' logs (ADR 0003, "Event history"). |
| `reactor` | `iam:PassRole` | `<timers_role>` | Every schedule it arms runs as the Scheduler's role, passed only to Scheduler. |
| `reactor` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group. |
| `reactor.github` | `ssm:GetParameter` | `<parameters>/thresh/github/app-private-key` | Reads the GitHub App's private key, to report webhook builds' commit statuses, only with `github_app_id` set (`docs/webhooks.md`). |
| `reactor.ec2` | `ec2:CreateFleet`, `ec2:RunInstances`, `ec2:CreateLaunchTemplate` | `<ec2>:*`, `<ec2_region>::image/*`, `<ec2_region>::snapshot/*` | Launches each environment as an instant Spot fleet from a launch template it creates once per settings, only with `backend = "ec2"` (ADR 0002, "EC2 Fleet backend"). |
| `reactor.ec2` | `ec2:CreateTags` | `<ec2>:*`, `<ec2_region>::image/*`, `<ec2_region>::snapshot/*` | Tags an environment's instance, volume and launch template as it creates them, and nothing else: `ec2:CreateAction` is `CreateFleet`, `RunInstances` or `CreateLaunchTemplate`. |
| `reactor.ec2` | `ec2:DescribeInstances`, `ec2:DescribeImages`, `ec2:DescribeLaunchTemplates`, `ec2:DescribeLaunchTemplateVersions`, `sts:GetCallerIdentity` | `*` | Finds an environment's instance, the newest environment image and its launch template; actions with no resource type (<https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html>). |
| `reactor.ec2` | `ec2:TerminateInstances` | `<ec2>:instance/*` | Ends an environment: only an instance tagged `thresh:deployment` with the deployment's name. |
| `reactor.ec2` | `iam:PassRole` | `<environment_role>` | Every environment boots with the bootstrap identity, passed only to EC2. |
| `reactor.ec2` | `ssm:AddTagsToResource` | `<parameters>/thresh/env/*` | Tags an acquisition token with its instance's ARN, the only instance whose bootstrap identity may then read it. |
| `scheduler` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, `dynamodb:Query`, `dynamodb:BatchGetItem` | `<table>` | `internal/store` calls on the table from the scheduling pass and reservations; it builds no condition check. |
| `scheduler` | `dynamodb:Query` | `<table>/index/runnable_pipeline` | Reads a pipeline's runnable heads on `runnable_pipeline`. |
| `scheduler` | `sqs:SendMessage` | `<queue_thresh_scheduling_fifo>`, `<queue_thresh_timers>` | Re-enqueues a capped pass or a dead-lettered activity check, and arms queue backoff and the spending month within 15 minutes. |
| `scheduler` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | `<queue_thresh_scheduling_fifo>`, `<queue_thresh_scheduling_dlq_fifo>` | Its event-source mappings read the scheduling queue and its dead-letter queue (<https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSLambdaSQSQueueExecutionRole.html>). |
| `scheduler` | `scheduler:GetSchedule`, `scheduler:CreateSchedule`, `scheduler:UpdateSchedule`, `scheduler:DeleteSchedule` | `<schedules>` | Arms queue backoff and the spending month further out, and keeps the reconciler's rate schedule, reading it before replacing it. |
| `scheduler` | `iam:PassRole` | `<timers_role>` | Every schedule it arms runs as the Scheduler's role, passed only to Scheduler. |
| `scheduler` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group. |
| `timers` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, `dynamodb:ConditionCheckItem`, `dynamodb:Query`, `dynamodb:BatchGetItem` | `<table>` | `internal/store` calls on the table when a deadline expires a job, an environment or a build, and from the reconciler's sweep. |
| `timers` | `dynamodb:Query` | `<table>/index/due`, `<table>/index/by_parent`, `<table>/index/limited`, `<table>/index/runnable_age` | Sweeps overdue deadlines on `due`, a deployment's concurrency groups and queues on `by_parent`, offers a group's next job on `limited`, and reads each queue's oldest runnable job on `runnable_age`. |
| `timers` | `s3:GetObject` | `<store>/graphs/*` | Reads a build's graph when its lifetime ends it. |
| `timers` | `s3:PutObject`, `s3:PutObjectTagging` | `<store>/graphs/*` | Writes the graph of a build a pipeline schedule submits when it is too large for its item, and tags one a failed submission left, as the API does (`items.Submissions`). |
| `timers` | `sqs:SendMessage` | `<queue_thresh_scheduling_fifo>` | Enqueues scheduling passes for queue backoff and the spending month. |
| `timers` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | `<queue_thresh_timers>` | Its event-source mapping reads the timers queue. |
| `timers` | `ssm:GetParametersByPath`, `ssm:DeleteParameters` | `<parameters>/thresh/env`, `<parameters>/thresh/env/*` | The reconciler's sweep lists the acquisition tokens and deletes those of ended environments (`provision.TokenSweep`). |
| `timers` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group. |
| `compactor` | `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:Query` | `<table>` | Reads a log's chunk items and claims and records the compacted log; nothing else. |
| `compactor` | `s3:GetObject`, `s3:PutObject`, `s3:AbortMultipartUpload` | `<store>/logs/*` | Reads chunks and writes the compacted log and its offset table, a multipart upload's create, part and complete calls among them, and aborts an upload it abandons (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html>). |
| `compactor` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | `<queue_thresh_log_compaction>` | Its event-source mapping reads the compaction queue. |
| `compactor` | `logs:CreateLogStream`, `logs:PutLogEvents` | `<log_group>:*` | Its log group. |

Beyond the table:

- **Not scoped by resource**: only `dynamodb:ListStreams`, which the reactor's stream mapping needs and which has no resource type.
- **Event-source mappings** need their reads on the role of the function they invoke: `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:GetQueueAttributes` on an SQS source (<https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSLambdaSQSQueueExecutionRole.html>); the four stream actions, and `sqs:SendMessage` on the on-failure destination, on a stream source. Partial batch responses add none. The queues use SQS-managed encryption, so the roles need no `kms:Decrypt` for them.
- **Logs**: the module creates each log group, so a role has `logs:CreateLogStream` and `logs:PutLogEvents` on its own group and not `logs:CreateLogGroup`. AWS documents `logs:PutLogEvents` as what a function needs for a log group that exists (<https://docs.aws.amazon.com/lambda/latest/dg/monitoring-cloudwatchlogs-loggroups.html>); that it needs nothing more is **unverified**, and the sandbox deployment (thresh#107) verifies it.
- **Parameter Store** values are encrypted with the AWS-managed `aws/ssm` key, which grants decryption to every principal in the account (<https://docs.aws.amazon.com/systems-manager/latest/userguide/sysman-paramstore-access.html>), so no role names a KMS action for them. The same grant lets the api's role decrypt a secret it lists; only its adapter keeps it to names. That `aws/ssm` likewise allows the encryption `ssm:PutParameter` needs is **unverified**; thresh#107 verifies it.
- **The Scheduler's role**, which the schedules the reactor and the scheduler arm run as, may only `sqs:SendMessage` to the timers queue, and only Scheduler in the account may assume it (`contrib/terraform/modules/data`).
- **The job-runner role** that workload identity narrows ([Workload identity](#workload-identity)) must trust the edge's role for `sts:AssumeRole` and `sts:TagSession`; the module doesn't create it yet.
- **Not wired yet**: the functions keep their schedules in the group `THRESH_SCHEDULE_GROUP` names, but the module doesn't set it, so they arm them in Scheduler's default group, which `<schedules>` and `<pipeline_schedules>` name, not the group the module creates (`docs/deployment.md`, "Schedule groups"); and the code keeps every parameter under `/thresh/`, whatever the deployment's name, so two deployments in one account share those paths.

An idle deployment's cost, R17's, is in `docs/capacity.md`, "Idle cost"; the functions' log groups keep events for `log_retention_days`, 30 by default, which bounds what they store.

## Credentials

Every opaque token is its prefix followed by 32 random bytes in unpadded base64url (43 characters). The body sits inside the agent redactor's accepted alphabet and its 24-to-2,048-byte length window, so the unmodified agent redacts the token from job logs by prefix alone (`docs/specs/002-authentication-and-credentials.md` "Token formats"). Thresh stores every token only as its SHA-256 hash, in the credential item `CRED#<sha256 of token>` (`docs/data-model.md`), with its subject, scope, expiry and, once revoked, `revoked_at`.

| Credential | Format and prefix | Scope | Lifetime | Storage at rest | Revocation trigger | Operations |
|---|---|---|---|---|---|---|
| Acquisition token | `bkjat_` then a compact JWS, ES256, signed through the key port; claims `sub` (environment), `job`, `jti`, `exp` | one environment and one job | from `Provision` until the environment's boot deadline (the acquire window) | hash of the whole token; the plaintext only in the delivery parameter below, deleted at registration | the environment's agent acquires the job; the environment is `terminated` or `failed` | `agent.register` only |
| Agent access token | `bkaa_`, opaque | one environment, through its one registered agent | from registration until the environment is `terminated` or `failed` | hash | the environment is `terminated` or `failed`; a repeated registration replaces it | connect, disconnect, heartbeat, ping, acquire, the graceful-stop report; job lifecycle calls only for the environment's own job (ADR 0002) |
| Job token | `bkaj_`, opaque | one job attempt | from acquire until the job's outcome; then `finish` only, until the environment is `terminated` | hash | the job reaches an outcome (`finish` excepted); the environment is `terminated` | the job-scoped operations in [Isolation](#isolation), and the workload-identity endpoint |
| Native API token | `thr_`, opaque | one of `read`, `submit`, `operate`, and for `read` and `submit` optionally named pipelines | from issue until it is revoked, or reaches the expiry the operator may set at issue | hash | the operator revokes it; it expires | the native API procedures its scope allows (ADR 0006) |

### Acquisition token

The acquisition token is a JWT because the upstream format is one (`bkjat_`, "a JWT, up to several hundred bytes") and because the edge can reject a forged or expired token by its signature before it reads DynamoDB. It is still looked up by hash on every use, so revocation never depends on expiry.

It reaches the environment by reference, never by value, because user data, task definitions and environment listings are readable by more than the environment. The control plane writes it to an SSM Parameter Store SecureString parameter, `/thresh/env/<envID>/acquisition-token`, and the backend passes only the parameter's name (`EnvSpec.BootstrapCredential`, ADR 0002). The environment reads it with its bootstrap identity: on EC2, the deployment's one environment instance profile, whose policy allows `ssm:GetParameter` on `/thresh/env/*` only where the parameter's `thresh:instance-arn` tag equals the `${ec2:SourceInstanceARN}` policy variable, and the reactor tags each token with its instance's ARN once the fleet names the instance (`contrib/terraform/modules/network`; the aws suite's `ec2scope` spec shows each of two instances reads its own token and is denied the other's); locally, the Compose stack's Moto SSM, which authorizes everything. The parameter is deleted when the environment registers, or when it is torn down without having registered: the reactor deletes it on the environment's record entering `bound`, and on its entering `terminated` or `failed` when no agent registered, and revokes the environment's tokens on the latter either way (`internal/adapters/acquisition`, `provision.Provisioner.Registered` and `Gone`). A delete Parameter Store throttles is left, not retried: the revocation is what stops the token once the environment is gone, since the edge refuses a revoked or expired acquisition token, and the reconciler's sweep deletes the parameters of ended environments later (`provision.TokenSweep`, ADR 0003 "Reconciler"). A token left so between registration and acquire is still usable by its own instance, the only one whose bootstrap identity may read it, until the acquire spends it. The sweep runs in the timers function, which needs `ssm:GetParametersByPath` and `ssm:DeleteParameters` on `<parameters>/thresh/env` and `<parameters>/thresh/env/*`. A sweep the parameter store refuses, for want of those or for any other reason, is logged as an error and left for the next pass, without failing the pass, since the timers queue would deliver a failed pass again. The edge never touches SSM, so it needs no SSM permission. The reactor's `acquisition_token_ttl_seconds`, 600 by default, sets the token's `exp`; it is configured apart from the acquire window, which no code arms yet, and must not exceed it. An environment that ends while its token is being published has it withdrawn and revoked again by `Launch`, since `Gone` may have run before the token existed.

**Registration is usable once, with one exception for a lost response.** The agent retries `register` for up to five minutes and sends no deduplication handle (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay"), so a registration whose response was lost arrives again with the same token. Until the environment's agent acquires its job, a repeated registration with the same token returns the same agent with a new access token and revokes the previous access token; at most one access token per environment is ever live. Once the job is acquired, the token is spent: registration answers `401` and the agent exits 1 (`docs/specs/002-authentication-and-credentials.md` "Registration token"). A real agent never sees this, because it registers before it acquires; only a copy of the token does.

The answers for `agent.register` are checked in this order, so each case has one answer:

1. a token that fails its signature, is expired, is unknown, or is revoked (spent by acquire, or its environment `terminated` or `failed`): `401`;
2. a valid token whose environment is `draining`, or whose job has an outcome or is not the job the token names: the `422` whose message is exactly `Job is not eligible for job acquisition registration`, so the agent exits 27 (ADR 0002);
3. otherwise, before acquire: the environment's agent, with a new access token.

This reads R24's "usable once for registration" as "yields at most one live agent registration": a replay before acquire replaces the registration rather than adding one, and the token is spent at acquire.

### Agent access token

It stays valid through `draining`, because the edge answers the draining environment's pings with `disconnect` in a `2xx` (ADR 0002), and the agent has no way to refresh a token (`docs/specs/002-authentication-and-credentials.md` "Agent access token"). It is revoked when the environment is `terminated` or `failed`.

### Job token

Thresh issues a job token on every acquire, so job code never holds the agent access token (Q-002-06). The token is valid from acquire until the job reaches an outcome. That resolves Q-002-04 for Thresh: an outcome revokes it.

**The `finish` exception.** A `finish` retried after its response was lost must still succeed (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay", Q-007-04). After the job's outcome the token is still accepted for `job.finish` on its own job, and nothing else, until the environment is `terminated`:

- a replay identical to the accepted `finish` answers `200`;
- a `finish` with a different body answers `422`;
- a first `finish` after a server-decided outcome (`canceled`, `timed_out`, `lost`) answers `422`, which the agent takes as final (`docs/specs/007-job-execution-lifecycle.md` job.finish).

The window is the teardown grace, a few seconds after an outcome (ADR 0002, ADR 0003), not the agent's whole retry budget: once the first `finish` is accepted, a replay that never arrives changes nothing, and `Terminate` ends the agent anyway. Once the environment is `terminated`, `finish` answers `401` like every other operation.

Every other job-token call after the outcome answers `401`. For `pipeline.upload`, that is the status whose remedy text tells the user to "run the upload in the job the token belongs to, while it is running" (`docs/specs/002-authentication-and-credentials.md` "Job token", `docs/specs/010-pipeline-uploads.md`).

### Native API token

The operator issues it with `OperatorService.CreateToken` (ADR 0006), with one scope, optionally an expiry, and, for a `read` or `submit` token, optionally the pipelines it is restricted to; an `operate` token is never restricted. A token carries exactly one scope, and each scope implies the ones before it: `read`, then `submit`, then `operate` (ADR 0006, R31). There is no RBAC.

Every call presents it as `Authorization: Bearer <token>`. `internal/api.Authenticate` reads the token's credential item with a strongly consistent read on every call, and nothing caches it, so a revocation applies to the next request. A `Watch` stream already open isn't checked again: it runs on until it ends, at most 14 minutes later (ADR 0006), and the client's reconnection is refused. A call with no token, or one that is unknown, expired, revoked or of another kind, fails with Connect `unauthenticated`; a call outside the token's scope fails with `permission_denied`, naming the scope it needs. Both fail before any other state is read, and both carry the reason and next step of Workshop's `rpcerror`. The kinds never cross: an agent, acquisition or job token is refused by the native API, and a native API token is refused by the edge with `401`, by prefix and by its credential item's kind. A pipeline restriction narrows `read` and `submit` to those pipelines' builds; each handler that reaches a build applies it from the token `api.PrincipalOf` returns.

`CreateToken` returns the token once. Its idempotency receipt is committed in the transaction that writes the token's items, and holds the response without the token, so a repeat of the request answers with the token's description alone and no bearer: a caller that lost the first response revokes that token and issues another. The receipt store never holds a token. Neither the token nor its hash is logged: the access log records the caller as `token:<tokenID>`, and a failed read or write of any credential, a native API token's or an agent, acquisition or job token's, reports the failure without the item's key, which holds the hash.

**The first operator token.** No token can issue the first one, so it is written out of band, straight into the table, by someone who can already write to it. Locally, `go run ./cmd/thresh-dev bootstrap-token --scopes operate` writes it into the local stack's table, through the stack's DynamoDB endpoint only, and prints it once. In AWS, the deployer does the same with their AWS credentials, which IAM on the table already trusts: `threshctl -aws token --scopes operate --table <table>` writes the token's `TOKEN#` and `CRED#` items in one transaction, through `items.APITokens.Create`, and prints the token once (`docs/deployment.md`). Every later token is issued through `CreateToken` with an `operate` token.

## Isolation

A job token may reach exactly the following. Everything else is denied.

1. **Its own job.** Its lifecycle (`start`, `finish`, `job.state`, captured errors, promise failure), its log chunks, `job.update`, `pipeline.upload` into its own build, its job-scoped annotations, artifact upload to its own job, its OIDC tokens and repository credentials, and `agent stop` for its own environment's agent. `agent pause` and `agent resume` are accepted and change nothing: pause is inapplicable to an acquire-job agent (ADR 0002), so they are `inapplicable` in `docs/compatibility/matrix.yaml`, and the edge refuses them with any credential but a job token.
2. **Its own build.** Meta-data (get, set, exists, keys) through `builds/{id}/data/*` with its build's ID, or through `jobs/{id}/data/*` with the ID of any job of its build; build-scoped annotations; artifact search and download across the build; `step.get`, `step.update` and `step.cancel` on steps of the build; and `build.cancel` of the build. An empty `build_id` means its own build (`docs/specs/011-build-metadata-annotations-steps.md`).
3. **The build that triggered its build**, read only: that build's artifacts (search and download) and meta-data (get, exists, keys). Only the direct parent: a job that triggers a child build can't read the child's data. The build's `triggered_from_build_id` (`docs/data-model.md`) names its parent; a read names the parent by its build ID or the ID of any of its jobs, as for the job's own build, and every write still reaches only the job's own build.
4. **Its pipeline's cache scope** in the default registry of its pipeline's cluster (`docs/specs/013-cache.md`), which `~` names. The server derives every entry's scope from the job's pipeline, so a job reads and writes only entries its own pipeline's jobs wrote; entries cross builds and branches of one pipeline by design, never pipelines (`docs/compatibility/decisions.md` Q-013-05). The archives are in the cache bucket under `<pipelineID>/`, the only prefix of it a job's session reads or writes ([Workload identity](#workload-identity)), so a job on a queue without workload identity can use the registry but not the store. Listing isn't confined: the session lists the whole cache bucket, so a job can learn other pipelines' IDs and their archives' digests, though not read the archives. S3 answers a `GetObject` of a missing key `404` only to a caller allowed `ListBucket`, and `403` to any other, and the agent expires an entry only on a `404` ([S3 `GetObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)); a `GetObject` carries no `s3:prefix`, so the grant can't be narrowed to the pipeline's prefix.
5. **Secrets** its pipeline and cluster permit, under [Secrets](#secrets) (Q-012-11).

This deliberately narrows Buildkite's default, which lets a job token create, read and update meta-data, create, update and remove annotations, and upload and download artifacts for any job in the same cluster (`buildkite/docs` `pages/agent/self_hosted/tokens.md` L382-L386). It answers Q-002-05 and Q-011-04 for Thresh: another job of the same build is reachable only through build-scoped data, and other builds only through the trigger link, read only.

**Denials answer `403`, never `404`.** The edge resolves each identifier in the request only within the set the token may reach: its job, its build and the build that triggered it. An identifier that doesn't resolve there answers `403` whether or not it exists elsewhere, so a `404` never reveals whether another build's object exists. A step key or a job ID is looked up within that set, never globally. A `404` is answered only inside the policy, where the operation's spec requires it:

- `metadata.get` on a key its own build never set (`docs/specs/011-build-metadata-annotations-steps.md`);
- a cache miss on peek or retrieve, which must be a `404` with the exact message `Cache entry not found`. A cache policy denial is reported the same way, as a miss (`docs/specs/013-cache.md`).
- `secrets.get`, which answers every refusal, a key the job may not read or one that doesn't exist, another job's ID or an unknown one, with the same `404` and the message `Secret not found or access denied`, as upstream's servers do (`docs/specs/012-secrets-oidc-repository-credentials.md` "Status codes and error semantics"). That leaks nothing either, because a denial and a miss can't be told apart.
- `pipeline.upload_status` on its own job for an upload that job never made, which Thresh answers as an unknown upload; the agent treats a `404` on this poll as transient and retries it (`docs/specs/010-pipeline-uploads.md` "404 while the change is being created", Q-010-03).

One consequence is documented, not avoided: `metadata.set_batch` retries every status except `401` and `404` for about 233 s, so a denied cross-build batch fails only after that budget (`docs/specs/011-build-metadata-annotations-steps.md`, retry table).

**Every node that adds an agent-edge or native-API operation includes at least one negative-authorization acceptance criterion: a wrong credential kind, another job's token, an expired or revoked token, or an insufficient scope.** [Isolation evidence](#isolation-evidence) runs those negatives across every job-scoped operation (R25).

### Isolation evidence

`cmd/edge/isolation_integration_test.go` (`mise run test -- --label-filter='integration && isolation'` against `mise run dev:up`) runs every operation that `docs/specs/coverage-manifest.yaml` gives a `job-access-token` credential and `docs/compatibility/matrix.yaml` marks `supported`. It calls each as the pinned agent's API client does, through the stack's edge, from a job running on a synthetic agent. The targets are another job of the same build, a job of another build of the same pipeline, a job of another pipeline, and identifiers that exist nowhere. It reads the list from both files at run time, so a newly supported operation without a row fails the suite; `cmd/edge/isolation_coverage_test.go` flips one operation to `supported` in a copy of the matrix and observes that failure.

A refused row expects one status and `{"message": ...}` body, the same for a target that exists and one that doesn't, and reads the target through the domain layer before and after the attempt: its build snapshot, meta-data, annotations, artifacts, log, cache entry and pending cache upload, which must be equal. A job token naming another job's ID answers `403` on every job path, as above; a job path that decodes its body before resolving the job answers a malformed body `400` or `422` first, which says nothing of the target. Every target that exists holds what its row asks for, a secret in its pipeline, a committed cache entry and an uncommitted upload, so a refusal is the cross-reference's, never a miss.

The cross-references it asserts as permitted, each by its rule:

- rule 2, with another job of the same build: meta-data set, get, exists and keys, each read through both `jobs/{id}/data/*` and `builds/{id}/data/*`; build-scoped annotation create and remove; artifact search; `step.export`, also with no `build_id`, which names a step of the caller's own build; `step.update`, `step.cancel` and `build.cancel`. Meta-data set and batch set, annotation create and step cancel are also read back through the domain layer;
- rule 4, with another job of the same build or of another build of the same pipeline: cache peek and retrieve of that job's entry. With a job of another pipeline, cache peek and retrieve miss, commit of its pending upload answers `404` `Cache upload not found`, and expire, confirm and create act on the caller's own pipeline's scope, leaving the other pipeline's entry and upload unchanged.

`agent.stop` and `cache.registry.get` name no object, so they have no cross-reference rows; the suite reads the caller's own registry, and its own secret, to show those calls succeed. `thresh.workload_credentials` also takes a job token and names no object, and isn't in the coverage manifest, so no row covers it; [Workload identity](#workload-identity) describes it.

Every operation is also called with three credentials it doesn't accept, each changing nothing:

- a finished job's token, once its environment is terminated, against its own job: `401` and `credential is invalid, expired or revoked`, `finish` included. Before termination, the token is still accepted for `finish` alone, which `internal/edge/jobs` specifies;
- a malformed job token: the same `401`;
- an agent token of an environment that holds no job, each operation with its own expected answer: `401` `this credential kind can't call this operation` from a route that takes no agent token. A route that does take one refuses a job the environment doesn't hold as a target: `401` on `start`, `job.state`, `finish`, log chunks and `pipeline.upload`, where the agent cancels its job on a `401`; `404` on `pipeline.upload_status`, as for an unknown upload, since an agent token is outside the job token's "never `404`"; and that route's `403` elsewhere.

### Jobs on an EC2 environment

An EC2 environment is one instance for one job, terminated after it, and the instance is the security boundary. Inside it a job may do what a job on GitHub's or Buildkite's hosted runners may: it runs as `buildkite`, uid 10001, which has passwordless sudo, and it may run containers with rootless podman, which maps a container's users onto `buildkite`'s 65,536 subordinate IDs from 100000. Nothing the job does inside the instance meets another job. What it can reach beyond the instance is what the instance holds: its own agent's tokens, its job's workload identity, and the bootstrap identity, which reads only the instance's own acquisition-token parameter, deleted when the agent registers ([Acquisition token](#acquisition-token)).

### Artifact URLs

An artifact's bytes move between an environment and the S3 store through URLs the edge presigns, never through the edge, and none of them carries a credential of the job's (`docs/specs/009-artifacts.md`). Each artifact is its own object, `artifacts/<buildID>/<jobID>/<artifactID>`, so a job writes only the objects its own creates named, and no more bytes than they stated: a form upload's POST policy admits exactly that key, the size and the content type the create stated, and a part URL names one part of one multipart upload of that key and signs the part's length, the share of the stated size the agent's even split gives it. A multipart object is whole only once its finish completes the upload from every part, and a finish whose upload is gone is recorded only if the object it left is the stated size. A search answers download URLs only for the finished artifacts of a build the job may read. A create for a custom destination names one the agent uploads to itself (`s3://`, `gs://`, `rt://` or an Azure Blob container), and Thresh moves none of its bytes; any other destination is refused, so no job hands a later job of its build a URL to fetch. Nothing compares a finished object's bytes with the sums the agent stated: Thresh doesn't read them, and the agent downloading a Buildkite-hosted artifact hashes it without comparing (`docs/specs/009-artifacts.md`, "artifacts.storage.download"), so a job that needs that assurance checks the sums itself, as `buildkite-agent artifact shasum` allows. Every presigned URL lasts at most an hour (`artifact_url_expiry_seconds`, which the edge refuses above 3,600), and no longer than the session of the function that signed it ([Workload identity](#workload-identity)). Until then it is a bearer credential for its one object, readable by anyone the job passes it to.

## Keys

One key port, in `internal/creds`, holds every signing key (R26):

```go
type Keys interface {
	// Sign returns an ES256 JWS signature over payload with the key keyID.
	Sign(ctx context.Context, keyID string, payload []byte) ([]byte, error)
	// PublicKeys lists every key that may have signed a live token.
	PublicKeys(ctx context.Context) ([]PublicKey, error)
}

type PublicKey struct {
	ID  string
	Key *ecdsa.PublicKey
}
```

- **In AWS**: a KMS asymmetric key with key spec `ECC_NIST_P256` and signing algorithm `ECDSA_SHA_256`, which is JWS ES256. `Sign` calls KMS `Sign`. ECC `Sign` and `Verify` share a quota of 1,000 requests per second per account and Region (<https://docs.aws.amazon.com/kms/latest/developerguide/requests-per-second.html>), and each key costs $1 a month (<https://aws.amazon.com/kms/pricing/>). Edges verify against the cached public key, never with KMS `Verify`.
- **Rotation** adds a new key, publishes both public keys, switches signing to the new one, and removes the old key after the longest-lived token it signed has expired.
- **Locally**: a file-backed provider that generates a P-256 key on first use and keeps it in the Compose project's volume, so each Compose project has its own key.

The edge serves `GET /.well-known/openid-configuration` and `GET /.well-known/jwks` at the domain root (ADR 0006), to any caller: they are the only routes no credential guards (see [Ingress authentication](#ingress-authentication)). The JWKS lists every public key the port reports, so a key rotated out of signing stays published while tokens it signed may still be live, and relying parties may cache both documents for five minutes. Locally, `keys.RotateLocal` adds a new key to the front of the key file and keeps the old ones after it; an edge signs with the new key from its next start. OIDC tokens use the same port, under [OIDC tokens](#oidc-tokens).

## Secrets

Secrets live in SSM Parameter Store as `SecureString` standard parameters, which carry no charge (<https://docs.aws.amazon.com/systems-manager/latest/userguide/parameter-store-advanced-parameters.html>), encrypted with the account's AWS-managed `aws/ssm` key. Locally they live in Moto's SSM (ADR 0007).

A secret belongs to a cluster, `/thresh/secrets/cluster/<clusterID>/<key>`, or to a pipeline, `/thresh/secrets/pipeline/<pipelineID>/<key>`. That scope is the whole of a secret's policy: `OperatorService` names a secret by its `cluster_id` or its `pipeline_slug` and its key, and a secret a single pipeline may read is that pipeline's, rather than a cluster's secret with an allow-list of pipelines. A job's read then takes at most two parameter reads and no record of who may read what. Each secret also has a record in the table, `SECRET#<kind>#<scopeID>` / `KEY#<key>`, with its creation and last write times and never its value, which `ListSecrets` reads. A write records the secret before it writes the value, and a delete removes the value before the record, so no value is readable that the list doesn't show. A write that failed between the two leaves a record the list shows without an update time: an update of the key finishes it, and so does a create when no value was written. A create writes the value with Parameter Store's create-only put, never over one, so of two concurrent creates one is refused, and a create over a value with no finished record is refused, leaving that record listed for an update to replace. A write whose record a concurrent delete removed after its value was written removes the value again and answers not found, so a race leaves a listed key without a value, never a value without a listed key. The idempotency receipt of a secret's create or update holds its response, which has no value, and a hash of the request, which does: the interceptor compares a repeat's hash with it to refuse a changed request under a reused `request_id` (`workshop/idempotency`). The hash is an HMAC-SHA-256 under a key the API derives at each cold start as the MAC of a fixed label (`kms.HashLabel`) under the KMS HMAC key `thresh-request-hash` (`internal/infra/defs.RequestHash`), which only the API may use, so a reader of the table who can't call that key can't confirm a guess of a value, however low its entropy. That holds for receipts written under the key; one written before it was set holds an unsalted SHA-256 until DynamoDB deletes it, and the API still answers a repeat from it. The key's material never leaves KMS and nothing derived from it is stored, so the key never rotates automatically: new material would refuse every live receipt as `key_reused`. The API refuses to start in a deployment without it (`THRESH_KMS_HASH_KEYS`); the Compose stack's key is in Moto. A job may read a key from its own pipeline, or from the cluster of its queue; a pipeline key shadows a cluster key of the same name. Parameter Store limits how fast an account may read parameters (<https://docs.aws.amazon.com/general/latest/gr/ssm.html#parameter-store>); a throttled read answers `500`, which the agent retries up to three times per key before it fails the job. That is the policy Q-012-11 asks for: `secrets.get` may request any key at runtime, so a step's declared `secrets` decide what the agent fetches automatically, never what the job may read. Any key outside the policy answers as a missing key does, with `404` and the same message, whether or not it exists ("Isolation").

The GitHub App's private key, `/thresh/github/app-private-key`, is read by the reactor, which reports webhook builds' commit statuses with it (`docs/webhooks.md`, "Commit statuses"), and by the edge, which mints each job's `GITHUB_TOKEN` for its pipeline's repository with it. Its holder can mint installation tokens with every permission the app is granted, on every repository the app is installed on; the edge narrows each job's token to that job's own pipeline repository and to reading its contents, so a job reads its repository and no other (`docs/webhooks.md`, "Private repositories"). To rotate it, generate a second key on the app, put it in the parameter, and update the reactor's and the edge's configuration, which applying the deployment with any change to their environment does, so that every running instance is replaced and reads the new key. A running instance can last hours otherwise. Only then delete the first key on GitHub: an instance still holding it can't mint tokens, and reports nothing or gives jobs no `GITHUB_TOKEN` until it is replaced.

To rotate the request-hash key in a deployment:

1. Note the current key's ARN, `tofu output -json request_hash_key`.
2. Release it from the state without deleting it, `tofu state rm 'module.data.aws_kms_key.this["thresh-request-hash"]'`, and set `previous_request_hash_key` to its ARN.
3. Apply. The module makes a new key, points the alias at it, sets `THRESH_KMS_HASH_KEYS` to the new key then the old, and lets the API call `kms:GenerateMac` with both, so a repeat whose receipt was hashed under the old key is still answered from it.
4. Wait until DynamoDB has deleted every receipt written before the rotation: a receipt expires after 24 hours, and DynamoDB deletes an expired item within a few days of its expiry (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html>), and the API answers from it until then.
5. Set `previous_request_hash_key` back to null, apply, and schedule the old key's deletion with `aws kms schedule-key-deletion`.

A repeat whose receipt was hashed under a key the API no longer holds is refused as `key_reused`, and a new `request_id` does the work again.

### Redaction

Thresh never logs a token, a secret value or a request or response body (R27):

- the structured logger drops fields on a deny-list (`authorization`, `token`, `access_token`, `secret`, `value`, `body`) before they are written;
- error values never carry a credential or a body;
- tests set sentinel values for every token and secret and assert that no captured log line contains them.

The agent's prefix-based redaction covers job logs for the `bk…_` tokens above.

## OIDC tokens

A job's token requests an OIDC token for its own job through `oidc.token` (`docs/specs/012-secrets-oidc-repository-credentials.md`), which the job trades with a relying party such as AWS STS `AssumeRoleWithWebIdentity`.

- **The issuer** is the edge's `oidc_issuer` setting: the deployment's custom domain, `https` with no port and no query, as IAM requires of a provider URL (<https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html>). An issuer may have a path, which an IAM policy naming the provider must then include in its `oidc-provider` ARN (same page). An edge with no issuer set serves no OIDC route.
- **The signature** is ES256, through the key port, which IAM accepts (same page). Upstream's tokens are RS256 in its test fixture, which the agent never reads.
- **The claims** come from the job's records, read strongly consistent, never from the request, which only selects claims, the audience and the lifetime. They are the claims Buildkite documents (Q-012-04 in `docs/compatibility/decisions.md`). A claim the job has no value for is left out, and a request naming one is refused. Records are not all the control plane's own: `agent_tag:NAME` is what the agent reported at registration, and `build_branch`, which the default `sub` joins with colons, is what the build's submitter sent, so a relying party's policy should match identifiers such as `pipeline_id` rather than those.
- **The issuer setting** is checked when the edge starts. A local stack sets `oidc_insecure_issuer`, which lets the issuer be `http` and name a port.
- **The audience** is the request's, when it is the default or one of the job's pipeline's `oidc_audiences` in the operator configuration, and the default when the request names none. The default is `https://<issuer host>/<organization slug>`.
- **The lifetime** is 5 minutes by default, as Buildkite's, and at most 1 hour. A token can't be revoked, so it is kept short; a job that needs another asks again, and every request mints a new token.
- **Refusals** answer as Q-012-05 decides: `403` for another job's ID, `401` for a token whose job reached its outcome, and `422` with a message naming what the policy refused.
- **Logging** records each token's `jti`, never the token (R27).

## Workload identity

An environment obtains AWS credentials for its job through STS, scoped to that job (R28):

- **The opt-in.** Only a job on a queue whose template sets `workload_identity` gets credentials; on any other queue the acquire response names no endpoint and the endpoint answers `403`. A deployment enables it by setting the edge's `workload_role_arn` and `workload_credentials_url` together, and a job on an opted-in queue fails to start on a deployment that sets neither.
- **The role.** A deployment-configured job-runner role carries what jobs may do in AWS. Thresh narrows it per job and never widens it. It is a role of its own, never a function's, and grants nothing on Thresh's table, queues or keys: the session policy narrows only the bucket and the `/thresh/` parameters, which jobs share, and leaves everything else to the role. The deployment epic proves a denied request on each of those resources. A resource outside Thresh, such as a KMS key that signs images (`docs/signing.md`), is the role's alone to grant, and a grant conditioned on a session tag reaches only the jobs it names: in the production deployment on 2026-12-18, a job of the pipeline the key's grant names signed with `kms:Sign` through its narrowed session, and a job of another pipeline, with the same role, was refused with `AccessDeniedException`. `test/aws/signing_test.go` repeats the first through cosign.
- **The call.** The control plane calls `AssumeRole` on the job-runner role with:
  - a session policy that limits Thresh-owned resources to the job's own S3 prefix (`jobs/<jobID>/`), its pipeline's prefix of the cache bucket (`<pipelineID>/`, read and write, never delete) and its parameters (`/thresh/jobs/<jobID>/`), and lists the whole cache bucket (see [Isolation](#isolation) item 4): it allows everything outside Thresh's two buckets and its `/thresh/` parameters, which the role alone decides, and inside them only the job's own (`internal/creds/workload`, whose golden spec fixes the policy);
  - session tags for operator policies that key on them:
    - `thresh:job`, `thresh:pipeline` and `thresh:queue`;
    - `thresh:branch`, the branch of the build that began the job's chain of triggered builds;
    - `thresh:pull_request`, `true` when a pull request started that build and `false` otherwise.

    Both come from the chain's origin, which a build records when it is created: a submitted build's own branch and the `BUILDKITE_PULL_REQUEST` it was submitted with, and a triggered build's parent's origin. A trigger step names any branch, commit and environment for the build it creates, so a pull request's job could otherwise start a build of `main` running its own code. Nothing a job sets changes an origin. A build with no origin recorded, one created before Thresh recorded them, is tagged as a pull request with no branch, and a job whose build can't be read gets no session.

    A grant to the default branch alone conditions on both: `thresh:branch` `main` and `thresh:pull_request` `false`, since a pull request's branch may itself be named `main`. A branch that a session tag's value can't hold (at most 256 letters, separators, numbers and `_.:/=+-@`, <https://docs.aws.amazon.com/STS/latest/APIReference/API_Tag.html>) gets no `thresh:branch` tag at all, rather than a shortened one that could name another branch, so no grant on a branch matches it. So does a branch with a space at either end, which might be trimmed into another branch's name. STS limits the packed size of a session's policy and tags together; a long branch with long bucket names could pass that limit, and then the job gets no credentials, logged at the edge;
  - `DurationSeconds` the smaller of 3,600 and the job's remaining timeout, and at least 900.
- **The cache store.** On an opted-in queue the acquire response also sets `BUILDKITE_AGENT_CACHE_REGISTRY` to `~` and `BUILDKITE_AGENT_CACHE_STORE_URL` to `s3://<cache bucket>/<pipelineID>`, with the edge's `cache_region`, its own region when unset, and `cache_endpoint_url` as its `region`, `endpoint` and `use_path_style` (Q-013-09), so the agent's cache commands find the prefix the session reaches through the same credentials.
- **No other identity.** A backend gives the environment no AWS identity but its bootstrap identity: no ECS task role, no static keys. The SDKs prefer `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, static keys and profiles to the full URI, so any of them would bypass the session policy. A job on a queue without workload identity gets no full URI, so on an EC2 environment its SDK resolves the bootstrap identity from the instance metadata service, which the job, running on the instance, reaches like any process there; that identity reads only the instance's own acquisition-token parameter, gone once the agent registered ([Acquisition token](#acquisition-token)). In the production deployment on 2026-12-18 such a job resolved `assumed-role/<name>-environment/<instance ID>` and was refused `kms:Sign` on the image-signing key.
- **The limits** (<https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html>):
  - session policies, inline and managed together, are at most 2,048 characters of plaintext, with up to 10 managed policy ARNs;
  - at most 50 session tags;
  - `DurationSeconds` is 900 to 43,200, capped by the role's maximum session duration;
  - **role chaining caps a session at one hour**, and a request for more fails. Lambda assumes its function's execution role (<https://docs.aws.amazon.com/lambda/latest/dg/lambda-intro-execution-role.html>), so an `AssumeRole` from the control plane uses role credentials to assume another role, which is role chaining (<https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_terms-and-concepts.html>). Neither page says so of Lambda in as many words; this is **inferred**, and the deployment epic verifies it by requesting a 2-hour session from a Lambda.
- **The quota.** STS allows 600 requests per second per account and Region, shared with other STS calls (<https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html>). Each edge Lambda instance caches a job's session in memory until 5 minutes before it expires. Sessions are never written to DynamoDB, because tokens and secrets are stored only as hashes.

**Delivery and refresh.** Because a session lasts at most an hour, a job longer than that needs fresh credentials, and so the credentials are served, not handed over. The job's environment from the acquire response sets `AWS_CONTAINER_CREDENTIALS_FULL_URI` to the edge's `GET /env/credentials` and `AWS_CONTAINER_AUTHORIZATION_TOKEN` to `Token <job token>`. The AWS SDKs' container credential provider calls the endpoint and refreshes before expiry by itself. The agent passes the acquire response's `env` to the job unless `--allowed-environment-variables` filters it (`docs/specs/006-job-acquisition.md`), so environments never set that flag without both names. The endpoint authenticates the job token like any other edge route and returns the job's current session in the provider's JSON shape. `aws-sdk-go-v2` `config` v1.32.17 accepts an `https` full URI on any host and restricts only `http` URIs to loopback and container addresses (`resolve_credentials.go`, `resolveLocalHTTPCredProvider`); other SDKs' rules are **unverified**.

Credentials end with the job: once its token is revoked the endpoint answers `401`, and the session already issued expires within the hour. Presigned S3 URLs signed with temporary credentials expire when those credentials do (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html>), so a URL the control plane signs lasts no longer than its signing Lambda's session, whatever expiry it asks for.

Locally, Moto's STS issues the credentials and accepts any policy, so no session policy is evaluated. The gateway shim also serves the endpoint over `https` on port 8443, with a certificate from a CA it keeps in the stack's `gateway-tls` volume, whose trust directory every environment mounts and names in `SSL_CERT_DIR`, because the Go SDK refuses an `http` full URI on a Compose service name. Both are in `docs/local-limitations.md`. The agent image carries `thresh-aws-identity`, which prints the ARN a job's SDK resolves, as `aws sts get-caller-identity` does, and exits 3 when there are no credentials.

## Ingress authentication

The HTTP API and the REST API (STREAM) hand every request to the same application authentication middleware; neither uses an API Gateway authorizer. The custom domain is the only public entry point: both APIs disable their default `execute-api` endpoints (<https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-disable-default-endpoint.html>, <https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-disable-default-endpoint.html>). The middleware:

1. reads `Authorization: Token <credential>` (the agent's scheme) or `Authorization: Bearer <credential>` (native clients);
2. classifies the credential by prefix, and rejects with `401` a prefix the route does not accept;
3. hashes it and reads its credential item with a consistent read, and rejects with `401` one that is missing, expired or revoked;
4. passes the resolved subject and scope to the handler, which authorizes the operation's identifiers under [Isolation](#isolation).

The GitHub webhook receiver, `POST /webhooks/github`, is an exception: GitHub sends no credential, so it accepts a delivery only when `X-Hub-Signature-256` is the body's HMAC-SHA-256 under the webhook's secret, the SSM parameter `/thresh/webhooks/github`, compared in constant time before the body is parsed or any state is read (<https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries>). A delivery unsigned, wrongly signed, or received while the parameter doesn't exist answers `401`. A delivery may only submit builds of the pipelines its repository names, and never of a pull request from a fork, whose code its author controls (`docs/webhooks.md`). The one secret serves every repository that delivers, so whoever holds it can forge a delivery for any pipeline: it is a credential that submits builds, and every webhook that has it is trusted alike. Each delivery, signed or not, reads the parameter, which Parameter Store's account-wide throughput limit bounds (<https://docs.aws.amazon.com/general/latest/gr/ssm.html#parameter-store>).

The OIDC discovery document and key set under `/.well-known/` are the other exception: relying parties read them with no credential, and they hold only the issuer's metadata and public keys. The router serves them without reading a credential or a body (`Router.RegisterPublic`), and serves nothing else that way.
