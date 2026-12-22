# Capacity

How Thresh decides whether a runnable job may have an environment, and what a deployment needs to run 1,000 of them at once on AWS. [ADR 0005](adr/0005-capacity-and-scheduling.md) records the decisions; this page states what the implementation does with them, and the analysis below sizes a deployment at the design envelope of 1,000 concurrent environments ([R36](requirements.md)).

The analysis's model runs nothing on AWS. Its workload comes from the local load suite's report, `docs/load/report.md`, generated from commit `f2c4df2`, and its limits and prices from AWS's documentation and pricing pages for `us-east-1`. **Every figure in the analysis carries its source:** a footnote naming the AWS page and the date it was read, a link to the report's scenario whose row it takes, a link to another document or source file of this repository, or, for a figure derived from others, its formula in a code span. `go run ./internal/tools/citecheck` lists every figure in the analysis's sections that carries none, and a `unit` spec labelled `docs` fails on one; the measurement plan's tolerances are its own and need none. The pricing pages render another region's prices until a script runs, so each `us-east-1` price was read from the AWS Price List API's offer for the service, which its footnote names. The load suite's run against the sandbox on 2026-12-19, at 200 environments, measured some of the analysis's rows on AWS: [Measured on AWS](#measured-on-aws) sets them beside the plan's, and the sections below say where they differ from the model.

## Workload model

The model is a deployment holding `E = 1000` environments, each running one job of `D = 600` seconds, the job length [ADR 0008](adr/0008-log-storage.md) sizes log storage by, so `J = E / D = 1.67` jobs end and start each second. A request the agent repeats on an interval comes from the interval the edge gives it by default ([`cmd/edge`](../cmd/edge/main.go)); a request it makes once a job comes from the count per job in the Saturation scenario. `go run ./internal/tools/capmodel` computes this section's tables, the headroom table and the running cost from the report, and a `unit` spec labelled `docs` fails if they differ from its output.

The report's units are those the local stack's DynamoDB emulator returns, counted apart for reads and writes ([`docs/local-limitations.md`](local-limitations.md)); the emulator may round an item's size differently from DynamoDB, which the measurement plan settles.

<!-- capmodel:workload -->

The scenario is [Saturation](load/report.md#saturation), `N = 600` jobs. Read and write units are the scenario's means per request, times the rate; concurrency is the rate times the request's p95 latency on the local stack, which stands in for its duration on Lambda until the measurement plan measures that.

| Edge operation | Source of the rate | Requests a second | Read units a second | Write units a second | Concurrency |
|---|---|---:|---:|---:|---:|
| `logs.chunk.upload` | `chunks_interval_seconds = 1` ([`cmd/edge`](../cmd/edge/main.go)), a chunk a second while the job writes | `E × 1 = 1000` | `1000 × 4.00 = 4000` | `1000 × 1.00 = 1000` | `1000 × 0.109 = 109` |
| `job.state` | `job_status_interval = 5` ([`cmd/edge`](../cmd/edge/main.go)) | `E / 5 = 200` | `200 × 2.00 = 400` | `200 × 0.00 = 0.00` | `200 × 0.002 = 0.40` |
| `agent.heartbeat` | `heartbeat_interval = 60` ([`cmd/edge`](../cmd/edge/main.go)) | `E / 60 = 16.7` | `16.7 × 1.00 = 16.7` | `16.7 × 4.00 = 66.7` | `16.7 × 0.073 = 1.22` |
| `agent.connect` | `600 / N = 1.00` a job, [Saturation](load/report.md#saturation) | `n / N × J = 1.67` | `1.67 × 2.00 = 3.33` | `1.67 × 1.00 = 1.67` | `1.67 × 0.157 = 0.26` |
| `agent.register` | `600 / N = 1.00` a job, [Saturation](load/report.md#saturation) | `n / N × J = 1.67` | `1.67 × 4.24 = 7.07` | `1.67 × 10.00 = 16.7` | `1.67 × 0.385 = 0.64` |
| `job.acquire` | `600 / N = 1.00` a job, [Saturation](load/report.md#saturation) | `n / N × J = 1.67` | `1.67 × 10.00 = 16.7` | `1.67 × 13.00 = 21.7` | `1.67 × 0.507 = 0.84` |
| `job.finish` | `600 / N = 1.00` a job, [Saturation](load/report.md#saturation) | `n / N × J = 1.67` | `1.67 × 2.00 = 3.33` | `1.67 × 6.00 = 10.0` | `1.67 × 0.174 = 0.29` |
| `job.start` | `600 / N = 1.00` a job, [Saturation](load/report.md#saturation) | `n / N × J = 1.67` | `1.67 × 2.00 = 3.33` | `1.67 × 2.00 = 3.33` | `1.67 × 0.149 = 0.25` |
| `dispatch.ping` | `223 / N = 0.37` a job, [Saturation](load/report.md#saturation) | `n / N × J = 0.62` | `0.62 × 2.07 = 1.28` | `0.62 × 4.13 = 2.56` | `0.62 × 0.087 = 0.05` |
| `agent.disconnect` | `177 / N = 0.29` a job, [Saturation](load/report.md#saturation) | `n / N × J = 0.49` | `0.49 × 2.00 = 0.98` | `0.49 × 1.00 = 0.49` | `0.49 × 0.096 = 0.05` |
| **All** | | `R = 1226` | `= 4453` | `= 1123` | `= 113` |

| Function | Invocations a job | Invocations a second | Read units a second | Write units a second | Concurrency |
|---|---|---:|---:|---:|---:|
| `reactor` | `7392 / N + 9.0 = 21.32`: the scenario's, and at most one more for each of the job's heartbeats past the scenario's, as each adds a stream record and a heartbeat-loss message ([ADR 0003](adr/0003-events-and-deadlines.md)), [Saturation](load/report.md#saturation) | `= 35.5` | `35.5 × 5.05 = 179` | `35.5 × 4.33 = 154` | `35.5 × 0.152 = 5.40` |
| `scheduler` | `2066 / N = 3.44`, [Saturation](load/report.md#saturation) | `= 5.74` | `5.74 × 14.90 = 85.5` | `5.74 × 5.91 = 33.9` | `5.74 × 0.156 = 0.90` |
| `timers` | `929 / N + 9.0 = 10.55`: the scenario's, and at most one more for each of the job's heartbeats past the scenario's, as each adds a stream record and a heartbeat-loss message ([ADR 0003](adr/0003-events-and-deadlines.md)), [Saturation](load/report.md#saturation) | `= 17.6` | `17.6 × 1.37 = 24.1` | `17.6 × 0.42 = 7.38` | `17.6 × 0.005 = 0.09` |
| `compactor` | `1`, a compaction each job that ends, of `2` seconds for the model's 600 chunks ([ADR 0008](adr/0008-log-storage.md)); units from [Saturation](load/report.md#saturation), whose jobs wrote `38981 / N = 65.0` chunks and took 139 ms, the reads scaled to 600 chunks (`600 / 65.0 = 9.2`) | `= 1.67` | `1.67 × 31.03 = 51.7` | `1.67 × 4.00 = 6.67` | `1.67 × 2.000 = 3.33` |
| **With the edge** | | `= 1287` | `reads = 4793` | `writes = 1325` | `concurrency = 123` |

| Other work | Source | A second |
|---|---|---:|
| Stream records the reactor takes | `13865 / N = 23.1` a job in [Saturation](load/report.md#saturation), and one a heartbeat past the scenario's; chunks never reach it ([`internal/infra/defs`](../internal/infra/defs/mapping.go)) | `(23.1 + 9.0) × J = 53.5` |
| SQS messages, timers queue | a heartbeat-loss message a heartbeat, and the acquire window, accepted-not-started and teardown grace once a job ([ADR 0003](adr/0003-events-and-deadlines.md)) | `E / 60 + 3 × J = 21.7` |
| SQS messages, scheduling queue | at least one a scheduler invocation | `≥ 5.74` |
| SQS messages, compaction queue | one a job ([ADR 0008](adr/0008-log-storage.md)) | `J = 1.67` |
| Scheduler schedules created, and as many deleted | job expiry and environment lifetime each job, and job timeout and build lifetime when a step sets one and a build has one job ([ADR 0003](adr/0003-events-and-deadlines.md)) | `2 × J = 3.33` to `4 × J = 6.67` |
| S3 PUT-class requests | the compacted log's multipart upload, created, one part and completed, and its offset table, each job ([ADR 0008](adr/0008-log-storage.md)); a chunk over 7 KiB adds one, and the scenario's chunks never are | `4 × J = 6.67` |
| KMS `Sign` | one acquisition token an environment ([`internal/creds`](../internal/creds/acquisition.go)), and an OIDC token for each job that asks for one | `J = 1.67`, more with OIDC |
| STS `AssumeRole` | one each time a job with workload identity fetches its credentials ([ADR 0004](adr/0004-credentials-and-isolation.md)) | at most `J = 1.67` while every job has one |

<!-- end of capmodel:workload -->

Log chunks dominate: they are four fifths of the edge's requests and of its read units, since each upload reads the chunks either side of it ([ADR 0008](adr/0008-log-storage.md)). A job that writes less often than once a second cuts both in proportion, and so does a longer `chunks_interval_seconds`. Shorter jobs raise only the once-a-job rows: at `D = 60` seconds, `J = 16.7`, and those rows grow tenfold.

**Chunk size.** The scenarios' chunks are small, and every one is stored in DynamoDB. A chunk up to 7 KiB stays in DynamoDB, whose writes are rounded up to the next 1 KB,[^ddb-wru] so chunks of 7 KiB take at least `E × 7 = 7000` write units a second for their items alone, more with the item's other attributes ([ADR 0008](adr/0008-log-storage.md)), past a new table's 4,000.[^ddb-ondemand] A deployment whose chunks are larger than 7 KiB stores each in S3 as well, one PUT a chunk ([ADR 0008](adr/0008-log-storage.md)): `E × 1 = 1000` PUTs a second, which costs `1000 × 3600 × $0.005 / 1000 = $18.00` for 1,000 job-hours[^s3-price] and meets S3's 3,500 writes a second per prefix at `E = 3500`.[^s3-perf] ADR 0008 tabulates the monthly cost of each chunk size and storage option ([ADR 0008](adr/0008-log-storage.md)).

## Bottlenecks

Each limit the model meets, with its default:

- **DynamoDB, per table on demand:** 40,000 read request units and 40,000 write request units a second, adjustable.[^ddb-quotas] There is no account-level throughput quota for on-demand tables.[^ddb-quotas]
- **DynamoDB, a new on-demand table:** sustains 4,000 writes and 12,000 reads a second before it has seen more, and then twice its previous peak at once.[^ddb-ondemand] Warm throughput raises that start.[^ddb-ondemand]
- **DynamoDB, per partition:** 3,000 read units and 1,000 write units a second.[^ddb-partition] A hot item can't spread, so the item's partition is its limit. Every reservation and release writes the global counter and the month's spending ledger in a transaction, at 2 write units an item a write,[^ddb-tx] so each item takes `2 × 2 × J = 6.67` write units a second ([ADR 0005](adr/0005-capacity-and-scheduling.md)). ADR 0005 has the reconciler's sweep revise each running environment's estimate in the ledger ([ADR 0005](adr/0005-capacity-and-scheduling.md)), which nothing does yet ("Spending" below); once it does, a sweep every 300 seconds adds `E / 300 = 3.33` ledger writes a second ([ADR 0003](adr/0003-events-and-deadlines.md)), at most `2 × 3.33 = 6.67` write units if each is transactional,[^ddb-tx] so the ledger's item would take `6.67 + 6.67 = 13.3`. The per-queue counters see at most that.
- **DynamoDB Streams:** at most 2 readers a shard.[^ddb-quotas] The reactor's event-source mapping is one.
- **Lambda concurrency:** 1,000 concurrent executions an account and region, adjustable, and less for a new account until AWS raises it.[^lambda-limits] Each event function scales by 1,000 execution environments every 10 seconds;[^lambda-scaling] the page doesn't say whether that covers the edge's synchronous invocations, which the measurement plan's ramp shows. Synchronous invocations are limited to 10 a second per environment, 10 times the concurrency.[^lambda-limits]
- **Lambda event-source mappings:** a DynamoDB stream is read one batch at a time per shard unless the parallelization factor, at most 10, says more;[^lambda-ddb] the reactor's is 10 ([`internal/infra/defs`](../internal/infra/defs/mapping.go)). An SQS FIFO queue's mapping runs at most one invocation per message group at once,[^lambda-sqs] and the scheduling queue's group is the Thresh queue, so passes run one at a time per queue, as ADR 0005 requires ([ADR 0005](adr/0005-capacity-and-scheduling.md)). A pass takes up to 10 messages for its queue ([`internal/infra/defs`](../internal/infra/defs/mapping.go)), so a queue whose passes can't keep up batches its messages into fewer passes and waits longer for a reservation rather than failing.
- **A pipeline's event log:** the events queue's group is the pipeline, so one writer appends a pipeline's events, a batch of up to 10 in one transaction at a time ([`internal/infra/defs`](../internal/infra/defs/mapping.go)), and the mapping's maximum concurrency of 5 caps how many pipelines are written at once ([ADR 0003](adr/0003-events-and-deadlines.md)). A pipeline whose changes outrun its writer, or that waits for a free one, gets its events late, in larger batches; nothing fails. The writers share the reactor's reserved concurrency, 25 in the prod deployment ([`contrib/terraform/prod/main.tf`](../contrib/terraform/prod/main.tf)), with its stream mapping, which runs up to 10 invocations a shard,[^lambda-ddb] and its rarely busy EC2 events mapping. For a stream of two shards, a cap of 10 would leave `25 - 10 = 15` where the stream needs `2 × 10 = 20`, so a throttled stream batch would wait behind the event log it feeds; the cap of 5 leaves `25 - 5 = 20`, with nothing over for the EC2 events mapping when all three are busy at once. Throttled SQS invocations only wait, since their messages stay in the queue.
- **API Gateway:** 10,000 requests a second with a burst of 5,000, an account and region, shared by the HTTP API and the REST API,[^apigw-limits] the rate adjustable and the burst not. An HTTP API integration times out at 30 seconds, not adjustable.[^apigw-http]
- **SQS FIFO:** without high-throughput mode, 300 transactions a second per API action per partition, or 3,000 messages a second batched;[^sqs-quotas] a message group hashes to one partition.[^sqs-htfifo] The timers and compaction queues are standard queues ([`internal/infra/defs`](../internal/infra/defs/queue.go)).
- **EventBridge Scheduler:** `CreateSchedule` 5,000 a second and `DeleteSchedule` 1,000 a second in `us-east-1`, invocations 1,000 a second, and 10,000,000 schedules, counting completed one-time schedules that aren't deleted after completion, all adjustable.[^scheduler-quotas] Thresh's deadline schedules delete themselves after completion ([`internal/adapters/timers`](../internal/adapters/timers/scheduler.go)).
- **S3:** at least 3,500 writes and 11,000 reads a second per partitioned prefix.[^s3-perf]
- **KMS:** 1,000 requests a second shared by every ECC key's `Sign` and `Verify` in the account and region, adjustable.[^kms-rps] The edge verifies tokens with the public keys it reads once an instance, so only signing calls KMS a token ([`internal/adapters/kms`](../internal/adapters/kms/kms.go)).
- **STS:** 600 requests a second an account and region, shared by `AssumeRole` and five other operations, raised by a support ticket.[^sts-quota]

## Headroom

The ratio of the model to each limit, at the model's `E = 1000` environments of `D = 600`-second jobs, and where the ratio reaches the limit: in environments where it grows with them, or in jobs a second where it grows with `J`. Concurrency counts every function, the edge's requests at their p95 latency on the local stack.

<!-- capmodel:headroom -->

| Limit | Model | Ratio | Reaches the limit at |
|---|---|---:|---:|
| One Thresh queue's scheduling passes, one at a time ([ADR 0003](adr/0003-events-and-deadlines.md)) | `seconds of passes a second = 0.90` | `0.90 / 1.00 = 90%` | `J = 1.67 / 0.89527 = 1.86` jobs a second |
| Stream readers a shard[^ddb-quotas] | `the reactor's mapping = 1.00` | `1.00 / 2.00 = 50%` | doesn't grow |
| A new table's start, reads[^ddb-ondemand] | `reads = 4793` | `4793 / 12000 = 40%` | `E = 1000 / 0.3995 = 2503` |
| A new table's start, writes[^ddb-ondemand] | `writes = 1325` | `1325 / 4000 = 33%` | `E = 1000 / 0.3312 = 3019` |
| Lambda concurrency, every function[^lambda-limits] | `concurrency = 123` | `123 / 1000 = 12%` | `E = 1000 / 0.1227 = 8148` |
| API Gateway account rate[^apigw-limits] | `edge requests = 1226` | `1226 / 10000 = 12%` | `E = 1000 / 0.1226 = 8156` |
| Lambda synchronous invocations[^lambda-limits] | `edge requests = 1226` | `1226 / 10000 = 12%` | `E = 1000 / 0.1226 = 8156` |
| DynamoDB table, read units[^ddb-quotas] | `reads = 4793` | `4793 / 40000 = 12%` | `E = 1000 / 0.1198 = 8345` |
| DynamoDB table, write units[^ddb-quotas] | `writes = 1325` | `1325 / 40000 = 3.3%` | `E = 1000 / 0.0331 = 30191` |
| Scheduling queue sends, one queue's partition[^sqs-quotas] | `scheduler invocations = 5.74` | `5.74 / 300 = 1.9%` | `J = 1.67 / 0.01913 = 87.1` jobs a second |
| Global counter's partition, write units[^ddb-partition] | `counter writes = 6.67` | `6.67 / 1000 = 0.67%` | `J = 1.67 / 0.00667 = 250` jobs a second |
| `DeleteSchedule`[^scheduler-quotas] | `schedules deleted = 6.67` | `6.67 / 1000 = 0.67%` | `J = 1.67 / 0.00667 = 250` jobs a second |
| STS, at most one `AssumeRole` a job[^sts-quota] | `credential fetches = 1.67` | `1.67 / 600 = 0.28%` | `J = 1.67 / 0.00278 = 600` jobs a second |
| S3 writes a prefix[^s3-perf] | `compaction PUTs = 6.67` | `6.67 / 3500 = 0.19%` | `J = 1.67 / 0.00190 = 875` jobs a second |
| KMS ECC requests[^kms-rps] | `signs = 1.67` | `1.67 / 1000 = 0.17%` | `J = 1.67 / 0.00167 = 1000` jobs a second |
| `CreateSchedule`[^scheduler-quotas] | `schedules created = 6.67` | `6.67 / 5000 = 0.13%` | `J = 1.67 / 0.00133 = 1250` jobs a second |

**As environments grow, the first quota reached is "Lambda concurrency, every function",** at about `E = 8148` environments of these jobs; it is adjustable.[^lambda-limits] Its order among the next few rests on the local stack's latencies and units, so the measurement plan settles which comes first. **The first limit no quota request lifts is the global counter's partition,** at `J = 250` jobs a second whatever the number of environments: jobs of `D = E / J = 4.0` seconds at the model's environments.[^ddb-partition] The month's spending ledger meets the same bound, and transaction conflicts and retries bring the real ceiling lower ([`docs/data-model.md`](data-model.md)). The change that lifts it is sharding the counter and the ledger, the fallback [ADR 0005](adr/0005-capacity-and-scheduling.md) leaves open.

<!-- end of capmodel:headroom -->

**One Thresh queue's scheduling passes are the nearest limit,** since they run one at a time ([ADR 0003](adr/0003-events-and-deadlines.md)). Its ratio is measured at a full limit, where every pass looks for work it can't reserve, and on the emulator, whose latency a deployment's may not match ([Saturation](load/report.md#saturation)). Past one, a pass takes up to 10 waiting messages for its queue at once ([`internal/infra/defs`](../internal/infra/defs/mapping.go)), so passes grow longer and fewer and jobs wait longer for a reservation; nothing fails. On AWS the scheduler's p99 duration was 1351 ms over 2,242 invocations in the load run of 2026-12-19 ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)), against a local p95 of 424 ms ([Saturation](load/report.md#saturation)), and its mean wasn't read, so one queue's seconds of passes a second on AWS remain to be measured; a pass that holds its ratio over one there is the next change to the scheduler.

**Lambda's peak concurrency is far above the model's mean.** In the same run, at 200 environments, the edge reached 107 concurrent executions and the reactor 116 ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)), where the workload model's means at 200 are `113 × 200 / 1000 = 22.6` for the edge and `5.40 × 200 / 1000 = 1.08` for the reactor. The model's concurrency is a rate times a latency, a mean, and a reservation must hold the peak: prod reserves 25 for each of the two ([`contrib/terraform/prod/main.tf`](../contrib/terraform/prod/main.tf)), which these peaks pass more than four times over ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)). No function was throttled in the run, whose account left 925 of its 1,000 unreserved ([`docs/load/report-aws.md`](load/report-aws.md)).

At launch a new table's start comes before its quota: past its 4,000 writes or 12,000 reads a second the table needs warm throughput.[^ddb-ondemand] API Gateway's burst of 5,000[^apigw-limits] is the steady rate's headroom against agents that reconnect at once, after a deployment of the edge for instance.

## Quota requests

At the model's `E = 1000` environments and the scenario's small chunks no default above binds, so a deployment needs no increase to run the model; chunks of about 3 KiB, with their item's other attributes, would take a new table's 4,000 write units a second (`E × 4 = 4000`),[^ddb-wru][^ddb-ondemand] as the workload model's chunk size says. Before launch it needs:

- **A new account's Lambda concurrency raised to the default 1,000:** "Concurrent executions" in the Service Quotas console for Lambda, which AWS raises with usage on a new account.[^lambda-limits]
- **Warm throughput on the table,** if the workload model's write units, or its chunks' at the deployment's chunk size, exceed 4,000 a second,[^ddb-ondemand] since a new table starts there; it is a table setting, not a Service Quotas request.
- **For headroom past the model,** the increases in order of the headroom table: the table's on-demand throughput, "Throttle quota per account, per Region across HTTP APIs, REST APIs, WebSocket APIs, and WebSocket callback APIs" (`L-8A5B8E43`) for API Gateway,[^apigw-limits] and Lambda's "Concurrent executions".[^lambda-limits] The DynamoDB page doesn't name the table quotas' console entries,[^ddb-quotas] so the request names them as the page does: read and write request units per table.

## Idle cost

With no work, a deployment holds no environments, runs no function, and arms no schedule: the reconciler's rate schedule exists only while builds or environments are active ([R17](requirements.md), [architecture](architecture.md)). What it still pays each month, at `us-east-1` prices:

| Item | Price | Idle a month |
|---|---|---:|
| The KMS signing key | $1 a key a month[^kms-price] | `1 × $1 = $1.00` |
| Alarms on the stream recovery queue and the events and EC2 events dead-letter queues ([ADR 0003](adr/0003-events-and-deadlines.md)) and the log compaction dead-letter queue ([ADR 0009](adr/0009-packaging-and-deployment.md)) | $0.10 an alarm metric a month, ten free for the whole account[^cw-alarm] | `4 alarms ≤ 10 free = $0` |
| DynamoDB storage of what the table keeps | $0.25 a GB-month, the first 25 GB free[^ddb-price] | `$0` up to 25 GB[^ddb-price] |
| S3 storage of compacted logs and artifacts | $0.023 a GB-month, the first 50 TB[^s3-price] | by what is kept |
| CloudWatch Logs storage of the functions' logs | $0.03 a GB-month[^cwl-price] | by what is kept |
| Lambda, API Gateway, Scheduler, STS, Parameter Store standard parameters | per request or invocation;[^lambda-price][^apigw-price][^scheduler-price] STS charges nothing;[^sts-price] standard parameters cost nothing[^ssm-price] | `$0` |
| The Lambda event-source mappings' polling of the SQS queues | SQS requests, the first million each month free[^sqs-price] | measured on AWS: no AWS page gives the polling rate |

The idle cost is `1 × $1 = $1.00` a month and storage, plus the SQS polling the measurement plan measures. The custom domain's DNS zone, if the deployment owns one, is outside this analysis.

## Running cost

The control plane's cost for 1,000 job-hours (`E × 1 = 1000` environment-hours), excluding the environments' compute, with no free tier. A function's duration is its concurrency in the workload model, so the edge's is priced at its requests' p95 latency on the local stack. SQS requests are a send, a receive and a delete for each message.

<!-- capmodel:cost -->

| Item | Quantity | Price | Cost |
|---|---|---|---:|
| API Gateway HTTP API requests | `1226 × 3600 = 4.41 million` | $1.00 a million, first 300 million[^apigw-price] | `$4.41` |
| Lambda requests | `1287 × 3600 = 4.63 million` | $0.20 a million, Arm[^lambda-price] | `$0.93` |
| Lambda duration, the edge at 256 MB ([ADR 0008](adr/0008-log-storage.md)) | `113.00 × 3600 × 0.250 = 101704` GB-s | $0.0000133334 a GB-second, Arm[^lambda-price] | `$1.36` |
| Lambda duration, the compactor at 512 MB ([ADR 0008](adr/0008-log-storage.md)) | `3.33 × 3600 × 0.500 = 6000` GB-s | $0.0000133334 a GB-second, Arm[^lambda-price] | `$0.08` |
| Lambda duration, the reactor, scheduler and timers at 128 MB, Lambda's default[^lambda-memory] | `6.38 × 3600 × 0.125 = 2873` GB-s | $0.0000133334 a GB-second, Arm[^lambda-price] | `$0.04` |
| DynamoDB write units | `1325 × 3600 = 4.77 million` | $0.625 a million[^ddb-price] | `$2.98` |
| DynamoDB read units | `4793 × 3600 = 17.26 million` | $0.125 a million[^ddb-price] | `$2.16` |
| SQS requests, the timers and compaction queues | `(21.7 + 1.67) × 3 × 3600 = 252000` | $0.40 a million, standard[^sqs-standard] | `$0.10` |
| SQS requests, the scheduling queue | `5.74 × 3 × 3600 = 61980` | $0.50 a million, FIFO[^sqs-price] | `$0.03` |
| KMS `Sign` | `1.67 × 3600 = 6000` | $0.15 for 10,000 asymmetric requests[^kms-price] | `$0.09` |
| S3 PUT-class requests, compaction | `4 × 1.67 × 3600 = 24000` | $0.005 for 1,000[^s3-price] | `$0.12` |

**About `$12.29` for 1,000 job-hours** at the scenario's chunks (`4.41 + 0.93 + 1.36 + 0.08 + 0.04 + 2.98 + 2.16 + 0.10 + 0.03 + 0.09 + 0.12 = 12.29`).

<!-- end of capmodel:cost -->

**On AWS**, the load run of 2026-12-19 against the sandbox, 2,325 jobs at up to 200 environments, cost `$1.641` in DynamoDB units and Lambda requests, `$0.00071` a job, and `$2.003` with API Gateway's requests ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)). Its agents made about 128.5 chunk upload requests a job, where the model's jobs write 600 chunks, so its cost a job is not the model's `12.29 / 6000 = $0.00205`; instead, the local report's units applied to the run's own requests and invocations predict `$0.672` ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)). The table's write units came to 1.13 times that prediction and its read units to 5.5 times, with the suite's own scans of the table among the reads ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)).

It leaves out CloudWatch Logs ingestion at $0.50 a GB,[^cwl-price] whose volume the local stack doesn't measure, and DynamoDB Streams reads by the reactor's trigger, which are free.[^ddb-price]

It also leaves out the events queue, which the reactor sends each build and job change to for its pipeline's log: a send a change and a share of a batch's receive and delete, at $0.50 a million FIFO requests,[^sqs-price] and the log's own writes, its event and subject items and a share of its counter, at 2 write units an item in a transaction[^ddb-tx] ([ADR 0003](adr/0003-events-and-deadlines.md)). The load report doesn't count changes apart from the writes they cause.

## Measurement plan

The deployment epic's AWS-side load run confirms or refutes each row above. It runs the load suite's scenarios ([`docs/load/README.md`](load/README.md)) with synthetic agents in Lambda or on EC2 against a deployed stack, at 1,000 environments of 600-second jobs writing a chunk a second, for an hour after the table has warmed, and reads CloudWatch metrics and the functions' logs:

| Row | Measured by | Passes when |
|---|---|---|
| Edge requests by operation (`R`) | API Gateway's `Count` per route | each of the workload model's rows within 10% |
| DynamoDB read and write units | the meter with `ReturnConsumedCapacity` `INDEXES`, and the table's `ConsumedReadCapacityUnits` and `ConsumedWriteCapacityUnits` | each within 20% of the workload model's; the write units set the warm throughput |
| Hot items | DynamoDB `ThrottledRequests` and Contributor Insights on the counter and ledger items | no throttling; the counter's write units within 20% of the headroom table's |
| Lambda concurrency and duration per function | `ConcurrentExecutions` and `Duration` per function | each within 25% of the workload model's concurrency, which then prices the running cost's durations |
| Reactor lag | the mapping's `IteratorAge` | p99 under the local stack's ([Saturation](load/report.md#saturation)) |
| Scheduling | scheduler invocations and their `Duration`, and the time from reservation to provisioning request | invocations within 10% of the workload model's; one queue's seconds of passes a second under one |
| SQS | `NumberOfMessagesSent` per queue, and the requests the mappings' polling makes with no work | each queue within 10% of the workload model's; idle polling gives the idle cost's SQS row |
| Scheduler | `CreateSchedule` and `DeleteSchedule` calls in CloudTrail | within the workload model's range |
| KMS and STS | CloudTrail `Sign` and `AssumeRole` events | `Sign` within 10% of the workload model's |
| CloudWatch Logs | `IncomingBytes` per log group | gives the running cost's missing ingestion row |
| Cost | Cost Explorer for the hour, by service | the total within 25% of the running cost's |

## Measured on AWS

The load suite ran its four scenarios against the sandbox, `thresh-sandbox` in `us-east-1` with the fake backend, on 2026-12-19 from 20:35 to 21:40 UTC: 2,325 jobs, each scenario holding 200 environments at its peak, with the synthetic agents on one machine outside AWS ([`docs/load/report-aws.md`](load/report-aws.md)). That is not the plan's run of 1,000 environments for an hour, so it settles none of the plan's rows at the model's scale; it gives the first AWS figure for each row it reached, beside the local one. The CloudWatch figures are totals and maxima over the whole run ([`docs/load/cloudwatch-aws.md`](load/cloudwatch-aws.md)).

| Row | On AWS, 2026-12-19 | Locally |
|---|---|---|
| Edge requests by operation | each operation's requests as the agents counted them, and their latency including the network from the agents' machine, a `job.state` at p50 97 ms ([`report-aws.md`](load/report-aws.md#saturation)); the `edge` function's own p99 duration was 70 ms over all its operations ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | a `job.state` at p50 1 ms and a chunk upload at p95 109 ms through the gateway shim ([Saturation](load/report.md#saturation)) |
| DynamoDB read and write units | 687,686 write and 9,006,090 read units over the run, the table's, with the suite's own scans; 1.13 and 5.5 times what the local units predict for the run's requests ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | the units each request and invocation consumed ([Saturation](load/report.md#saturation)) |
| Hot items | 146 throttled `TransactWriteItems` and 22,509 transaction conflicts on the table; the reactor logged 28 conflicts on the global counter, 3 on the month's ledger and 2 on a queue's counter, and every scenario's audit found the counters at zero with no drift ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)); Contributor Insights wasn't read | no throttling, which the emulator doesn't model ([`docs/local-limitations.md`](local-limitations.md)) |
| Lambda concurrency and duration | no throttle and no error; peaks of 107 for the edge, 116 for the reactor, 30 for the compactor, 29 for timers, 5 for the scheduler and 2 for the api; p99 durations of 70, 1117, 515, 150, 1351 and 197 ms; means not read ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | the reactor at 557 ms and the scheduler at 424 ms, p95 ([Saturation](load/report.md#saturation)) |
| Reactor lag | `IteratorAge` at most 53.4 s over the run; its p99 by scenario wasn't read ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | p99 19.2 s and at most 35.7 s ([Saturation](load/report.md#saturation)) |
| Scheduling | 2,242 scheduler invocations over the four scenarios; the reservation to the provisioning request needs the functions' logs, which weren't read ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | 7,416 invocations over the four scenarios, and in Saturation a provisioning request at p95 21.0 s after its reservation ([`report.md`](load/report.md)) |
| SQS | the events queue sent 14,242 messages, its oldest at most 6 s old, and no dead-letter queue received one; the other queues weren't read ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | not counted by queue |
| Scheduler, KMS and STS, CloudWatch Logs | not read | not measured |
| Cost | `$1.641` in DynamoDB units and Lambda requests, `$2.003` with API Gateway's, computed from the units and invocations; Cost Explorer wasn't read ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) | `$0.672` predicted for the run's requests from the local units ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)) |

Parameter Store throttled the reactor's writes of acquisition tokens, `PutParameter`, about 20 times; each stream record that failed for it succeeded on a later attempt ([`cloudwatch-aws.md`](load/cloudwatch-aws.md)). No bottleneck above lists it.

## Spending

An operator may set a monthly spending limit beside the environment limits (R18): `spending_micros` under `global` in the configuration file, in micro-dollars, where absent means no limit and 0 admits no spending at all. `SetSpendingLimit` sets it the same way: an unset `limit_micros` clears it, and 0 stops every new reservation. Thresh estimates what the month's environments cost and stops reserving new ones once the estimate reaches the limit. The figure is an estimate, not a billing guarantee: nothing reads a bill, and the prices are the operator's own.

**What is estimated.** For the current calendar month in UTC, the ledger holds:

- for each environment reserved and not yet ended, its queue's hourly price times its expected duration;
- for each ended environment, its hourly price times its billable life, from its reservation to its end, or nothing if the backend never accepted it.

Each queue's template carries its price, `hourly_price_micros`, and its expected duration, `expected_minutes`, in the configuration file. `config/dev.yaml` sets simulated prices, since the local backend has none. A template with no price costs nothing, and one with no expected duration is estimated at nothing until it ends. An EC2 queue launches Spot instances, whose price moves and differs by type and zone, so its operator sets the price the estimate should assume: the highest recent Spot price of the types the template allows (ADR 0002, "EC2 Fleet backend", has a sample), plus its root volume's gp3 price per hour. The estimate is the operator's figure, not EC2's bill. `internal/domain/spending` computes the estimate by the formula of ADR 0005, `Estimate`, and reports the month's limit, estimate and headroom with the reservations behind them, `StatusAt`.

**What isn't.** The estimate leaves out:

- everything but environments: storage, requests, transfer and the control plane itself;
- the recent durations of a job's step key, which ADR 0005 prefers to the queue's default once there are 5, since none are recorded yet, so every reservation expects its queue's `expected_minutes`;
- a job's timeout, which is known only once the job is acquired, after its reservation;
- a running environment's revised expectation: the reservation's estimate stands until the environment ends, when its actual cost replaces it.

**How it is enforced.** Every reservation adds its environment's estimate to the month's ledger in the same transaction that takes its capacity counters, on the condition that the estimate is still under the limit (`docs/data-model.md`, "Reservation transaction"). A reservation the condition refuses leaves its job `runnable`, and the scheduling pass ends, since the limit refuses every queue alike. Because the condition is checked before the increment, the last reservation may take the estimate past the limit by one environment's estimate. Every release replaces its environment's estimate with its actual cost in the ledger of the month it was reserved in, so an environment that runs across the turn of a month counts wholly in the month it began. Changing the limit changes the check at once, since the same write sets the current month's ledger, and a new month's ledger starts from zero.

A queue the limit refused waits for an event to schedule it again. An environment ending schedules every waiting queue, and so does a raised limit: a higher one, or none where there was one, which the reactor reads from the organization's configuration item. A lowered limit schedules nothing. A pass the limit refused also arms a timer for the start of the next month in UTC, whose ledger starts from nothing, and when it fires the timers function schedules every waiting queue, once a month for each (`scheduler.MonthTimer`).

**What it never does.** Reaching or lowering the limit never terminates, drains or interrupts an environment. Running jobs finish; only new reservations wait.

[^ddb-quotas]: DynamoDB service quotas, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html>, read 2026-12-08: 40,000 read and 40,000 write request units per on-demand table, adjustable; no account-level throughput quota for on-demand tables; two simultaneous readers per stream shard.
[^ddb-ondemand]: DynamoDB on-demand capacity mode, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/on-demand-capacity-mode.html>, read 2026-12-08: a new on-demand table sustains up to 4,000 writes and 12,000 reads a second, then up to twice its previous peak.
[^ddb-partition]: DynamoDB partition key design, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html>, read 2026-12-08: each partition delivers at most 3,000 read units and 1,000 write units a second.
[^ddb-tx]: DynamoDB transactions, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html>, read 2026-12-08: each item in a transaction takes two write capacity units, one to prepare and one to commit.
[^ddb-price]: DynamoDB on-demand pricing, <https://aws.amazon.com/dynamodb/pricing/on-demand/>, read 2026-12-08, with the `us-east-1` figures from the AWS Price List API's AmazonDynamoDB offer: $0.625 a million write request units, $0.125 a million read request units, $0.25 a GB-month with 25 GB free; GetRecords by a Lambda trigger is not charged.
[^lambda-limits]: Lambda quotas, <https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>, read 2026-12-08: 1,000 concurrent executions, adjustable, reduced for new accounts; each execution environment serves up to 10 requests a second.
[^lambda-scaling]: Lambda scaling behavior, <https://docs.aws.amazon.com/lambda/latest/dg/scaling-behavior.html>, read 2026-12-08: "for each Event Function, your concurrency scaling rate is 1,000 execution environment instances every 10 seconds"; the page doesn't define an event function or name invocation types.
[^lambda-ddb]: Lambda with DynamoDB, <https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html>, read 2026-12-08: a parallelization factor from 1, the default, to 10.
[^lambda-sqs]: Lambda scaling with SQS, <https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html>, read 2026-12-08: a FIFO queue's concurrent invocations are capped by its number of message group IDs.
[^lambda-memory]: Lambda memory, <https://docs.aws.amazon.com/lambda/latest/dg/configuration-memory.html>, read 2026-12-08: 128 MB is the default and the lowest setting.
[^lambda-price]: Lambda pricing, <https://aws.amazon.com/lambda/pricing/>, read 2026-12-08, with the AWS Price List API's AWSLambda offer: $0.20 a million requests, $0.0000133334 a GB-second on Arm for the first 7.5 billion GB-seconds.
[^apigw-limits]: API Gateway quotas, <https://docs.aws.amazon.com/apigateway/latest/developerguide/limits.html>, read 2026-12-08: 10,000 requests a second with a burst of 5,000 per account and region across HTTP, REST and WebSocket APIs; the rate adjustable as `L-8A5B8E43`, the burst not.
[^apigw-http]: HTTP API quotas, <https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-quotas.html>, read 2026-12-08: an integration times out at 30 seconds, not adjustable.
[^apigw-price]: API Gateway pricing, <https://aws.amazon.com/api-gateway/pricing/>, read 2026-12-08, with the AWS Price List API's AmazonApiGateway offer: HTTP APIs $1.00 a million requests for the first 300 million.
[^sqs-quotas]: SQS message quotas, <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html>, read 2026-12-08: a FIFO queue's partition takes 300 transactions a second per API action, or 3,000 messages a second batched, without high throughput.
[^sqs-htfifo]: SQS high throughput for FIFO queues, <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/high-throughput-fifo.html>, read 2026-12-08: a message's partition is chosen by hashing its message group ID.
[^sqs-price]: SQS pricing, <https://aws.amazon.com/sqs/pricing/>, read 2026-12-08, with the FIFO price from the AWS Price List API's AWSQueueService offer, since the page's table didn't render: $0.50 a million FIFO requests, a 64 KB chunk of payload billed as a request, the first million requests a month free.
[^sqs-standard]: SQS pricing in the AWS Price List API's AWSQueueService offer, <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSQueueService/current/us-east-1/index.json>, read 2026-12-08: $0.40 a million standard requests for the first 100 billion a month.
[^cw-alarm]: CloudWatch pricing, <https://aws.amazon.com/cloudwatch/pricing/>, and the price as AWS's Automated Security Response solution quotes it, <https://docs.aws.amazon.com/solutions/latest/automated-security-response-on-aws/cost.html>, read 2026-12-08: $0.10 a standard-resolution alarm metric a month; the free tier includes 10 alarm metrics for standard-resolution alarms that list their metrics directly.
[^ddb-wru]: DynamoDB read and write operations, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html>, read 2026-12-08: one write unit is one write of an item up to 1 KB, and item sizes for writes are rounded up to the next 1 KB multiple.
[^scheduler-quotas]: EventBridge Scheduler quotas, <https://docs.aws.amazon.com/scheduler/latest/UserGuide/scheduler-quotas.html>, read 2026-12-08: in `us-east-1` `CreateSchedule` 5,000 and `DeleteSchedule` 1,000 a second, 1,000 invocations a second, 10,000,000 schedules counting completed one-time schedules not deleted after completion.
[^scheduler-price]: EventBridge pricing, <https://aws.amazon.com/eventbridge/pricing/>, read 2026-12-08: Scheduler costs $1.00 a million invocations after 14 million free a month.
[^s3-perf]: S3 performance, <https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html>, read 2026-12-08: at least 3,500 PUT, COPY, POST or DELETE and 11,000 GET or HEAD requests a second per partitioned prefix.
[^s3-price]: S3 pricing, <https://aws.amazon.com/s3/pricing/>, read 2026-12-08, with the figures from the AWS Price List API's AmazonS3 offer: $0.005 for 1,000 PUT requests, $0.023 a GB-month for the first 50 TB of Standard storage.
[^kms-rps]: KMS request quotas, <https://docs.aws.amazon.com/kms/latest/developerguide/requests-per-second.html>, read 2026-12-08: 1,000 requests a second, shared, for ECC and SM2 keys, "Cryptographic operations (ECC and SM2) request rate".
[^kms-price]: KMS pricing, <https://aws.amazon.com/kms/pricing/>, read 2026-12-08: $1 a key a month; $0.15 for 10,000 requests to asymmetric keys other than RSA 2048, which the free tier excludes.
[^sts-quota]: IAM and STS quotas, <https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html>, read 2026-12-08: 600 requests a second per account and region, shared by `AssumeRole` and other operations; increases by a support ticket.
[^sts-price]: What is IAM, <https://docs.aws.amazon.com/IAM/latest/UserGuide/introduction.html>, read 2026-12-08: charges apply only to the services that temporary credentials access.
[^ssm-price]: Systems Manager pricing, <https://aws.amazon.com/systems-manager/pricing/>, read 2026-12-08: standard parameters cost nothing more.
[^cwl-price]: CloudWatch pricing, <https://aws.amazon.com/cloudwatch/pricing/>, read 2026-12-08, with the figures from the AWS Price List API's AmazonCloudWatch offer: $0.50 a GB ingested in the Standard log class, $0.03 a GB-month stored.
