# Capacity

How Thresh decides whether a runnable job may have an environment, and what a deployment needs to run 1,000 of them at once on AWS. [ADR 0005](adr/0005-capacity-and-scheduling.md) records the decisions; this page states what the implementation does with them, and the analysis below sizes a deployment at the design envelope of 1,000 concurrent environments ([R36](requirements.md)).

The analysis runs nothing on AWS. Its workload comes from the local load suite's report, `docs/load/report.md`, generated from commit `6522c00`, and its limits and prices from AWS's documentation and pricing pages for `us-east-1`. **Every figure carries its source:** a footnote naming the AWS page and the date it was read, a link to the report's scenario whose row it takes, a link to another document or source file of this repository, or, for a figure derived from others, its formula in a code span. `go run ./internal/tools/citecheck` lists every figure in the analysis's sections that carries none, and a `unit` spec labelled `docs` fails on one. The pricing pages render another region's prices until a script runs, so each `us-east-1` price was read from the AWS Price List API's offer for the service, which its footnote names.

## Workload model

The model is a deployment holding `E = 1000` environments, each running one job of `D = 600` seconds, the job length [ADR 0008](adr/0008-log-storage.md) sizes log storage by, so `J = E / D = 1.67` jobs end and start each second. A request the agent repeats on an interval comes from the interval the edge gives it, by default ([`cmd/edge`](../cmd/edge/main.go)); a request it makes once a job comes from the count per job in the Saturation scenario, 600 jobs of 90 seconds ([Saturation](load/report.md#saturation)). DynamoDB units are the report's mean consumed capacity per request or invocation, read and write units together, since the report's meter sums them.

| Edge operation | Source of the rate | Requests a second | DynamoDB units a second |
|---|---|---:|---:|
| `logs.chunk.upload` | one a second while the job writes, `chunks_interval_seconds = 1` ([`cmd/edge`](../cmd/edge/main.go), [ADR 0008](adr/0008-log-storage.md)) | `E × 1 = 1000` | `1000 × 5.00 = 5000` ([Saturation](load/report.md#saturation)) |
| `job.state` | `job_status_interval = 5` ([`cmd/edge`](../cmd/edge/main.go)) | `E / 5 = 200` | `200 × 2.00 = 400` ([Saturation](load/report.md#saturation)) |
| `agent.heartbeat` | `heartbeat_interval = 60` ([`cmd/edge`](../cmd/edge/main.go)) | `E / 60 = 16.7` | `16.7 × 4.00 = 66.7` ([Saturation](load/report.md#saturation)) |
| `agent.register`, `agent.connect`, `job.acquire`, `job.start`, `job.finish` | one each a job ([Saturation](load/report.md#saturation)) | `5 × J = 8.3` | `J × (14.57 + 3 + 23 + 4 + 8) = 87.6` |
| `agent.disconnect` | 271 of 600 jobs ([Saturation](load/report.md#saturation)) | `J × 0.45 = 0.75` | `0.75 × 3.00 = 2.3` |
| `dispatch.ping` | 387 of 600 jobs ([Saturation](load/report.md#saturation)) | `J × 0.65 = 1.08` | `1.08 × 4.22 = 4.5` |
| **All edge operations** | | `R = 1227` | `U_edge = 5561` |

| Other work | Source | A second |
|---|---|---:|
| Reactor invocations | 5,891 for 600 jobs, plus at most one more per heartbeat, whose record the scenario's 90-second jobs barely made ([Saturation](load/report.md#saturation)) | `9.82 × J + E / 60 = 33.0` |
| Scheduler invocations | 972 for 600 jobs ([Saturation](load/report.md#saturation)) | `1.62 × J = 2.70` |
| Timers invocations | 737 for 600 jobs, plus at most one per heartbeat-loss message ([Saturation](load/report.md#saturation)) | `1.23 × J + E / 60 = 18.7` |
| DynamoDB units of invocations | 11.60 a reactor, 22.89 a scheduler and 2.17 a timers invocation ([Saturation](load/report.md#saturation)) | `33.0 × 11.60 + 2.70 × 22.89 + 18.7 × 2.17 = 486` |
| **DynamoDB units in all** | | `U = 5561 + 486 = 6047` |
| Stream records the reactor takes | one a heartbeat and the job's and environment's transitions; chunks never reach it ([ADR 0008](adr/0008-log-storage.md)) | at most the reactor's invocations times its batch of 100, `33.0 × 100 = 3300` |
| SQS messages, timers queue | one heartbeat-loss message a heartbeat, and the acquire window, accepted-not-started and teardown grace once a job ([ADR 0003](adr/0003-events-and-deadlines.md)) | `E / 60 + 3 × J = 21.7` |
| SQS messages, scheduling FIFO queue | at least one a scheduler invocation ([Saturation](load/report.md#saturation)) | `≥ 2.70` |
| Scheduler schedules created, and as many deleted | job expiry and environment lifetime each job, and job timeout when a step sets one ([ADR 0003](adr/0003-events-and-deadlines.md)) | `2 × J = 3.3` to `3 × J = 5.0` |
| Lambda invocations | the edge's requests and the three functions' invocations | `1227 + 33.0 + 2.70 + 18.7 = 1281` |
| Edge concurrency | each request held for its p95 latency on the local stack, an upper estimate of its duration on Lambda ([Saturation](load/report.md#saturation)) | `Σ rate × p95 = 63.6` |
| S3 requests | one PUT a job for its compacted log; a chunk over 7 KiB adds one PUT, and the scenarios' chunks never are ([ADR 0008](adr/0008-log-storage.md)) | `J = 1.67` PUTs |
| KMS `Sign` | one acquisition token an environment, plus an OIDC token for each job that asks for one ([ADR 0004](adr/0004-credentials-and-isolation.md)) | `J = 1.67`, more with OIDC |
| STS `AssumeRole` | one each time a job with workload identity fetches its credentials ([ADR 0004](adr/0004-credentials-and-isolation.md)) | at most `J = 1.67` while every job has one |

Log chunks dominate: `1000 / 1227 = 81%` of edge requests and `5000 / 6047 = 83%` of DynamoDB units. A job that writes less often than once a second cuts both in proportion, and so does a longer `chunks_interval_seconds` ([ADR 0008](adr/0008-log-storage.md)). Shorter jobs raise only the once-a-job rows: at `D = 60` seconds, `J = 16.7`, and those rows grow tenfold.

## Bottlenecks

Each limit the model meets, with its default:

- **DynamoDB, per table on demand:** 40,000 read request units and 40,000 write request units a second, adjustable.[^ddb-quotas] There is no account-level throughput quota for on-demand tables.[^ddb-quotas]
- **DynamoDB, a new on-demand table:** sustains 4,000 writes and 12,000 reads a second before it has seen more, and then twice its previous peak at once.[^ddb-ondemand] Warm throughput raises that start.[^ddb-ondemand]
- **DynamoDB, per partition:** 3,000 read units and 1,000 write units a second.[^ddb-partition] A hot item can't spread, so the item's partition is its limit. Every reservation and release writes the global counter and the month's spending ledger in a transaction, at 2 write units an item a write,[^ddb-tx] so each item takes `2 × 2 × J = 6.7` write units a second ([ADR 0005](adr/0005-capacity-and-scheduling.md)). The per-queue counters see at most that.
- **DynamoDB Streams:** at most 2 readers a shard.[^ddb-quotas] The reactor's event-source mapping is one.
- **Lambda concurrency:** 1,000 concurrent executions an account and region, adjustable, and less for a new account until AWS raises it.[^lambda-limits] Each function scales by 1,000 execution environments every 10 seconds.[^lambda-scaling] Synchronous invocations are limited to 10 a second per environment, 10 times the concurrency.[^lambda-limits]
- **Lambda event-source mappings:** a DynamoDB stream is read one batch at a time per shard unless the parallelization factor, at most 10, says more;[^lambda-ddb] the reactor's is 10 ([`internal/infra/defs`](../internal/infra/defs/mapping.go)). An SQS FIFO queue's mapping runs at most one invocation per message group at once,[^lambda-sqs] and the scheduling queue's group is the Thresh queue, so passes run one at a time per queue, as ADR 0005 requires ([ADR 0005](adr/0005-capacity-and-scheduling.md)).
- **API Gateway:** 10,000 requests a second with a burst of 5,000, an account and region, shared by the HTTP API and the REST API; the rate is adjustable, the burst isn't.[^apigw-limits] An HTTP API integration times out at 30 seconds, not adjustable.[^apigw-http]
- **SQS FIFO:** without high-throughput mode, 300 transactions a second per API action per partition, or 3,000 messages a second batched;[^sqs-quotas] a message group hashes to one partition.[^sqs-htfifo] The timers queue is a standard queue ([ADR 0003](adr/0003-events-and-deadlines.md)).
- **EventBridge Scheduler:** `CreateSchedule` 5,000 a second and `DeleteSchedule` 1,000 a second in `us-east-1`, invocations 1,000 a second, and 10,000,000 schedules, counting completed one-time schedules that aren't deleted after completion; all adjustable.[^scheduler-quotas] Thresh's deadline schedules delete themselves after completion ([`internal/adapters/timers`](../internal/adapters/timers/scheduler.go)).
- **S3:** at least 3,500 writes and 11,000 reads a second per partitioned prefix.[^s3-perf]
- **KMS:** 1,000 requests a second shared by every ECC key's `Sign` and `Verify` in the account and region, adjustable.[^kms-rps] The edge verifies tokens with the public keys it reads once an instance, so only signing calls KMS a token ([`internal/adapters/kms`](../internal/adapters/kms/kms.go)).
- **STS:** 600 requests a second an account and region, shared by `AssumeRole` and five other operations, raised by a support ticket.[^sts-quota]

## Headroom

The ratio of the model to each limit, at the model's `E = 1000` environments of `D = 600`-second jobs, and where the ratio reaches the limit: in environments where it grows with them, or in jobs a second where it grows with `J`:

| Limit | Model | Ratio | Reaches the limit at |
|---|---|---:|---:|
| DynamoDB table throughput, units of either kind[^ddb-quotas] | `U = 6047` | `6047 / 40000 = 15.1%` | `E = 6600` |
| API Gateway account rate[^apigw-limits] | `R = 1227` | `1227 / 10000 = 12.3%` | `E = 8150` |
| Lambda synchronous invocation rate at the default concurrency[^lambda-limits] | `R = 1227` | `1227 / 10000 = 12.3%` | `E = 8150` |
| Lambda concurrency, the edge alone[^lambda-limits] | `63.6` | `63.6 / 1000 = 6.4%` | `E = 15700` |
| SQS FIFO sends for one Thresh queue's message group[^sqs-quotas] | `≥ 2.70` | `≥ 0.9%` | measured on AWS |
| Global counter's partition, write units[^ddb-partition] | `6.7` | `6.7 / 1000 = 0.7%` | `J = 250` jobs a second, whatever `E` |
| `DeleteSchedule`[^scheduler-quotas] | `≤ 5.0` | `≤ 5.0 / 1000 = 0.5%` | `J = 333` |
| STS `AssumeRole`[^sts-quota] | `≤ 1.67` | `≤ 1.67 / 600 = 0.3%` | `J = 600` |
| KMS ECC requests[^kms-rps] | `1.67` | `1.67 / 1000 = 0.2%` | `J = 1000` |
| `CreateSchedule`[^scheduler-quotas] | `≤ 5.0` | `≤ 5.0 / 5000 = 0.1%` | `J = 1667` |
| S3 writes per prefix[^s3-perf] | `1.67` | `1.67 / 3500 = 0.05%` | `J = 3500` |

**The first to saturate is DynamoDB's per-table throughput,** at about 6,600 environments of these jobs (`E = 1000 / 0.151`), and API Gateway's account rate follows at about 8,150 (`E = 1000 / 0.123`). Both quotas are adjustable,[^ddb-quotas][^apigw-limits] and log chunks are 83% and 81% of what they count (`see the workload model`, [ADR 0008](adr/0008-log-storage.md)), so a longer `chunks_interval_seconds` lifts both before any quota request does. The table's start is a nearer limit at launch: a new table sustains 4,000 writes a second,[^ddb-ondemand] and the model's 6,047 units a second would exceed it if more than two thirds of them were writes (`4000 / 6047 = 66%`), which the measurement plan settles.

**The first limit no quota request lifts is the global counter's partition:** at 1,000 write units a second[^ddb-partition] and 4 a job, about 250 jobs a second end and start (`J = 1000 / 4 = 250`), whatever the number of environments, and the month's spending ledger meets the same bound. That is jobs of 4 seconds at 1,000 environments. The change that lifts it is sharding the global counter and the ledger, the fallback [ADR 0005](adr/0005-capacity-and-scheduling.md) and [`docs/data-model.md`](data-model.md) leave open.

## Quota requests

At the model's `E = 1000` environments no default above binds, so a deployment needs no increase to run the model. Before launch it needs:

- **A new account's Lambda concurrency raised to the default 1,000:** "Concurrent executions" in the Service Quotas console for Lambda, which AWS raises with usage on a new account.[^lambda-limits]
- **Warm throughput on the table,** if the measurement plan finds more than 4,000 write units a second,[^ddb-ondemand] since a new table starts there; it is a table setting, not a Service Quotas request.
- **For headroom past the model,** the increases in order of the headroom table: the table's on-demand throughput, "Throttle quota per account, per Region across HTTP APIs, REST APIs, WebSocket APIs, and WebSocket callback APIs" (`L-8A5B8E43`) for API Gateway,[^apigw-limits] and Lambda's "Concurrent executions".[^lambda-limits] The DynamoDB page doesn't name the table quotas' console entries,[^ddb-quotas] so the request names them as the page does: read and write request units per table.

## Idle cost

With no work, a deployment holds no environments, runs no function, and arms no schedule: the reconciler's rate schedule exists only while builds or environments are active ([R17](requirements.md), [architecture](architecture.md)). What it still pays each month, at `us-east-1` prices:

| Item | Price | Idle a month |
|---|---|---:|
| The KMS signing key | $1 a key a month[^kms-price] | `1 × $1 = $1.00` |
| DynamoDB storage, of what the table keeps | $0.25 a GB-month, the first 25 GB free[^ddb-price] | `0` up to 25 GB |
| S3 storage of compacted logs and artifacts | $0.023 a GB-month, the first 50 TB[^s3-price] | by what is kept |
| CloudWatch Logs storage of the functions' logs | $0.03 a GB-month[^cwl-price] | by what is kept |
| Lambda, API Gateway, Scheduler, STS, Parameter Store standard parameters | per request or invocation;[^lambda-price][^apigw-price][^scheduler-price] STS charges nothing;[^sts-price] standard parameters cost nothing[^ssm-price] | `0` |
| The Lambda event-source mappings' polling of the three SQS queues | SQS requests at $0.50 a million, the first million each month free[^sqs-price] | measured on AWS: no AWS page gives the polling rate |

The idle cost is `1 × $1 = $1.00` a month and storage, plus the SQS polling the measurement plan measures. The custom domain's DNS zone, if the deployment owns one, is outside this analysis.

## Running cost

The control plane's cost for 1,000 job-hours, that is 1,000 environments for an hour (`H = 3600` seconds), excluding the environments' compute, with no free tier:

| Item | Quantity | Price | Cost |
|---|---|---|---:|
| API Gateway HTTP API requests | `R × H = 4.42 million` | $1.00 a million, first 300 million[^apigw-price] | `$4.42` |
| Lambda requests | `1281 × H = 4.61 million` | $0.20 a million, Arm[^lambda-price] | `$0.92` |
| Lambda duration, the edge at 128 MB, Lambda's default[^lambda-memory] | `63.6 × H × 0.125 = 28600 GB-s` | $0.0000133334 a GB-second, Arm[^lambda-price] | `$0.38` |
| DynamoDB request units | `U × H = 21.8 million` | $0.625 a million write units, $0.125 a million read units[^ddb-price] | `$2.72` to `$13.60` |
| SQS requests, timers queue | `21.7 × 1.2 × H = 93600`, sends plus batched receives and deletes | $0.50 a million[^sqs-price] | `$0.05` |
| KMS `Sign` | `J × H = 6000` | $0.15 for 10,000 asymmetric requests, no free tier[^kms-price] | `$0.09` |
| S3 PUTs | `J × H = 6000` | $0.005 for 1,000[^s3-price] | `$0.03` |
| DynamoDB Streams reads by the reactor's trigger | the reactor's reads | free for a Lambda trigger[^ddb-price] | `$0` |

**About $9 to $20 for 1,000 job-hours** (`$4.42 + $0.92 + $0.38 + $2.72..$13.60 + $0.17 = $8.61..$19.49`). The range is DynamoDB's: the report's units mix reads and writes, priced fivefold apart, and the upper figure prices every unit as a write. The rest excludes the duration of the reactor, scheduler and timers, whose run times the local stack doesn't measure, CloudWatch Logs ingestion at $0.50 a GB,[^cwl-price] whose volume the local stack doesn't measure either, and the SQS price of the standard timers queue, priced here at the FIFO rate,[^sqs-price] all of which the measurement plan settles.

## Measurement plan

The deployment epic's AWS-side load run confirms or refutes each row above. It runs the load suite's scenarios ([`docs/load/README.md`](load/README.md)) with synthetic agents in Lambda or on EC2 against a deployed stack, at 1,000 environments of 600-second jobs writing a chunk a second, for an hour after the table has warmed, and reads CloudWatch metrics and the functions' logs:

| Row | Measured by | Passes when |
|---|---|---|
| Edge requests by operation (`R`) | API Gateway's `Count` per route | `abs(measured − model) <= 0.10 × model` for each of the workload model's rows |
| DynamoDB units (`U`), read and write apart | the meter with `ReturnConsumedCapacity` `INDEXES`, and the table's `ConsumedReadCapacityUnits` and `ConsumedWriteCapacityUnits` | the sum within 20% of `U = 6047`; the write share sets the warm throughput and the running cost's DynamoDB row |
| Hot items | DynamoDB `ThrottledRequests` and Contributor Insights on the counter and ledger items | no throttling; the counter's write units `<= 1.2 × 6.7` |
| Lambda concurrency and duration per function | `ConcurrentExecutions` and `Duration` per function | edge concurrency at most `63.6`; reactor, scheduler and timers durations replace the running cost's missing rows |
| Reactor lag | the mapping's `IteratorAge` | p99 under the 13,867 ms the local stack showed ([Saturation](load/report.md#saturation)) |
| Scheduling | scheduler invocations and the time from reservation to provisioning request | within 10% of `2.70` a second; the reservation-to-request p95 under the local 13,366 ms ([Saturation](load/report.md#saturation)) |
| SQS | `NumberOfMessagesSent` per queue, and the requests the mappings' polling makes with no work | the timers queue `abs(measured − 21.7) <= 2.2` a second; idle polling gives the idle cost's SQS row |
| Scheduler | `CreateSchedule` and `DeleteSchedule` calls in CloudTrail | between `3.3` and `5.0` a second each |
| KMS and STS | CloudTrail `Sign` and `AssumeRole` events | `abs(Sign − 1.67) <= 0.17` a second |
| CloudWatch Logs | `IncomingBytes` per log group | gives the running cost's missing ingestion row |
| Cost | Cost Explorer for the hour, by service | `abs(measured − model) <= 0.25 × model` for the running cost's total, once the rows above replace its estimates |

## Spending

An operator may set a monthly spending limit beside the environment limits (R18): `spending_micros` under `global` in the configuration file, in micro-dollars, where absent means no limit and 0 admits no spending at all. `SetSpendingLimit` sets it the same way: an unset `limit_micros` clears it, and 0 stops every new reservation. Thresh estimates what the month's environments cost and stops reserving new ones once the estimate reaches the limit. The figure is an estimate, not a billing guarantee: nothing reads a bill, and the prices are the operator's own.

**What is estimated.** For the current calendar month in UTC, the ledger holds:

- for each environment reserved and not yet ended, its queue's hourly price times its expected duration;
- for each ended environment, its hourly price times its billable life, from its reservation to its end, or nothing if the backend never accepted it.

Each queue's template carries its price, `hourly_price_micros`, and its expected duration, `expected_minutes`, in the configuration file. `config/dev.yaml` sets simulated prices, since the local backend has none. A template with no price costs nothing, and one with no expected duration is estimated at nothing until it ends. `internal/domain/spending` computes the estimate by the formula of ADR 0005, `Estimate`, and reports the month's limit, estimate and headroom with the reservations behind them, `StatusAt`.

**What isn't.** The estimate leaves out:

- everything but environments: storage, requests, transfer and the control plane itself;
- the recent durations of a job's step key, which ADR 0005 prefers to the queue's default once there are 5, since none are recorded yet, so every reservation expects its queue's `expected_minutes`;
- a job's timeout, which is known only once the job is acquired, after its reservation;
- a running environment's revised expectation: the reservation's estimate stands until the environment ends, when its actual cost replaces it.

**How it is enforced.** Every reservation adds its environment's estimate to the month's ledger in the same transaction that takes its capacity counters, on the condition that the estimate is still under the limit (`docs/data-model.md`, "Reservation transaction"). A reservation the condition refuses leaves its job `runnable`, and the scheduling pass ends, since the limit refuses every queue alike. Because the condition is checked before the increment, the last reservation may take the estimate past the limit by one environment's estimate. Every release replaces its environment's estimate with its actual cost in the ledger of the month it was reserved in, so an environment that runs across the turn of a month counts wholly in the month it began. Changing the limit changes the check at once, since the same write sets the current month's ledger, and a new month's ledger starts from zero.

A queue the limit refused waits for an event to schedule it again. An environment ending schedules every waiting queue, and so does a raised limit: a higher one, or none where there was one, which the reactor reads from the organization's configuration item. A lowered limit schedules nothing. The turn of a month doesn't schedule waiting queues yet, so a queue refused at the end of a month while nothing runs waits for its next runnable job.

**What it never does.** Reaching or lowering the limit never terminates, drains or interrupts an environment. Running jobs finish; only new reservations wait.

[^ddb-quotas]: DynamoDB service quotas, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html>, read 2026-12-08: 40,000 read and 40,000 write request units per on-demand table, adjustable; no account-level throughput quota for on-demand tables; two simultaneous readers per stream shard.
[^ddb-ondemand]: DynamoDB on-demand capacity mode, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/on-demand-capacity-mode.html>, read 2026-12-08: a new on-demand table sustains up to 4,000 writes and 12,000 reads a second, then up to twice its previous peak.
[^ddb-partition]: DynamoDB partition key design, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html>, read 2026-12-08: each partition delivers at most 3,000 read units and 1,000 write units a second.
[^ddb-tx]: DynamoDB transactions, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html>, read 2026-12-08: each item in a transaction takes two write capacity units, one to prepare and one to commit.
[^ddb-price]: DynamoDB on-demand pricing, <https://aws.amazon.com/dynamodb/pricing/on-demand/>, read 2026-12-08, with the `us-east-1` figures from the AWS Price List API's AmazonDynamoDB offer: $0.625 a million write request units, $0.125 a million read request units, $0.25 a GB-month with 25 GB free; GetRecords by a Lambda trigger is not charged.
[^lambda-limits]: Lambda quotas, <https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html>, read 2026-12-08: 1,000 concurrent executions, adjustable, reduced for new accounts; each execution environment serves up to 10 requests a second.
[^lambda-scaling]: Lambda scaling behavior, <https://docs.aws.amazon.com/lambda/latest/dg/scaling-behavior.html>, read 2026-12-08: 1,000 execution environments every 10 seconds per function.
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
