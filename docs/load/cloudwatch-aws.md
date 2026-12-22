# Load run on AWS: CloudWatch

What CloudWatch recorded of the load run that [`report-aws.md`](report-aws.md) reports: the four scenarios, run with `THRESH_LOAD_TARGET=aws` from commit `a4ed23b` against the deployment `thresh-sandbox` in `us-east-1`, which ran `main` at `691f478` with the fake backend. The operator read these figures from CloudWatch's metrics and the functions' logs over 2026-12-19 20:35:32Z to 21:40:00Z, the window of the four scenarios together. The suite reads no CloudWatch, so no run regenerates this page. Each figure is a total or a maximum over the whole window, not a scenario's. The prod deployment, which shares the account, recorded no Lambda error and no throttle in the window.

## Scenarios

All four passed, each holding 200 environments at its peak ([`report-aws.md`](report-aws.md)): 2,325 jobs in all. The spec time is the whole spec's as the run printed it, its setup and teardown included, so it is longer than the scenario's duration in [`report-aws.md`](report-aws.md).

| Scenario | Jobs | Spec time |
|---|---:|---:|
| Saturation | 600 | 1045 s |
| Burst and drain | 400 | 765 s |
| Chaos | 275 | 698 s |
| Fairness | 1050 | 1300 s |

## Lambda

No function recorded an error or a throttle. The account had 1,000 concurrent executions, 925 of them unreserved, when the run began ([`report-aws.md`](report-aws.md)).

| Function | Invocations | Peak concurrency | p99 duration |
|---|---:|---:|---:|
| `edge` | 361,779 | 107 | 70 ms |
| `reactor` | 39,719 | 116 | 1117 ms |
| `timers` | 11,742 | 29 | 150 ms |
| `api` | 8,529 | 2 | 197 ms |
| `compactor` | 2,335 | 30 | 515 ms |
| `scheduler` | 2,242 | 5 | 1351 ms |
| **All** | 426,346 | | |

The reactor's stream mapping's `IteratorAge` reached 53.4 s at most.

## DynamoDB

| Metric | Over the window |
|---|---:|
| Consumed write capacity units | 687,686 |
| Consumed read capacity units | 9,006,090 |
| `ThrottledRequests`, `TransactWriteItems` | 146 |
| `TransactionConflict`, the table | 22,509 |
| `SystemErrors` (HTTP 500), `GetItem` | 185 |
| `SystemErrors` (HTTP 500), `PutItem` | 72 |
| `SystemErrors` (HTTP 500), `TransactWriteItems` | 2 |

The consumed units are the table's, so they include the suite's own reads: its monitor scans the whole table every 15 seconds while a scenario runs and every 5 seconds as one ends, and `capacity -watch` and `capacity -audit` scan it too ([`docs/development.md`](../development.md), "Against a deployment in AWS"). The table can't tell those reads from Thresh's.

## SQS

The events queue, the FIFO queue that feeds the pipelines' event logs (`defs.Events` in [`internal/infra/defs`](../../internal/infra/defs/queue.go)), was sent 14,242 messages, and its oldest message was at most 6 seconds old. No dead-letter queue received a message, and the stream-recovery queue, the reactor's stream mapping's on-failure destination, received no new record.

## The functions' logs

The reactor logged:

- no `log changed under the write` and no `stale event dropped`, so each pipeline's event log had one writer and dropped nothing;
- no `reactor stopped`;
- 132 lines of Parameter Store's `ThrottlingException`, about 20 stream records whose `acquisition: writing /thresh/env/<id>/acquisition-token: SSM PutParameter, exceeded maximum number of attempts` failed their batch, each of which succeeded on a later attempt;
- 34 lines of `TransactionConflict`, among them 28 on the global counter, `CAPACITY#GLOBAL` / `COUNTER`, 3 on the month's spending ledger, `SPEND#…` / `LEDGER`, and 2 on a queue's counter.

The timers function logged `scheduling a pass for a starved queue` 3 times and swept acquisition tokens 13 times.

The edge answered with a server error:

| Operation | Status | Lines | Why |
|---|---:|---:|---|
| `job.acquire` | 503 | 380 | the job was changing (`ErrStale`), answered "the job is changing; try again", which the agent retries |
| `logs.chunk.upload` | 500 | 43 | DynamoDB's `SystemErrors` |
| `job.finish` | 503 | 28 | the job was changing |
| `job.state` | 500 | 3 | DynamoDB's `SystemErrors` |

The 500s are calls the AWS SDK gave up on after its attempts, each answered 500 by DynamoDB, for instance `items: reading a credential: GetItem, exceeded maximum number of attempts, 4, StatusCode 500`; every agent retried and succeeded. They account for every 5xx the agents counted in [`report-aws.md`](report-aws.md) outside Chaos; the rest of Chaos's are its fault proxy's own 503s.

## Cost

The run's cost from the consumed units and the invocations above, at ADR 0008's `us-east-1` prices ([ADR 0008](../adr/0008-log-storage.md), "Prices"):

| Item | Quantity | Price | Cost |
|---|---:|---|---:|
| DynamoDB write units | 687,686 | $0.625 a million | `687686 × 0.625 / 10⁶ = $0.430` |
| DynamoDB read units | 9,006,090 | $0.125 a million | `9006090 × 0.125 / 10⁶ = $1.126` |
| Lambda requests | 426,346 | $0.20 a million | `426346 × 0.20 / 10⁶ = $0.085` |
| **All** | | | `$1.641`, `1.641 / 2325 = $0.00071` a job |

API Gateway's HTTP API requests, one for each `edge` invocation at $1.00 a million, add `361779 × 1.00 / 10⁶ = $0.362`, for `$2.003`, or `$0.00086` a job.

The local load report predicts less. Its mean units per request and per invocation ([`report.md`](report.md)), applied to this run's own counts, each edge operation's 2xx answers in each scenario ([`report-aws.md`](report-aws.md)) at that scenario's local means and each function's invocations above at its mean over the four local scenarios, give 609,859 write units and 1,646,252 read units: 262 and 708 a job, and `$0.672` with the Lambda requests, `$0.00029` a job. The measured writes are 1.13 times that, within the 20% `docs/capacity.md`'s measurement plan allows; the reads are 5.5 times, and include the suite's scans above. [`docs/capacity.md`](../capacity.md)'s workload model, 795 write and 2,876 read units a job, is for jobs of 600 seconds writing 600 chunks; this run's agents made `298861 / 2325 = 128.5` chunk upload requests a job, 587 of them answered 5xx, 544 of those by Chaos's fault proxy without reaching the table.

Not measured: Lambda's duration in GB-seconds, since only each function's p99 was read and not its total; SQS requests other than the events queue's sends; KMS, S3, Parameter Store and CloudWatch Logs; and the bill itself, from Cost Explorer.
