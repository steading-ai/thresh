# Data model

Thresh keeps all state in one DynamoDB table, `thresh` (ADR 0001). This page defines its keys, indexes, versioning rule, reservation transaction, hot keys and TTL use. `internal/infra/defs` holds the same definitions as data, and a `unit` spec fails if the two disagree.

## Table

- Name: `thresh`. Capacity: on demand.
- Primary key: partition key `pk` and sort key `sk`, both strings.
- Stream: `NEW_AND_OLD_IMAGES`, consumed by the reactor (ADR 0003).
- TTL attribute: `expires_at`, epoch seconds.

One table, rather than one per entity, because the reservation transaction spans counters, a job, an environment and the spending ledger, and because ADR 0003 makes the table's stream the single source of events. A second table would need a second stream and a second event-source mapping, and couldn't join a transaction's conditions with the first.

IDs are ULIDs unless the agent protocol fixes them (job and agent IDs are UUIDs, `docs/specs/`). Placeholders in angle brackets are IDs. `<n10>` is a number zero-padded to 10 digits, so that it sorts as a string.

## Keys

| Item | pk | sk | Notes |
|---|---|---|---|
| organization config | `ORG` | `CONFIG` | singleton: interval knobs (ADR 0006), default timeouts, the spending limit |
| cluster | `CLUSTER#<clusterID>` | `CLUSTER` | |
| queue | `QUEUE#<queueID>` | `QUEUE` | carries its cluster ID and environment template |
| pipeline | `PIPELINE#<pipelineID>` | `PIPELINE` | carries `next_build_number`, incremented by a conditional update |
| limit | `CAPACITY#<scope>` | `COUNTER` | a limit is the `limit` attribute of its scope's capacity counter, so a reservation can compare the two in one condition |
| capacity counter | `CAPACITY#<scope>` | `COUNTER` | `<scope>` is `GLOBAL`, `QUEUE#<queueID>` or `PIPELINE#<pipelineID>`; `in_use` counts environments from reservation through teardown (R11) |
| concurrency group | `CONCURRENCY#<group>` | `COUNTER` | Buildkite `concurrency_group`; `in_use` and `limit` as for capacity (R15) |
| activity shard | `ACTIVITY#<0-15>` | `COUNTER` | the 16 shards counting non-terminal builds and environments (ADR 0003) |
| build | `BUILD#<buildID>` | `BUILD` | the pipeline definition lives in S3 when it exceeds 300 KB, and the item holds its key |
| step | `BUILD#<buildID>` | `STEP#<stepID>` | |
| job | `JOB#<jobID>` | `JOB` | one item per attempt: a retry is a new job with a new ID and `retry_of` set, as in Buildkite |
| environment | `ENV#<envID>` | `ENV` | bound to one job attempt (R1) |
| agent registration | `AGENT#<agentID>` | `AGENT` | carries the environment ID; created by `register` |
| credential | `CRED#<sha256 of token>` | `CRED` | maps a token hash to its subject, scope and expiry; tokens are stored only as hashes (R27) |
| log chunk index | `LOG#<jobID>` | `CHUNK#<n10 sequence>` | offset, size and S3 key; keyed on `sequence` so a repeated upload is a conditional put that loses (R10); ADR 0008 owns the layout of the bytes |
| artifact | `BUILD#<buildID>` | `ARTIFACT#<artifactID>` | in the build's partition, because agents search artifacts across a build |
| artifact batch | `BUILD#<buildID>` | `ARTIFACTBATCH#<batchID>` | |
| meta-data entry | `BUILD#<buildID>` | `META#<key>` | build-scoped key and value |
| annotation | `BUILD#<buildID>` | `ANNOTATION#<context>` | one per context, replaced or appended in place |
| pipeline upload | `UPLOAD#<uuid>` | `UPLOAD` | keyed on the agent's upload `uuid`, so a repeated upload is found, not reapplied |
| idempotency receipt | `RECEIPT#<scope>#<key>` | `RECEIPT` | records a replayable request's outcome (R8); `expires_at` set |
| spending ledger | `SPEND#<yyyy-mm>` | `LEDGER` | `estimate` in micro-dollars and the month's `limit` (R18) |
| spending reservation | `SPEND#<yyyy-mm>` | `RESERVATION#<envID>` | one environment's estimate, released or settled when it ends |
| timer epoch | the guarded item's `pk` | the guarded item's `sk` | not an item: `deadline.<kind>.epoch` and `deadline.<kind>.due` are attributes of the job, environment or build a deadline guards (ADR 0003) |

## Indexes

Every index is a GSI with string keys and `ALL` projection. An index's key attributes are set only on the items that index serves, so every index is sparse.

| Index | Partition key | Sort key | Serves |
|---|---|---|---|
| `by_parent` | `parent_pk` | `parent_sk` | listing children: builds of a pipeline by number (`PIPELINE#<id>`, `BUILD#<n10>`), jobs of a build (`BUILD#<id>`, `JOB#<stepID>#<n10 attempt>`), queues of a cluster, and the organization's clusters, pipelines and tokens (`ORG#CLUSTERS`, `ORG#PIPELINES`, `ORG#TOKENS`) |
| `runnable` | `runnable_pk` | `runnable_sk` | a scheduling pass's candidates: `RUNNABLE#<queueID>`, sorted by inverted priority, then by when the job became runnable; set at `runnable` and removed at every transition out |
| `due` | `due_pk` | `next_due` | the reconciler's deadline sweep: `DUE#<0-15>` by a hash of the item's ID, sorted by the earliest due time across the item's deadlines (ADR 0003) |
| `live_envs` | `live_pk` | `reconciled_at` | the reconciler's environment pass: `LIVE#<0-15>`, non-terminal environments by when each was last reconciled (ADR 0003) |

The `due` and `live_envs` partition keys are sharded 16 ways, like the activity counter, so that no single index partition takes every deadline or every environment's writes. A sweep queries all 16 and merges.

## Versioning

Every mutable item carries an integer `version`, starting at 1. A transition is one conditional write: `version = :expected AND #state = :from`, setting the new state and `version = :expected + 1`. A handler that lost the race gets `ConditionalCheckFailedException`, rereads, and decides again. Events carry the version that produced them (ADR 0003), so a handler can tell a stale event from a current one.

Items written once and never changed (credentials, receipts, chunk index entries, pipeline uploads) carry no version. They are created with `attribute_not_exists(pk)`, so a replay finds the original.

## Reservation transaction

A scheduling pass reserves capacity for one job attempt in one `TransactWriteItems`. Every action targets a different item.

| # | Action | Item | Condition | Effect |
|---|---|---|---|---|
| 1 | Update | `CAPACITY#GLOBAL` / `COUNTER` | `attribute_exists(#limit) AND in_use < #limit` | `in_use + 1` |
| 2 | Update | `CAPACITY#QUEUE#<queueID>` / `COUNTER` | `attribute_exists(pk) AND (attribute_not_exists(#limit) OR in_use < #limit)` | `in_use + 1` |
| 3 | Update | `CAPACITY#PIPELINE#<pipelineID>` / `COUNTER` | `attribute_exists(pk) AND (attribute_not_exists(#limit) OR in_use < #limit)` | `in_use + 1` |
| 4 | Update, if the step has a `concurrency_group` | `CONCURRENCY#<group>` / `COUNTER` | `attribute_not_exists(#limit) OR in_use < #limit` | `in_use + 1`, and `limit = if_not_exists(limit, <the step's concurrency>)`, creating the item on first use; ordering within the group (`concurrency_method`) belongs to the scheduler |
| 5 | Update | `JOB#<jobID>` / `JOB` | `#state = runnable AND version = :v` | `state = provisioning`, `env_id`, `version = :v + 1`, removes `runnable_pk` and `runnable_sk` |
| 6 | Put | `ENV#<envID>` / `ENV` | `attribute_not_exists(pk)` | `state = requested`, `version = 1`, the job ID, the acquire-window deadline and `next_due`, `live_pk` and `reconciled_at` |
| 7 | Update | `SPEND#<yyyy-mm>` / `LEDGER` | `attribute_not_exists(#limit) OR estimate < #limit` | `estimate + <the environment's estimate>` |
| 8 | Put | `SPEND#<yyyy-mm>` / `RESERVATION#<envID>` | `attribute_not_exists(pk)` | the environment's estimate |
| 9 | Update | `ACTIVITY#<hash(envID) mod 16>` / `COUNTER` | none | `count + 1` (ADR 0003) |

That is at most 9 items, far under the 100-item limit, and each is a few hundred bytes, far under 4 MB. At 2 write units per KB per item, a reservation costs about 18 write units.

A failed condition cancels the whole transaction, and `CancellationReasons` names the item:
- A capacity, concurrency or spending condition means the job stays `runnable` and waits (R14).
- A job condition means another pass or a cancel got there first.
- A `TransactionConflict` is retried with jittered backoff.

The global limit is required, so item 1 requires it. The other limits are optional, so their conditions pass when no limit is set.

A counter's condition is checked before the increment. A limit of 10 allows the 10th reservation, when `in_use` is 9, and refuses the 11th. The spending condition works the same way, so the last reservation under the limit can overshoot it by one environment's estimate. R18 says the limit is an estimate, so this is acceptable.

Teardown reverses items 1 to 4, 8 and 9 in one transaction, conditioned on the environment's transition to `terminated`. The ledger keeps the environment's actual cost in place of its estimate.

## Hot keys

Each item lives in one partition, and a partition takes at most 1,000 write units per second (ADR 0001).

- **`CAPACITY#GLOBAL` and `SPEND#<yyyy-mm>` / `LEDGER`.** Every reservation and every teardown writes both. At 2 write units per transactional write, they cap the system at roughly 250 reservations plus teardowns per second.
- **A busy queue's or pipeline's counter.** It takes the same load, limited to that queue or pipeline.
- **`ORG#PIPELINES` and the other `by_parent` organization lists.** Written only when an operator changes configuration.

The fallback, which is documented here but not built, is write sharding. A counter is split into N shard items, each holding `limit / N`. A reservation picks a shard at random and conditions only that shard. When a pick fails its condition, the reservation tries other shards before giving up. This trades exactness at the limit for N times the throughput, and needs a rebalance when the limit changes. Build it only when measured reservation rates approach the cap.

## TTL

`expires_at` removes garbage whose removal time doesn't matter:
- idempotency receipts past their replay window;
- chunk index entries after their log is compacted (ADR 0008);
- terminal records past retention.

TTL never drives a deadline, because expired items survive "typically within a few days" (ADR 0001). Deadlines are data with timers (ADR 0003).
